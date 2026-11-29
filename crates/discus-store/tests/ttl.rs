use discus_placement::ManualClock;
use discus_store::Version;
use discus_store::{Entry, Store, StoreConfig, Value};
use std::sync::Arc;

#[test]
fn sweep_removes_a_share_of_expired_entries_without_touching_live_ones() {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards: 4,
        max_memory: 1 << 30,
        ..StoreConfig::default()
    };
    let s = Store::new(cfg, clock.clone());
    for i in 0..400 {
        let key = format!("k{i}");
        let expires = if i % 2 == 0 { Some(10) } else { None };
        s.write(0, key.as_bytes(), Version::zero(), |slot| {
            slot.set(Some(Entry::new(Value::Str("v".into()), expires)));
        });
    }
    clock.advance(20);
    let removed = s.sweep_expired(50);
    assert!(removed > 0 && removed <= 200);
    assert_eq!(s.len(), 400 - removed);
    for i in (1..400).step_by(2) {
        assert!(s.read(0, format!("k{i}").as_bytes(), |e| e.is_some()));
    }
}

#[test]
fn repeated_sweeps_eventually_cover_every_expired_entry() {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards: 2,
        max_memory: 1 << 30,
        ..StoreConfig::default()
    };
    let s = Store::new(cfg, clock.clone());
    for i in 0..300 {
        s.write(0, format!("k{i}").as_bytes(), Version::zero(), |slot| {
            slot.set(Some(Entry::new(Value::Str("v".into()), Some(5))));
        });
    }
    clock.advance(10);
    for _ in 0..20 {
        s.sweep_expired(25);
    }
    assert_eq!(s.len(), 0);
    assert_eq!(s.used_memory(), 0);
}

/// The sweep reaches every expired key of every database, while inserts grow the maps between
/// calls and removals empty buckets behind the cursor.
#[test]
fn sweeps_reach_every_expired_key_while_the_maps_change() {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards: 2,
        max_memory: 1 << 30,
        ..StoreConfig::default()
    };
    let s = Store::new(cfg, clock.clone());
    for db in [0, 3, 7] {
        for i in 0..300 {
            s.write(db, format!("e{i}").as_bytes(), Version::zero(), |slot| {
                slot.set(Some(Entry::new(Value::Str("v".into()), Some(5))));
            });
        }
    }
    clock.advance(10);
    let mut round = 0;
    while s.len() > 20 * round && round < 400 {
        s.sweep_expired(7);
        for i in 0..20 {
            s.write(
                round as u32 % 8,
                format!("live{round}:{i}").as_bytes(),
                Version::zero(),
                |slot| {
                    slot.set(Some(Entry::new(Value::Str("v".into()), None)));
                },
            );
        }
        round += 1;
    }
    assert_eq!(
        s.len(),
        20 * round,
        "expired keys left after {round} rounds"
    );
    assert!(round < 400);
}

#[test]
fn sweep_shrinks_a_map_that_lost_most_of_its_keys() {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards: 4,
        max_memory: 1 << 30,
        ..StoreConfig::default()
    };
    let s = Store::new(cfg, clock);
    let set = |key: &str, value: Option<Entry>| {
        s.write(0, key.as_bytes(), Version::zero(), |slot| slot.set(value));
    };
    for i in 0..20_000 {
        set(
            &format!("k{i}"),
            Some(Entry::new(Value::Str("v".into()), None)),
        );
    }
    let full = s.table_bytes();
    for i in 100..20_000 {
        set(&format!("k{i}"), None);
    }
    assert_eq!(s.table_bytes(), full);
    s.sweep_expired(1);
    assert!(s.table_bytes() * 16 < full, "{} of {full}", s.table_bytes());
    for i in 0..100 {
        assert!(s.read(0, format!("k{i}").as_bytes(), |e| e.is_some()));
    }
    // A second sweep finds the shrunk maps dense enough and leaves them.
    let shrunk = s.table_bytes();
    s.sweep_expired(1);
    assert_eq!(s.table_bytes(), shrunk);
}
