use discus_placement::ManualClock;
use discus_store::Version;
use discus_store::{Admit, Entry, Store, StoreConfig, Value};
use std::sync::Arc;

fn entry(size: usize) -> Entry {
    Entry::new(Value::Str(vec![0u8; size].into()), None)
}

#[test]
fn reserve_evicts_oldest_first_and_stays_under_budget() {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards: 1,
        max_memory: 10_000,
        ..StoreConfig::default()
    };
    let s = Store::new(cfg, clock.clone());
    for i in 0..8u64 {
        // Each write stamps the access time with the clock, so k0 is oldest and k7 is newest.
        clock.advance(1);
        s.write(0, format!("k{i}").as_bytes(), Version::zero(), |slot| {
            slot.set(Some(entry(1_000)))
        });
    }
    assert_eq!(s.reserve(3_000), Admit::Ok);
    assert!(s.used_memory() + 3_000 <= 10_000);
    assert!(s.read(0, b"k7", |e| e.is_some()));
    assert!(s.evictions() >= 2);
}

#[test]
fn a_value_larger_than_maxmemory_is_rejected_not_evicted_for() {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards: 1,
        max_memory: 10_000,
        ..StoreConfig::default()
    };
    let s = Store::new(cfg, clock.clone());
    s.write(0, b"keep", Version::zero(), |slot| {
        slot.set(Some(entry(100)))
    });
    assert_eq!(s.reserve(20_000), Admit::TooLarge);
    assert!(s.read(0, b"keep", |e| e.is_some()));
    assert_eq!(s.evictions(), 0);
}

#[test]
fn reserve_on_an_empty_store_does_not_loop() {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards: 4,
        max_memory: 10_000,
        ..StoreConfig::default()
    };
    let s = Store::new(cfg, clock);
    assert_eq!(s.reserve(9_000), Admit::Ok);
}

fn sourced(base: u64, max: u64) -> Arc<Store> {
    let cfg = StoreConfig {
        shards: 1,
        max_memory: max,
        ..StoreConfig::default()
    };
    let s = Arc::new(Store::new(cfg, Arc::new(ManualClock::new(0))));
    let weak = Arc::downgrade(&s);
    s.set_memory_source(Box::new(move || {
        base + weak.upgrade().map_or(0, |s| s.used_memory_dataset())
    }));
    s
}

#[test]
fn a_memory_source_drives_eviction() {
    let s = sourced(6_000, 10_000);
    for i in 0..10u64 {
        s.write(0, format!("k{i}").as_bytes(), Version::zero(), |slot| {
            slot.set(Some(entry(1_000)))
        });
    }
    assert_eq!(s.reserve(500), Admit::Ok);
    assert!(s.used_memory_dataset() + 6_000 + 500 <= 10_000);
}

#[test]
fn reserve_returns_full_when_nothing_can_be_evicted() {
    let s = sourced(20_000, 10_000);
    for i in 0..3u64 {
        s.write(0, format!("k{i}").as_bytes(), Version::zero(), |slot| {
            slot.set(Some(entry(100)))
        });
    }
    assert_eq!(s.reserve(100), Admit::Full);
    assert_eq!(s.len(), 0);
}

#[test]
fn charges_do_not_count_with_a_memory_source() {
    let s = Store::new(StoreConfig::default(), Arc::new(ManualClock::new(0)));
    s.set_memory_source(Box::new(|| 1_000));
    s.charge(50_000);
    assert_eq!(s.used_memory(), 1_000);
    assert_eq!(s.estimate(), 50_000);
    s.release(50_000);
    assert_eq!(s.estimate(), 0);
}

#[test]
fn apply_stores_a_newer_entry_over_the_budget() {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards: 1,
        max_memory: 5_000,
        ..StoreConfig::default()
    };
    let s = Store::new(cfg, clock.clone());
    for i in 0..4u64 {
        clock.advance(1);
        s.write(0, format!("k{i}").as_bytes(), Version::zero(), |slot| {
            slot.set(Some(entry(1_000)))
        });
    }
    let mut newer = entry(2_000);
    newer.version = Version::new(discus_store::NTP64(1), discus_store::NodeId::from_u128(1));
    assert!(s.apply(0, b"replica", newer));
    assert!(s.read(0, b"replica", |e| e.is_some()));
    assert_eq!(s.evictions(), 0);
}

/// Refuses keys that end in an odd digit and removes the others with no tombstone.
struct EvenOnly(std::sync::Weak<Store>);

impl discus_store::Evictor for EvenOnly {
    fn may_evict(&self, _db: u32, key: &[u8]) -> bool {
        key.last().is_some_and(|d| d % 2 == 0)
    }

    fn evict(&self, db: u32, key: &bytes::Bytes, _sampled: Version) -> bool {
        self.0.upgrade().is_some_and(|s| s.remove(db, key))
    }
}

struct Refuses;

impl discus_store::Evictor for Refuses {
    fn may_evict(&self, _db: u32, _key: &[u8]) -> bool {
        true
    }

    fn evict(&self, _db: u32, _key: &bytes::Bytes, _sampled: Version) -> bool {
        false
    }
}

type Seen = Arc<parking_lot::Mutex<Vec<(Version, Option<Version>)>>>;

/// Records each version that the store hands over with the version stored then, and refuses.
struct Records(std::sync::Weak<Store>, Seen);

impl discus_store::Evictor for Records {
    fn may_evict(&self, _db: u32, _key: &[u8]) -> bool {
        true
    }

    fn evict(&self, db: u32, key: &bytes::Bytes, sampled: Version) -> bool {
        let stored = self.0.upgrade().and_then(|s| s.stored_version(db, key));
        self.1.lock().push((sampled, stored));
        false
    }
}

fn filled(shards: usize, max: u64, keys: u64) -> Arc<Store> {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards,
        max_memory: max,
        ..StoreConfig::default()
    };
    let s = Arc::new(Store::new(cfg, clock.clone()));
    for i in 0..keys {
        clock.advance(1);
        s.write(0, format!("k{i}").as_bytes(), Version::zero(), |slot| {
            slot.set(Some(entry(1_000)))
        });
    }
    s
}

#[test]
fn the_evictor_filters_the_sample() {
    let s = filled(2, 20_000, 18);
    s.set_evictor(Box::new(EvenOnly(Arc::downgrade(&s))));
    assert_eq!(s.reserve(5_000), Admit::Ok);
    assert!(s.evictions() >= 3);
    for i in 0..18u64 {
        let key = format!("k{i}");
        if i % 2 == 1 {
            assert!(
                s.read(0, key.as_bytes(), |e| e.is_some()),
                "{key} was evicted"
            );
        }
    }
}

#[test]
fn an_evictor_that_refuses_moves_on() {
    let s = filled(4, 10_000, 9);
    s.set_evictor(Box::new(Refuses));
    assert_eq!(s.reserve(5_000), Admit::Full);
    assert_eq!(s.evictions(), 0);
    assert_eq!(s.len(), 9);
}

#[test]
fn the_evictor_gets_the_sampled_version() {
    let clock = Arc::new(ManualClock::new(0));
    let cfg = StoreConfig {
        shards: 2,
        max_memory: 10_000,
        ..StoreConfig::default()
    };
    let s = Arc::new(Store::new(cfg, clock.clone()));
    let origin = discus_store::NodeId::from_u128(1);
    for i in 0..9u64 {
        clock.advance(1);
        let stamp = Version::new(discus_store::NTP64(i + 1), origin);
        s.write(0, format!("k{i}").as_bytes(), stamp, |slot| {
            slot.set(Some(entry(1_000)))
        });
    }
    let seen = Seen::default();
    s.set_evictor(Box::new(Records(Arc::downgrade(&s), seen.clone())));
    assert_eq!(s.reserve(5_000), Admit::Full);
    let seen = seen.lock();
    assert!(!seen.is_empty());
    for (sampled, stored) in seen.iter() {
        assert_ne!(*sampled, Version::zero());
        assert_eq!(Some(*sampled), *stored);
    }
}

/// Refuses every key, as a node that holds only replica keys, and counts the keys it was asked
/// about.
struct Never(Arc<std::sync::atomic::AtomicUsize>);

impl discus_store::Evictor for Never {
    fn may_evict(&self, _db: u32, _key: &[u8]) -> bool {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        false
    }

    fn evict(&self, _db: u32, _key: &bytes::Bytes, _sampled: Version) -> bool {
        false
    }
}

#[test]
fn reserve_scans_for_evictable_keys_once_when_none_is_left() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const KEYS: usize = 9;
    const STEPS: usize = 50;
    let s = sourced(20_000, 10_000);
    for i in 0..KEYS {
        s.write(0, format!("k{i}").as_bytes(), Version::zero(), |slot| {
            slot.set(Some(entry(100)))
        });
    }
    let asked = Arc::new(AtomicUsize::new(0));
    s.set_evictor(Box::new(Never(asked.clone())));
    let steps = Arc::new(AtomicUsize::new(0));
    let counted = steps.clone();
    s.set_pressure(Box::new(move |_| {
        u64::from(counted.fetch_add(1, Ordering::Relaxed) < STEPS)
    }));
    assert_eq!(s.reserve(100), Admit::Full);
    assert_eq!(steps.load(Ordering::Relaxed), STEPS + 1);
    // One scan reads each live entry at most once. A scan per pressure step would ask about
    // every key again on each of the STEPS steps.
    assert!(asked.load(Ordering::Relaxed) <= KEYS, "{asked:?}");
    assert_eq!(s.len(), KEYS);
}
