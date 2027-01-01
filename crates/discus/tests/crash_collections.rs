#![allow(clippy::unwrap_used)]

mod common;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::gossip::{refs, wait_agreed, wait_idle, wait_until, GossipNode, Net};
use redis::AsyncCommands;

const QUEUES: usize = 40;
const WRITERS: usize = 8;
const LONG: Duration = Duration::from_secs(60);

fn queue(i: usize) -> String {
    format!("queue{i}")
}

fn unique(i: usize) -> String {
    format!("queue{i}_unique")
}

/// One acknowledged command: whether it was the `RPUSH`, its queue, its item, and when the reply
/// came.
struct Acked {
    list: bool,
    queue: usize,
    item: String,
    at: Instant,
}

/// Run `SADD <queue>_unique <item>`, then `RPUSH <queue> <item>`, through `entry` until `stop`,
/// as the work queues of Arbinel do. A command that returns an error is not acknowledged.
async fn writer(entry: &GossipNode, id: usize, stop: Arc<AtomicBool>) -> Vec<Acked> {
    let mut c = entry.redis().await;
    let mut acked = Vec::new();
    let mut n = 0usize;
    while !stop.load(Ordering::Relaxed) {
        let queue_id = (id * 7 + n) % QUEUES;
        let item = format!("w{id}-{n}");
        n += 1;
        let added: redis::RedisResult<i64> = c.sadd(unique(queue_id), &item).await;
        if added.is_err() {
            continue;
        }
        acked.push(Acked {
            list: false,
            queue: queue_id,
            item: item.clone(),
            at: Instant::now(),
        });
        let pushed: redis::RedisResult<i64> = c.rpush(queue(queue_id), &item).await;
        if pushed.is_ok() {
            acked.push(Acked {
                list: true,
                queue: queue_id,
                item,
                at: Instant::now(),
            });
        }
    }
    acked
}

/// An acknowledged command whose item is gone: its key, its item, and the seconds from the crash
/// to its acknowledgment.
type Lost = (String, String, f64);

struct Outcome {
    acked: usize,
    lost: Vec<Lost>,
}

impl Outcome {
    fn summary(&self) -> String {
        if self.lost.is_empty() {
            return format!("{} acknowledged, 0 lost", self.acked);
        }
        let keys: HashSet<&String> = self.lost.iter().map(|l| &l.0).collect();
        let lo = self.lost.iter().map(|l| l.2).fold(f64::INFINITY, f64::min);
        let hi = self
            .lost
            .iter()
            .map(|l| l.2)
            .fold(f64::NEG_INFINITY, f64::max);
        format!(
            "{} acknowledged, {} lost in {} keys, acknowledged {lo:.3} s to {hi:.3} s from the crash",
            self.acked,
            self.lost.len(),
            keys.len()
        )
    }
}

fn flags(acks: &'static str) -> Vec<&'static str> {
    vec![
        "--replication-factor",
        "3",
        "--write-acks",
        acks,
        "--forward-write-timeout-ms",
        "200",
        "--forward-read-timeout-ms",
        "20",
    ]
}

/// Every live node agrees, no handoff runs, and every write reached its owners.
async fn settle(live: &[&GossipNode]) {
    wait_agreed(live, LONG).await;
    wait_idle(live, LONG).await;
    drained(live).await;
}

/// The acknowledged commands of `acked` whose item no live node returns.
async fn lost(entry: &GossipNode, acked: Vec<Acked>, crash: Instant) -> Outcome {
    let mut c = entry.redis().await;
    let mut lists: Vec<HashSet<String>> = Vec::new();
    let mut sets: Vec<HashSet<String>> = Vec::new();
    for q in 0..QUEUES {
        let l: Vec<String> = c.lrange(queue(q), 0, -1).await.unwrap();
        let s: Vec<String> = c.smembers(unique(q)).await.unwrap();
        lists.push(l.into_iter().collect());
        sets.push(s.into_iter().collect());
    }
    let mut out = Outcome {
        acked: acked.len(),
        lost: Vec::new(),
    };
    for a in acked {
        let (held, key) = match a.list {
            true => (&lists[a.queue], queue(a.queue)),
            false => (&sets[a.queue], unique(a.queue)),
        };
        if !held.contains(&a.item) {
            let from_crash = match a.at.checked_duration_since(crash) {
                Some(after) => after.as_secs_f64(),
                None => -crash.duration_since(a.at).as_secs_f64(),
            };
            out.lost.push((key, a.item, from_crash));
        }
    }
    out
}

/// Three nodes with three copies. Eight writers push through node 0. Node 2 crashes after
/// `BEFORE`, and with `replacement` an empty node joins that long after the crash. The writers go
/// on for `AFTER`.
async fn crash_under_pushes(acks: &'static str, replacement: Option<Duration>) -> Outcome {
    const BEFORE: Duration = Duration::from_secs(2);
    const AFTER: Duration = Duration::from_secs(6);
    let net = Net::new();
    let flags = flags(acks);
    let mut nodes = net.start_agreed(3, &flags).await;
    wait_idle(&refs(&nodes), LONG).await;
    let stop = Arc::new(AtomicBool::new(false));
    let crashed = nodes.pop().unwrap();
    let writers =
        futures::future::join_all((0..WRITERS).map(|id| writer(&nodes[0], id, stop.clone())));
    let control = async {
        tokio::time::sleep(BEFORE).await;
        crashed.kill();
        let crash = Instant::now();
        let joined = match replacement {
            Some(after) => {
                tokio::time::sleep(after).await;
                Some(net.start(&[nodes[0].cluster_addr], &flags).await)
            }
            None => None,
        };
        tokio::time::sleep(AFTER).await;
        stop.store(true, Ordering::Relaxed);
        (crash, joined)
    };
    let (acked, (crash, joined)) = tokio::join!(writers, control);
    let mut live = refs(&nodes);
    live.extend(joined.as_ref());
    settle(&live).await;
    lost(&nodes[0], acked.into_iter().flatten().collect(), crash).await
}

/// Three nodes with three copies hold `QUEUES` queues that no client writes. Node 2 crashes, and
/// with `replacement` an empty node joins that long after the crash. As soon as node 0 sees the
/// epoch without the crashed node, one push goes to each key.
async fn push_after_a_quiet_crash(acks: &'static str, replacement: Option<Duration>) -> Outcome {
    let net = Net::new();
    let flags = flags(acks);
    let mut nodes = net.start_agreed(3, &flags).await;
    wait_idle(&refs(&nodes), LONG).await;
    let mut c = nodes[0].redis().await;
    let mut acked = Vec::new();
    for n in 0..QUEUES * 10 {
        let (queue_id, item) = (n % QUEUES, format!("old-{n}"));
        let _: i64 = c.sadd(unique(queue_id), &item).await.unwrap();
        let _: i64 = c.rpush(queue(queue_id), &item).await.unwrap();
        for list in [false, true] {
            acked.push(Acked {
                list,
                queue: queue_id,
                item: item.clone(),
                at: Instant::now(),
            });
        }
    }
    drained(&refs(&nodes)).await;
    let crashed = nodes.pop().unwrap();
    crashed.kill();
    let crash = Instant::now();
    let joined = match replacement {
        Some(after) => {
            tokio::time::sleep(after).await;
            Some(net.start(&[nodes[0].cluster_addr], &flags).await)
        }
        None => None,
    };
    let failed_over = wait_until(LONG, || {
        nodes[0].node.current_epoch().member(crashed.id).is_none()
    })
    .await;
    assert!(failed_over, "the crashed node did not leave the epoch");
    for queue_id in 0..QUEUES {
        let _ = wait_push(&mut c, &queue(queue_id), "new").await;
        let added: i64 = wait_add(&mut c, &unique(queue_id), "new").await;
        assert_eq!(added, 1);
    }
    let mut live = refs(&nodes);
    live.extend(joined.as_ref());
    settle(&live).await;
    lost(&nodes[0], acked, crash).await
}

/// The join delays of a replacement node: before the failure detector removes the crashed node,
/// about when it does, and after.
const JOINS: [Option<Duration>; 4] = [
    None,
    Some(Duration::from_millis(300)),
    Some(Duration::from_millis(1200)),
    Some(Duration::from_millis(3000)),
];

/// How long before the crash a lost write can have been acknowledged with `--write-acks` 0 or 1:
/// the crashed primary had not copied it to both survivors yet. Replication takes milliseconds,
/// so a second leaves room for a slow machine.
const NEWEST: f64 = -1.0;

fn assert_nothing_lost(o: &Outcome, what: &str) {
    assert!(o.lost.is_empty(), "{what}: {}: {:?}", o.summary(), o.lost);
}

/// With `--write-acks` 0 or 1, the crash can lose the newest writes of the crashed primary. It
/// must not lose a write from more than a moment before the crash, and not a whole collection.
fn assert_only_newest_lost(o: &Outcome, what: &str) {
    let old: Vec<&Lost> = o.lost.iter().filter(|l| l.2 < NEWEST).collect();
    assert!(old.is_empty(), "{what}: {}: {old:?}", o.summary());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_acks_lose_nothing_in_a_crash_under_pushes() {
    for join in JOINS {
        let o = crash_under_pushes("2", join).await;
        eprintln!("RESULT pushes acks=2 join={join:?}: {}", o.summary());
        assert_nothing_lost(&o, &format!("join {join:?}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_ack_loses_only_the_newest_writes_in_a_crash_under_pushes() {
    for join in JOINS {
        let o = crash_under_pushes("1", join).await;
        eprintln!("RESULT pushes acks=1 join={join:?}: {}", o.summary());
        assert_only_newest_lost(&o, &format!("join {join:?}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_acks_lose_only_the_newest_writes_in_a_crash_under_pushes() {
    for join in JOINS {
        let o = crash_under_pushes("0", join).await;
        eprintln!("RESULT pushes acks=0 join={join:?}: {}", o.summary());
        assert_only_newest_lost(&o, &format!("join {join:?}"));
    }
}

/// Every write reached every owner before the crash, so nothing can be lost, whatever
/// `--write-acks` says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_after_a_quiet_crash_keeps_the_collection() {
    for acks in ["0", "1", "2"] {
        for join in JOINS {
            let o = push_after_a_quiet_crash(acks, join).await;
            eprintln!("RESULT quiet acks={acks} join={join:?}: {}", o.summary());
            assert_nothing_lost(&o, &format!("acks {acks}, join {join:?}"));
        }
    }
}

/// Flags that keep a crashed node in the epoch for the whole test, as during the seconds before
/// the failure detector declares it `DEAD`.
const SLOW_DETECTION: &[&str] = &[
    "--replication-factor",
    "3",
    "--suspicion-min-ms",
    "120000",
    "--suspicion-max-ms",
    "120000",
];

/// A replacement node joins while the crashed node is still a member. For the keys whose primary
/// crashed, no survivor is the first old owner, so each survivor only offers them. The new owner
/// asks for them in its answer to the last batch of the scan, and the scan must send them.
#[tokio::test]
async fn a_scan_delivers_the_keys_of_a_crashed_primary() {
    let net = Net::new();
    let mut nodes = net.start_agreed(3, SLOW_DETECTION).await;
    wait_idle(&refs(&nodes), LONG).await;
    let mut c = nodes[0].redis().await;
    let keys: Vec<String> = (0..100).map(|i| format!("list{i}")).collect();
    for k in &keys {
        let _: i64 = c.rpush(k, &["a", "b", "c"]).await.unwrap();
    }
    drained(&refs(&nodes)).await;
    let crashed = nodes.pop().unwrap();
    crashed.kill();
    // The drop of moved keys also offers its keys to the new owner. It runs after the scan, and
    // an epoch change stops it, so the scan must not depend on it.
    for n in &nodes {
        n.node.faults.hold_drop.store(true, Ordering::Relaxed);
    }
    let joined = net.start(&[nodes[0].cluster_addr], SLOW_DETECTION).await;
    let scanned = wait_until(LONG, || {
        joined.is_normal()
            && nodes
                .iter()
                .all(|n| n.node.faults.drop_held.load(Ordering::Relaxed))
    })
    .await;
    assert!(scanned, "the survivors did not finish their scans");
    let epoch = joined.node.current_epoch();
    assert_eq!(
        epoch.members().len(),
        4,
        "the crashed node is still a member"
    );
    let mine: Vec<&String> = keys
        .iter()
        .filter(|k| epoch.owners(k.as_bytes(), 3).contains(&joined.id))
        .collect();
    let from_crashed = mine
        .iter()
        .filter(|k| nodes[0].node.previous_owners(k.as_bytes()).unwrap()[0] == crashed.id)
        .count();
    assert!(
        from_crashed > 0,
        "no key had the crashed node as its primary"
    );
    let missing: Vec<&&String> = mine
        .iter()
        .filter(|k| !joined.holds(k.as_bytes()))
        .collect();
    assert!(
        missing.is_empty(),
        "{} of {} keys did not reach the new owner: {missing:?}",
        missing.len(),
        mine.len()
    );
}

/// A key with the prefix `prefix` whose owners are `order`, as node indices, in that order.
fn key_with_owners(nodes: &[GossipNode], order: [usize; 3], prefix: &str) -> String {
    let epoch = nodes[0].node.current_epoch();
    let want: Vec<_> = order.iter().map(|i| nodes[*i].id).collect();
    (0..)
        .map(|i| format!("{prefix}{i}"))
        .find(|k| epoch.owners(k.as_bytes(), 3)[..] == want[..])
        .unwrap()
}

async fn drained(nodes: &[&GossipNode]) {
    let done = wait_until(LONG, || {
        nodes.iter().all(|n| n.node.replicator().unwrap().drained())
    })
    .await;
    assert!(done, "replication did not drain");
}

/// The primary crashes after writes that reached only one of its two secondaries. The other
/// secondary becomes the primary. Every command family that builds on the stored value must
/// start from the newest surviving copy, not from the older copy of the new primary. Popped and
/// removed members must not come back.
#[tokio::test]
async fn a_promoted_secondary_builds_on_the_newest_surviving_copy() {
    let net = Net::new();
    let nodes = net
        .start_agreed(3, &["--replication-factor", "3", "--write-acks", "1"])
        .await;
    wait_idle(&refs(&nodes), LONG).await;
    // Node 2 is the primary and crashes, node 1 is promoted, and node 0 holds the newest copy.
    let key = |prefix: &str| key_with_owners(&nodes, [2, 1, 0], prefix);
    let (list, popped, set, removed) = (key("list"), key("popped"), key("set"), key("removed"));
    let (hash, zset, number, text) = (key("hash"), key("zset"), key("number"), key("text"));
    let mut c = nodes[0].redis().await;
    let _: i64 = c.rpush(&list, &["a", "b"]).await.unwrap();
    let _: i64 = c.rpush(&popped, &["a", "b", "c"]).await.unwrap();
    let _: i64 = c.sadd(&set, &["a", "b"]).await.unwrap();
    let _: i64 = c.sadd(&removed, &["a", "b"]).await.unwrap();
    let _: i64 = c.hset(&hash, "f", 1).await.unwrap();
    let _: i64 = c.zadd(&zset, "m", 1).await.unwrap();
    let _: () = c.set(&number, 5).await.unwrap();
    let _: () = c.set(&text, "x").await.unwrap();
    drained(&refs(&nodes)).await;

    // These writes reach node 0 only. With `--write-acks 1` that is enough to acknowledge them.
    nodes[1]
        .node
        .faults
        .refuse_apply
        .store(true, Ordering::Relaxed);
    let _: i64 = c.rpush(&list, "c").await.unwrap();
    let head: String = c.lpop(&popped, None).await.unwrap();
    assert_eq!(head, "a");
    let _: i64 = c.sadd(&set, "c").await.unwrap();
    let _: i64 = c.srem(&removed, "a").await.unwrap();
    let _: i64 = c.hincr(&hash, "f", 1).await.unwrap();
    let _: f64 = c.zincr(&zset, "m", 1).await.unwrap();
    let _: i64 = c.incr(&number, 1).await.unwrap();
    let _: i64 = c.append(&text, "y").await.unwrap();
    assert!(
        nodes[1].node.store.version(0, list.as_bytes())
            < nodes[0].node.store.version(0, list.as_bytes()),
        "node 1 must hold an older copy than node 0"
    );
    // The reconciliation after the promotion would pull the newer copies. It must not be the
    // only protection, because a write can arrive before it ends.
    nodes[0]
        .node
        .faults
        .stall_digest_ms
        .store(600_000, Ordering::Relaxed);
    nodes[1]
        .node
        .faults
        .refuse_apply
        .store(false, Ordering::Relaxed);
    nodes[2].kill();
    let promoted = &nodes[1];
    assert!(
        wait_until(LONG, || promoted.node.current_epoch().members().len() == 2).await,
        "the crashed node did not leave the epoch"
    );
    assert_eq!(promoted.primary(list.as_bytes()), promoted.id);

    let mut p = promoted.redis().await;
    let _: i64 = p.rpush(&list, "d").await.unwrap();
    let items: Vec<String> = p.lrange(&list, 0, -1).await.unwrap();
    assert_eq!(items, ["a", "b", "c", "d"]);
    let head: String = p.lpop(&popped, None).await.unwrap();
    assert_eq!(head, "b", "a popped item came back");
    let _: i64 = p.sadd(&set, "d").await.unwrap();
    let mut members: Vec<String> = p.smembers(&set).await.unwrap();
    members.sort();
    assert_eq!(members, ["a", "b", "c", "d"]);
    let _: i64 = p.sadd(&removed, "c").await.unwrap();
    let mut members: Vec<String> = p.smembers(&removed).await.unwrap();
    members.sort();
    assert_eq!(members, ["b", "c"], "a removed member came back");
    let f: i64 = p.hincr(&hash, "f", 1).await.unwrap();
    assert_eq!(f, 3);
    let score: f64 = p.zincr(&zset, "m", 1).await.unwrap();
    assert_eq!(score, 3.0);
    let n: i64 = p.incr(&number, 1).await.unwrap();
    assert_eq!(n, 7);
    let len: i64 = p.append(&text, "z").await.unwrap();
    assert_eq!(len, 3);
}

fn is_try_again(e: &redis::RedisError) -> bool {
    e.code() == Some("TRYAGAIN")
}

/// A new primary has no copy of a key and cannot reach the old owners. It cannot know whether
/// the key exists, so a push returns `-TRYAGAIN` and does not start a new list. A plain `SET`
/// replaces the value whatever it was, so it still runs.
#[tokio::test]
async fn a_new_primary_that_cannot_ask_the_old_owners_refuses_a_push() {
    let net = Net::new();
    let flags = [
        "--replication-factor",
        "3",
        "--forward-write-timeout-ms",
        "200",
        "--forward-read-timeout-ms",
        "200",
    ];
    let nodes = net.start_agreed(3, &flags).await;
    wait_idle(&refs(&nodes), LONG).await;
    let mut c = nodes[0].redis().await;
    let keys: Vec<String> = (0..60).map(|i| format!("queue{i}")).collect();
    for k in &keys {
        let _: i64 = c.rpush(k, &["a", "b"]).await.unwrap();
    }
    drained(&refs(&nodes)).await;
    // No scan reaches the new node, so it keeps asking the old owners.
    for n in &nodes {
        n.node.faults.hold_scan.store(true, Ordering::Relaxed);
    }
    let joined = net.start(&[nodes[0].cluster_addr], &flags).await;
    let mut all = refs(&nodes);
    all.push(&joined);
    wait_agreed(&all, LONG).await;
    let key = keys
        .iter()
        .find(|k| joined.primary(k.as_bytes()) == joined.id)
        .unwrap();
    assert!(!joined.holds(key.as_bytes()));

    common::gossip::partition(&joined, &refs(&nodes));
    let mut j = joined.redis().await;
    let pushed: redis::RedisResult<i64> = j.rpush(key, "c").await;
    let err = pushed.expect_err("the push ran without the old value");
    assert!(is_try_again(&err), "{err}");
    assert!(!joined.holds(key.as_bytes()), "the push started a new list");
    let fresh = (0..)
        .map(|i| format!("fresh{i}"))
        .find(|k| joined.primary(k.as_bytes()) == joined.id)
        .unwrap();
    let _: () = j.set(&fresh, "v").await.unwrap();

    common::gossip::heal(&joined, &refs(&nodes));
    let len = wait_push(&mut j, key, "c").await;
    assert_eq!(len, 3);
    let items: Vec<String> = j.lrange(key, 0, -1).await.unwrap();
    assert_eq!(items, ["a", "b", "c"]);
    // A key that no old owner holds is a new key, and the push creates it.
    let unseen = (0..)
        .map(|i| format!("unseen{i}"))
        .find(|k| joined.primary(k.as_bytes()) == joined.id)
        .unwrap();
    let len = wait_push(&mut j, &unseen, "a").await;
    assert_eq!(len, 1);
    for n in &nodes {
        n.node.faults.hold_scan.store(false, Ordering::Relaxed);
    }
}

/// `RPUSH key item`, again while the reply is `-TRYAGAIN`.
async fn wait_push(c: &mut redis::aio::MultiplexedConnection, key: &str, item: &str) -> i64 {
    let deadline = Instant::now() + LONG;
    loop {
        let pushed: redis::RedisResult<i64> = c.rpush(key, item).await;
        match pushed {
            Ok(len) => return len,
            Err(e) if is_try_again(&e) && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
}

/// `SADD key member`, again while the reply is `-TRYAGAIN`.
async fn wait_add(c: &mut redis::aio::MultiplexedConnection, key: &str, member: &str) -> i64 {
    let deadline = Instant::now() + LONG;
    loop {
        let added: redis::RedisResult<i64> = c.sadd(key, member).await;
        match added {
            Ok(n) => return n,
            Err(e) if is_try_again(&e) && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
}
