mod common;

use std::time::Duration;

use common::cluster::{start_cluster, ClusterNode};
use common::gossip::wait_until;
use discus::node::Node;
use redis::AsyncCommands;

#[tokio::test]
async fn writes_beyond_maxmemory_evict_instead_of_failing() {
    let mut c = common::connect(&["--max-memory", "200000"]).await;
    for i in 0..400 {
        let _: () = c.set(format!("k{i}"), "x".repeat(1_000)).await.unwrap();
    }
    let present: i64 = redis::cmd("DBSIZE").query_async(&mut c).await.unwrap();
    assert!(present < 400 && present > 50, "present = {present}");
    let err = c
        .set::<_, _, ()>("huge", "x".repeat(300_000))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("OOM"), "{err}");
    let kept: i64 = c.exists("k399").await.unwrap();
    assert_eq!(kept, 1);
}

fn used_memory(info: &str) -> u64 {
    info.lines()
        .find_map(|l| l.strip_prefix("used_memory:"))
        .and_then(|v| v.trim().parse().ok())
        .expect("INFO memory has used_memory")
}

/// A write that adds many small members admits the bookkeeping of each member, so the store
/// stays within `maxmemory` after it.
#[tokio::test]
async fn a_write_of_many_small_members_stays_within_maxmemory() {
    let max = 200_000;
    let mut c = common::connect(&["--max-memory", &max.to_string()]).await;
    for i in 0..400 {
        let _: () = c.set(format!("k{i}"), "x".repeat(1_000)).await.unwrap();
    }
    let members: Vec<String> = (0..1_000).map(|i| i.to_string()).collect();
    let _: () = redis::cmd("SADD")
        .arg("s")
        .arg(&members)
        .query_async(&mut c)
        .await
        .unwrap();
    let fields: Vec<(String, String)> = (0..500).map(|i| (i.to_string(), "v".into())).collect();
    let _: () = redis::cmd("HSET")
        .arg("h")
        .arg(&fields)
        .query_async(&mut c)
        .await
        .unwrap();
    let info: String = redis::cmd("INFO")
        .arg("memory")
        .query_async(&mut c)
        .await
        .unwrap();
    assert!(used_memory(&info) <= max, "{info}");
}

const BUDGET: u64 = 300_000;
const RF3_BUDGET: &[&str] = &["--replication-factor", "3", "--max-memory", "300000"];
const QUIET: Duration = Duration::from_secs(20);

fn live(n: &ClusterNode, key: &str) -> bool {
    n.node.store.read(0, key.as_bytes(), |e| e.is_some())
}

fn evictions(n: &ClusterNode) -> u64 {
    n.node.store.evictions()
}

/// A primary evicts with a tombstone, so the replicas drop the key too.
#[tokio::test]
async fn an_evicted_key_is_absent_on_every_owner() {
    let c = start_cluster(3, RF3_BUDGET).await;
    let mut client = c.nodes[0].redis().await;
    let keys: Vec<String> = (0..600).map(|i| format!("e{i}")).collect();
    for k in &keys {
        let _: () = client.set(k, "x".repeat(1_000)).await.unwrap();
    }
    assert!(c.nodes.iter().map(evictions).sum::<u64>() > 0);
    let agreed = || {
        keys.iter().all(|k| {
            let here: Vec<bool> = c.nodes.iter().map(|n| live(n, k)).collect();
            here.iter().all(|&l| l) || here.iter().all(|&l| !l)
        })
    };
    assert!(wait_until(QUIET, agreed).await);
}

/// A node that is primary of none of the keys never evicts. The deletes of the primary keep it
/// within the budget, plus the tombstones that the deletes leave.
#[tokio::test]
async fn replica_only_nodes_stay_near_the_budget() {
    let c = start_cluster(3, RF3_BUDGET).await;
    let mut client = c.nodes[0].redis().await;
    for i in 0..600 {
        let k = c.key_on(0, &format!("r{i}"));
        let _: () = client.set(&k, "x".repeat(1_000)).await.unwrap();
    }
    assert!(evictions(&c.nodes[0]) > 0);
    let within = |n: &ClusterNode| {
        n.node.store.used_memory_dataset() <= BUDGET + n.node.store.config().tombstone_reserve
    };
    assert!(
        wait_until(QUIET, || c.nodes[1..].iter().all(within)).await,
        "dataset: {:?}",
        c.nodes
            .iter()
            .map(|n| n.node.store.used_memory_dataset())
            .collect::<Vec<_>>()
    );
    assert_eq!(evictions(&c.nodes[1]), 0);
    assert_eq!(evictions(&c.nodes[2]), 0);
}

/// An eviction runs inside the admit of a command, so its tombstone write must not become the
/// applied stamp that the command reports.
#[tokio::test]
async fn an_eviction_leaves_the_applied_stamp_alone() {
    let c = start_cluster(3, RF3_BUDGET).await;
    let mut client = c.nodes[0].redis().await;
    for i in 0..300 {
        let k = c.key_on(0, &format!("a{i}"));
        let _: () = client.set(&k, "x".repeat(1_000)).await.unwrap();
    }
    let store = &c.nodes[0].node.store;
    let before = store.evictions();
    Node::take_applied();
    store.reserve(BUDGET / 2);
    assert!(store.evictions() > before);
    assert!(store.tombstones() > 0);
    assert_eq!(Node::take_applied(), None);
}
