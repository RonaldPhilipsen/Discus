//! Miss-driven read repair (spec section 8.2).
//!
//! A replica that has no entry for a key asks the primary, then the other owners, and stores
//! what it finds. A tombstone is an entry, so repair never brings back a deleted key, and a key
//! with a local tombstone is not repaired.

use std::sync::Arc;

use bytes::Bytes;
use discus_placement::NodeId;
use discus_resp::Command;
use discus_transport::Lane;
use discus_wire::{DbKey, Message};

use crate::Node;

/// True for a write that replaces its key whatever the key holds: `SET` without an option that
/// reads the old entry, `DEL`, `UNLINK`, `MSET`, and the internal put without `NX`. Every other write
/// builds its result on the stored value, so it must not run on an older copy or on a missing
/// one (spec section 8.3).
pub fn overwrites(cmd: &Command) -> bool {
    let Some(name) = cmd.first() else {
        return false;
    };
    let option = |names: &[&[u8]]| {
        cmd.iter()
            .skip(3)
            .any(|a| names.iter().any(|n| a.eq_ignore_ascii_case(n)))
    };
    if name.eq_ignore_ascii_case(b"SET") {
        !option(&[b"NX", b"XX", b"GET", b"KEEPTTL"])
    } else if name.eq_ignore_ascii_case(b"DISCUS.PUT") {
        !option(&[b"NX"])
    } else {
        [&b"DEL"[..], b"UNLINK", b"MSET"]
            .iter()
            .any(|n| name.eq_ignore_ascii_case(n))
    }
}

/// Ask every node of `sources` for `key` of database `db` at once and apply what is newer.
/// Returns whether this node now knows the newest copy among them: every source answered, or
/// the failure detector does not see the silent ones as alive. A source that is down cannot
/// hold a copy that a client can still reach, but a source that is only slow can.
///
/// Each request has the write forward timeout, because a write waits for the answer.
pub async fn confirm(
    node: &Arc<Node>,
    db: u32,
    key: &Bytes,
    sources: Vec<NodeId>,
    generation: u64,
) -> bool {
    let (Some(link), Some(replicator)) = (node.link(), node.replicator()) else {
        return true;
    };
    let timeout = link.write_timeout();
    let asked = futures::future::join_all(sources.into_iter().map(|source| async move {
        let build = |_: &_| {
            Ok(Message::Fetch {
                keys: vec![DbKey::new(db, key.clone())],
            })
        };
        let reply = node
            .request(source, Lane::Command, build, timeout, false)
            .await;
        (source, reply)
    }))
    .await;
    let mut known = true;
    for (source, reply) in asked {
        match reply {
            Ok(Message::Entries(batch)) => {
                replicator.apply_entries(node, batch.entries);
            }
            _ if node.sees_alive(source) => {
                tracing::debug!(%source, "a takeover source did not answer");
                known = false;
            }
            _ => {}
        }
    }
    if known {
        replicator.confirmed(db, key, generation);
    }
    known
}

/// The nodes to ask before `key` of database `db` is served here, in order. Empty when the local
/// entry (or tombstone) is there, or when this node is the primary of a read and no handoff
/// toward it is incomplete.
///
/// While a handoff toward this node is incomplete, the previous owners come first, for reads
/// and writes. A write then applies to the handed-off value, so an `INCR` on a moved key does
/// not restart from zero (spec section 5.2).
pub fn sources(node: &Node, db: u32, key: &[u8], write: bool, owners: &[NodeId]) -> Vec<NodeId> {
    let Some(replicator) = node.replicator() else {
        return Vec::new();
    };
    // Only a replica read asks the other owners. Every other command asks only the handoff
    // sources, so without an incomplete handoff the answer is empty and the store lookup is
    // skipped.
    let replica_read = !write && owners.first() != Some(&node.id) && owners.contains(&node.id);
    if !replica_read && !replicator.handoff_pending() {
        return Vec::new();
    }
    if node.store.version(db, key).is_some() {
        return Vec::new();
    }
    let mut out = replicator.fallback_sources(node, key);
    if replica_read {
        for &o in owners {
            if o != node.id && !out.contains(&o) {
                out.push(o);
            }
        }
    }
    out
}

/// The keys of `keys` in database `db` to fetch before a multi-key part runs here, each with
/// its [`sources`].
pub fn plan<'a>(
    node: &Node,
    db: u32,
    keys: impl IntoIterator<Item = &'a Bytes>,
    write: bool,
) -> Vec<(Bytes, Vec<NodeId>)> {
    let Some(replicator) = node.replicator() else {
        return Vec::new();
    };
    // One look at the handoff state for the whole part, as for a single key.
    let replicas = !write && node.link().is_some_and(|l| l.read_from_replicas());
    if !replicas && !replicator.handoff_pending() {
        return Vec::new();
    }
    keys.into_iter()
        .filter_map(|k| {
            let found = sources(node, db, k, write, &node.owners(k));
            (!found.is_empty()).then(|| (k.clone(), found))
        })
        .collect()
}

/// [`fetch`] every key of `plan` at once.
pub async fn fetch_all(node: &Arc<Node>, db: u32, plan: Vec<(Bytes, Vec<NodeId>)>) {
    futures::future::join_all(
        plan.into_iter()
            .map(|(key, sources)| async move { fetch(node, db, &key, sources).await }),
    )
    .await;
}

/// Ask `sources` in order for `key` of database `db` and apply the first answer that has it. Each
/// request has the read forward timeout. A failed source is skipped.
pub async fn fetch(node: &Arc<Node>, db: u32, key: &Bytes, sources: Vec<NodeId>) {
    let (Some(link), Some(replicator)) = (node.link(), node.replicator()) else {
        return;
    };
    for source in sources {
        let build = |_: &_| {
            Ok(Message::Fetch {
                keys: vec![DbKey::new(db, key.clone())],
            })
        };
        let reply = node
            .request(source, Lane::Command, build, link.read_timeout(), false)
            .await;
        if let Ok(Message::Entries(batch)) = reply {
            let found = !batch.entries.is_empty();
            replicator.apply_entries(node, batch.entries);
            if found {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(s: &str) -> Command {
        s.split(' ')
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect()
    }

    #[test]
    fn only_a_write_that_ignores_the_old_value_overwrites() {
        for yes in [
            "SET k v",
            "set k v EX 10",
            "SET k v PXAT 1",
            "DEL a b",
            "unlink a",
            "MSET a 1 b 2",
            "DISCUS.PUT k x",
        ] {
            assert!(overwrites(&cmd(yes)), "{yes}");
        }
        for no in [
            "SET k v NX",
            "SET k v xx",
            "SET k v GET",
            "SET k v KEEPTTL",
            "DISCUS.PUT k x NX",
            "RPUSH l a",
            "LPOP l",
            "SADD s m",
            "SREM s m",
            "HSET h f v",
            "ZADD z 1 m",
            "INCR n",
            "APPEND t x",
            "EXPIRE k 10",
            "GETDEL k",
            "DISCUS.TAKE k",
        ] {
            assert!(!overwrites(&cmd(no)), "{no}");
        }
    }
}
