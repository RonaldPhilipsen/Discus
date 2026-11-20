//! Which keys this node evicts under memory pressure, and how (spec section 11).
//!
//! Replicas ignore the budget, so only the primary of a key evicts it, and the eviction is a
//! delete that replicates, as Valkey propagates a `DEL` for each evicted key. A key that this
//! node no longer owns has no replica here to keep in step, so it goes too.

use std::sync::Weak;

use bytes::Bytes;
use discus_placement::{NodeId, Version};
use discus_store::{Entry, Evictor};

use crate::node::Node;

pub(crate) struct NodeEvictor {
    pub(crate) node: Weak<Node>,
}

/// Whether `me` may evict a key with `owners`, primary first.
fn evictable(me: NodeId, owners: &[NodeId]) -> bool {
    owners.first() == Some(&me) || !owners.contains(&me)
}

/// Whether `e` is still the live entry that the store sampled.
fn is_sampled(e: Option<&Entry>, sampled: Version) -> bool {
    e.is_some_and(|e| !e.tombstone && e.version == sampled)
}

impl Evictor for NodeEvictor {
    fn may_evict(&self, _db: u32, key: &[u8]) -> bool {
        self.node
            .upgrade()
            .is_some_and(|node| evictable(node.id, &node.owners(key)))
    }

    fn evict(&self, db: u32, key: &Bytes, sampled: Version) -> bool {
        let Some(node) = self.node.upgrade() else {
            return false;
        };
        // The epoch can change after the sample: a node that became a replica of the key must
        // not drop its copy.
        let owners = node.owners(key);
        if !evictable(node.id, &owners) {
            return false;
        }
        let replicated = owners.first() == Some(&node.id) && owners.iter().any(|&o| o != node.id);
        if !replicated {
            return node
                .store
                .remove_if(db, key, |e| is_sampled(Some(e), sampled));
        }
        let Ok(stamp) = node.stamp() else {
            return false;
        };
        node.write_unrecorded(db, key, stamp, |slot| {
            if !is_sampled(slot.as_ref(), sampled) {
                return false;
            }
            slot.set(None);
            true
        })
        .0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn may_evict_rules() {
        let [me, a, b] = [1, 2, 3].map(NodeId::from_u128);
        assert!(evictable(me, &[me, a, b]));
        assert!(!evictable(me, &[a, me, b]));
        assert!(evictable(me, &[a, b]));
    }

    #[test]
    fn only_the_sampled_version_is_evicted() {
        let [me, other] = [1, 2].map(NodeId::from_u128);
        let at = |t, origin| Version::new(discus_placement::NTP64(t), origin);
        let entry = |version| Entry {
            version,
            ..Entry::new(discus_store::Value::Str("v".into()), None)
        };
        let sampled = at(5, me);
        assert!(is_sampled(Some(&entry(sampled)), sampled));
        assert!(!is_sampled(Some(&entry(at(6, other))), sampled));
        assert!(!is_sampled(None, sampled));
        let tomb = Entry {
            tombstone: true,
            ..entry(sampled)
        };
        assert!(!is_sampled(Some(&tomb), sampled));
    }

    /// A single node evicts with a plain remove, which keeps a value written after the sample.
    #[test]
    fn a_write_after_the_sample_survives() {
        let config = crate::Config::parse_from(["discus"]).unwrap();
        let live = crate::settings::Live::new(crate::settings::Reloadable::from_config(&config));
        let security = std::sync::Arc::new(crate::security::tests::security(&[]));
        let node = std::sync::Arc::new(Node::new(config, security, live));
        let evictor = NodeEvictor {
            node: std::sync::Arc::downgrade(&node),
        };
        let key = Bytes::from_static(b"k");
        let put = || {
            let stamp = node.stamp().unwrap();
            node.write(0, &key, stamp, |s| {
                s.set(Some(Entry::new(discus_store::Value::Str("v".into()), None)))
            });
            node.store.stored_version(0, &key).unwrap()
        };
        let sampled = put();
        let newer = put();
        assert!(!evictor.evict(0, &key, sampled));
        assert_eq!(node.store.stored_version(0, &key), Some(newer));
        assert!(evictor.evict(0, &key, newer));
        assert_eq!(node.store.stored_version(0, &key), None);
    }
}
