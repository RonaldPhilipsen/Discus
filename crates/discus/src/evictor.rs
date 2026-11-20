//! Which keys this node evicts under memory pressure, and how (spec section 11).
//!
//! Replicas ignore the budget, so only the primary of a key evicts it, and the eviction is a
//! delete that replicates, as Valkey propagates a `DEL` for each evicted key. A key that this
//! node no longer owns has no replica here to keep in step, so it goes too.

use std::sync::Weak;

use bytes::Bytes;
use discus_placement::NodeId;
use discus_store::Evictor;

use crate::node::Node;

pub(crate) struct NodeEvictor {
    pub(crate) node: Weak<Node>,
}

/// Whether `me` may evict a key with `owners`, primary first.
fn evictable(me: NodeId, owners: &[NodeId]) -> bool {
    owners.first() == Some(&me) || !owners.contains(&me)
}

impl Evictor for NodeEvictor {
    fn may_evict(&self, _db: u32, key: &[u8]) -> bool {
        self.node
            .upgrade()
            .is_some_and(|node| evictable(node.id, &node.owners(key)))
    }

    fn evict(&self, db: u32, key: &Bytes) -> bool {
        let Some(node) = self.node.upgrade() else {
            return false;
        };
        let owners = node.owners(key);
        let replicated = owners.first() == Some(&node.id) && owners.iter().any(|&o| o != node.id);
        if !replicated {
            return node.store.remove(db, key);
        }
        let Ok(stamp) = node.stamp() else {
            return false;
        };
        node.write_unrecorded(db, key, stamp, |slot| {
            let live = slot.is_some();
            slot.set(None);
            live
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
}
