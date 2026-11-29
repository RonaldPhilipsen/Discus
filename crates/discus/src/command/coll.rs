//! Typed access to collection values under the shard lock.

use std::collections::{HashMap, HashSet, VecDeque};

use bytes::Bytes;
use discus_store::entry::MEMBER_OVERHEAD;
use discus_store::{Entry, Value as Stored, ZSet};

use super::error::CommandError;
use super::util::{admit, check_key};
use crate::node::Node;

/// A collection type that a key can hold.
pub trait Collection: Default {
    fn from_mut(v: &mut Stored) -> Option<&mut Self>;
    fn from_ref(v: &Stored) -> Option<&Self>;
    fn into_stored(self) -> Stored;
    fn count(&self) -> usize;
    /// How many members the collection gains from `adds` at most.
    fn fresh(&self, adds: Vec<&Bytes>) -> usize;
}

macro_rules! collection {
    ($ty:ty, $variant:ident, |$c:ident, $m:ident| $contains:expr) => {
        impl Collection for $ty {
            fn from_mut(v: &mut Stored) -> Option<&mut Self> {
                match v {
                    Stored::$variant(c) => Some(c),
                    _ => None,
                }
            }
            fn from_ref(v: &Stored) -> Option<&Self> {
                match v {
                    Stored::$variant(c) => Some(c),
                    _ => None,
                }
            }
            fn into_stored(self) -> Stored {
                Stored::$variant(Box::new(self))
            }
            fn count(&self) -> usize {
                self.len()
            }
            fn fresh(&self, adds: Vec<&Bytes>) -> usize {
                let $c = self;
                adds.into_iter()
                    .filter(|m| {
                        let $m: &[u8] = m;
                        !$contains
                    })
                    .collect::<HashSet<_>>()
                    .len()
            }
        }
    };
}

collection!(HashMap<Bytes, Bytes>, Hash, |h, m| h.contains_key(m));
collection!(HashSet<Bytes>, Set, |s, m| s.contains(m));
collection!(ZSet, ZSet, |z, m| z.score(m).is_some());

impl Collection for VecDeque<Bytes> {
    fn from_mut(v: &mut Stored) -> Option<&mut Self> {
        match v {
            Stored::List(l) => Some(l),
            _ => None,
        }
    }
    fn from_ref(v: &Stored) -> Option<&Self> {
        match v {
            Stored::List(l) => Some(l),
            _ => None,
        }
    }
    fn into_stored(self) -> Stored {
        Stored::List(Box::new(self))
    }
    fn count(&self) -> usize {
        self.len()
    }
    /// A list keeps duplicates, so every add is a new member.
    fn fresh(&self, adds: Vec<&Bytes>) -> usize {
        adds.len()
    }
}

/// Mutate the collection at `key`. A missing key gives `f` an empty collection, and a collection
/// that ends up empty is deleted. A key of another type gives `WrongType`.
///
/// `f` must not change the collection when it returns an error: the key then counts as
/// unchanged, keeps its version, and does not replicate.
///
/// `grow_bytes` is the payload that the call can add. It is admitted against `maxmemory` first.
/// `adds` are the members that `f` may add. The ones that [`Collection::fresh`] counts must fit
/// under the member limit before `f` runs.
pub fn mutate<'a, C: Collection, R>(
    node: &Node,
    db: u32,
    key: &Bytes,
    grow_bytes: usize,
    adds: impl IntoIterator<Item = &'a Bytes>,
    f: impl FnOnce(&mut C) -> Result<R, CommandError>,
) -> Result<R, CommandError> {
    check_key(node, key)?;
    // The size estimate adds a fixed cost per member, so a write of many small members admits
    // that cost too. A member that exists already makes this an over-estimate.
    let adds: Vec<&Bytes> = adds.into_iter().collect();
    admit(
        node,
        key.len() + grow_bytes + adds.len() * MEMBER_OVERHEAD as usize,
    )?;
    let stamp = node.stamp()?;
    node.write(db, key, stamp, |slot| {
        let mut entry = slot
            .untracked()
            .take()
            .unwrap_or_else(|| Entry::new(C::default().into_stored(), None));
        let Some(coll) = C::from_mut(&mut entry.value) else {
            *slot.untracked() = Some(entry);
            return Err(CommandError::WrongType);
        };
        let fresh = coll.fresh(adds);
        let result = guard(node, coll.count() + fresh).and_then(|()| f(coll));
        let keep = coll.count() > 0;
        if keep {
            *slot.untracked() = Some(entry);
        }
        if result.is_ok() {
            slot.touch();
        }
        result
    })
}

/// Read the collection at `key` of database `db`. A missing key gives `None`.
pub fn view<C: Collection, R>(
    node: &Node,
    db: u32,
    key: &[u8],
    f: impl FnOnce(Option<&C>) -> R,
) -> Result<R, CommandError> {
    node.store.read(db, key, |e| match e {
        None => Ok(f(None)),
        Some(e) => C::from_ref(&e.value)
            .map(|c| f(Some(c)))
            .ok_or(CommandError::WrongType),
    })
}

/// Refuse to grow a collection past the configured member limit.
fn guard(node: &Node, members_after: usize) -> Result<(), CommandError> {
    if members_after > node.config.max_collection_members {
        return Err(CommandError::Custom("ERR collection too large".into()));
    }
    Ok(())
}
