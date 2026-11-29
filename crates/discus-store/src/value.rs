//! The value types that a key can hold.

use std::collections::{HashMap, HashSet, VecDeque};

use bytes::Bytes;

use crate::ZSet;

/// A stored value. A collection is one value, mutated under the shard lock.
///
/// Every key holds an `Entry` inline in the hash table slot, and an empty slot is as large as a
/// full one. So the collections are boxed: an inline `ZSet` made every slot 168 bytes, and a
/// string key pays for the slot, not for its own size.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Str(Bytes),
    Hash(Box<HashMap<Bytes, Bytes>>),
    Set(Box<HashSet<Bytes>>),
    ZSet(Box<ZSet>),
    List(Box<VecDeque<Bytes>>),
}

impl Value {
    /// The name that `TYPE` reports.
    pub fn kind(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::Hash(_) => "hash",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
            Value::List(_) => "list",
        }
    }
}
