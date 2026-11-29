//! Memory admission and sampled approximate-LRU eviction.

use std::sync::atomic::Ordering;

use bytes::Bytes;

use crate::{Store, Version};

/// Entries that one eviction step samples from a shard.
const EVICTION_SAMPLES: usize = 5;

/// Live entries that one eviction step reads to find its sample. With an evictor that refuses
/// some keys, the sample can come out smaller, but the step stays bounded under the shard lock.
const EVICTION_SCAN: usize = EVICTION_SAMPLES * 4;

/// Decides which keys this node may evict and how. Without one the store removes the sampled
/// entry itself.
pub trait Evictor: Send + Sync {
    /// Whether this node can evict `key`. Runs under a shard lock: no store calls.
    fn may_evict(&self, db: u32, key: &[u8]) -> bool;
    /// Evict `key` if its entry still has the version `sampled`. Runs with no store lock held,
    /// so a write can land after the sample: that newer entry must stay. Returns true when the
    /// sampled entry is gone.
    fn evict(&self, db: u32, key: &Bytes, sampled: Version) -> bool;
}

/// The outcome of asking the store for room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admit {
    Ok,
    /// The request alone is larger than the whole memory budget.
    TooLarge,
    /// Nothing more could be freed and the memory is still over the budget.
    Full,
}

impl Store {
    /// Make room for `bytes` more. The order is the one of spec section 11: sampled
    /// least-recently-used entries, then the pressure hook (the oldest hints), then the oldest
    /// tombstones, which marks their shards `needs_refill`.
    ///
    /// `Full` comes only after everything that can be freed is gone: a scan found no evictable
    /// entry, and no pressure or tombstone is left to give.
    ///
    /// A request larger than `max_memory` is refused up front, so one huge value cannot flush
    /// the whole store. Room is made under [`Store::budget`], which a cap can lower below
    /// `max_memory`. Callers must not hold a store lock while they call this.
    pub fn reserve(&self, bytes: u64) -> Admit {
        if bytes > self.config.max_memory {
            return Admit::TooLarge;
        }
        let max = self.budget();
        // A node over the budget with only replica keys has nothing to evict. Freeing hints or
        // tombstones makes no key evictable, so one scan that finds nothing ends the scans for
        // this call. Without this, each freed tombstone costs one more scan of every shard.
        let mut evictable = true;
        loop {
            // One read per step: with a memory source, another thread's free can lower the
            // value between two reads.
            let over = (self.used_memory() + bytes).saturating_sub(max);
            if over == 0 {
                break;
            }
            if evictable && self.evict_one() {
                continue;
            }
            evictable = false;
            let want = over;
            if self.pressure.get().is_some_and(|free| free(want) > 0) {
                continue;
            }
            if !self.drop_oldest_tombstone() {
                break;
            }
        }
        if self.used_memory() + bytes > max {
            Admit::Full
        } else {
            Admit::Ok
        }
    }

    /// Evict the oldest of a small sample of live entries, of any database, from the next shard
    /// that has one. Tombstones are never sampled, and with an evictor only the entries that
    /// it may evict are. Returns false when no shard gave an entry that was evicted.
    pub fn evict_one(&self) -> bool {
        let n = self.shards.len();
        let evictor = self.evictor.get();
        let first = self.evict_shard.fetch_add(1, Ordering::Relaxed);
        for offset in 0..n {
            let shard = &self.shards[(first + offset) % n];
            let mut guard = shard.inner.write();
            if guard.map_len() == guard.tomb_len() {
                continue;
            }
            // A random run of buckets, as Valkey samples for eviction.
            let start = fastrand::usize(..guard.num_buckets());
            let victim: Option<(u32, Bytes, Version)> = guard
                .entries_from(start)
                .filter(|(_, _, e)| !e.tombstone)
                .take(EVICTION_SCAN)
                .filter(|(db, k, _)| evictor.is_none_or(|v| v.may_evict(*db, k)))
                .take(EVICTION_SAMPLES)
                .min_by_key(|(_, _, e)| e.last_access_ms)
                .map(|(db, k, e)| (db, k.clone(), e.version));
            let Some((db, k, version)) = victim else {
                continue;
            };
            let evicted = match evictor {
                None => self.take(&mut guard, db, &k).is_some(),
                Some(v) => {
                    // The evictor writes through the store, which takes this lock again.
                    drop(guard);
                    v.evict(db, &k, version)
                }
            };
            if evicted {
                self.evicted.fetch_add(1, Ordering::Relaxed);
                return true;
            }
        }
        false
    }

    /// Set the evictor. Only the first call has an effect.
    pub fn set_evictor(&self, e: Box<dyn Evictor>) {
        let _ = self.evictor.set(e);
    }

    /// Total entries evicted for memory since start.
    pub fn evictions(&self) -> u64 {
        self.evicted.load(Ordering::Relaxed)
    }
}
