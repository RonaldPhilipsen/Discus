//! Replication, read repair, hinted handoff, handoff, and promotion reconciliation (spec
//! sections 5.2, 8.2, and 9).
//!
//! The primary acknowledges a write once it applied it locally (`W = 1`). Then
//! [`Replicator::written`] queues the keys for every other current owner. One sender task per
//! peer drains its queue in batches on the bulk lane. A replica applies an entry only if its
//! version is newer, so replication is idempotent and order-tolerant.
//!
//! A write that cannot reach a peer becomes a hint: after a failed batch, while the peer is
//! down, and when its queue overflows. The sender replays the hints in HLC order when a probe
//! succeeds and the epoch lists the peer as `NORMAL`, or when a lagging queue drains.

pub mod digest;
mod handoff;
mod hints;
mod queue;
pub mod repair;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use discus_placement::{ClusterId, Epoch, NodeId, Version};
use discus_store::{refill_bucket, AsDbKey, DbKey, Entry, EntryCursor, Store};
use discus_transport::{Lane, PeerInfo, TransportError};
use discus_wire::{Batch, BatchAck, Message};
use parking_lot::{Mutex, RwLock};
use smallvec::SmallVec;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{Config, Node};
use hints::{HintLimits, HintStore};
use queue::PeerQueue;

/// The most bytes of entries in one replication batch.
const BATCH_BYTES: u64 = 4 << 20;
/// Hints in one `HINT_REPLAY` batch.
const REPLAY_BATCH: usize = 256;
/// An incoming handoff this old asks its sources whether they are idle.
const PROBE_AFTER: Duration = Duration::from_secs(2);
/// How often the replicator reports its gauges and ages out hints.
const TICK: Duration = Duration::from_secs(1);
/// Scheduler turns the sender waits after a wake before it takes the queue. The first write of a
/// burst wakes the sender, and tokio would run it right after that client task, so each batch
/// would carry one key. Each yield lets the other ready tasks run first, so their writes join the
/// batch. A timer would wait at least 1 ms.
const SEND_YIELDS: usize = 2;
/// The most keys that [`Settle::confirmed`] keeps. A key past the cap is confirmed again by each
/// write.
const CONFIRMED_KEYS: usize = 1 << 16;

/// One epoch change that removed members, until the reconciliation of this node for it ends.
/// This node became the primary of the keys whose primary is in `gone`.
struct Promotion {
    old: Arc<Epoch>,
    new: discus_placement::EpochId,
    gone: BTreeSet<NodeId>,
    started: Instant,
}

/// The keys that this node took over as primary and whose newest copy can still be on another
/// node (spec section 8.3).
#[derive(Default)]
struct Settle {
    promotions: Vec<Promotion>,
    /// The keys that a write confirmed with every source since `generation` changed.
    confirmed: HashSet<DbKey>,
    /// Changes with every new promotion and every new incoming handoff: each one adds sources.
    generation: u64,
}

/// The replication settings from the flags.
#[derive(Debug, Clone, Copy)]
pub struct Settings {
    pub queue_keys: usize,
    pub batch_keys: usize,
    pub retry: Duration,
    pub rf: usize,
    pub tombstone_ttl: Duration,
    pub hints: HintLimits,
    pub handoff: bool,
    pub handoff_timeout: Duration,
}

impl Settings {
    pub fn from_config(c: &Config) -> Settings {
        Settings {
            queue_keys: c.replication_queue_keys.max(1),
            batch_keys: c.replication_batch_keys.max(1),
            retry: Duration::from_millis(c.replication_retry_ms.max(1)),
            rf: c.replication_factor,
            tombstone_ttl: Duration::from_millis(c.tombstone_ttl_ms),
            hints: HintLimits {
                max_entries: c.hint_max_entries.max(1),
                max_bytes: c.hint_max_bytes,
                global_bytes: c.max_memory / 100 * c.hint_memory_percent,
                max_age: Duration::from_millis(c.tombstone_ttl_ms),
            },
            #[cfg(feature = "testing")]
            handoff: c.handoff,
            #[cfg(not(feature = "testing"))]
            handoff: true,
            handoff_timeout: Duration::from_millis(c.handoff_timeout_ms),
        }
    }
}

/// A key that writes wait on, and the highest version that each peer stored by an acknowledged
/// batch while it was watched.
#[derive(Default)]
struct Watched {
    waiters: u32,
    stored: SmallVec<(NodeId, Version), 2>,
}

/// The keys of one waiting write in the table of watched keys. The drop removes them.
pub struct AckWatch {
    replicator: Arc<Replicator>,
    keys: Vec<DbKey>,
}

impl AckWatch {
    pub fn keys(&self) -> &[DbKey] {
        &self.keys
    }
}

impl Drop for AckWatch {
    fn drop(&mut self) {
        let r = &self.replicator;
        let mut watched = r.watched.lock();
        for k in &self.keys {
            let Some(w) = watched.get_mut(k) else {
                continue;
            };
            w.waiters -= 1;
            if w.waiters == 0 {
                watched.remove(k);
                r.watching.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }
}

pub struct Replicator {
    me: Weak<Replicator>,
    node: Weak<Node>,
    id: NodeId,
    store: Arc<Store>,
    settings: Settings,
    peers: RwLock<HashMap<NodeId, Arc<PeerQueue>>>,
    hints: Mutex<HintStore>,
    /// Changes after a batch ends, so a command that waits for an acknowledgment looks again.
    progress: watch::Sender<u64>,
    /// The keys that writes wait on (spec "When a peer acknowledged a write"). Lock order: after
    /// `peers` and `hints`.
    watched: Mutex<HashMap<DbKey, Watched>>,
    /// The keys in `watched`, so the send loop skips the table while no write waits. It changes
    /// only under the `watched` lock.
    watching: AtomicUsize,
    /// The hint bytes charged to the store budget.
    charged: AtomicU64,
    /// The last message from each peer, to measure an absence on rejoin.
    contacts: Mutex<HashMap<NodeId, Instant>>,
    started: Instant,
    stop: CancellationToken,
    /// Lock order: the epoch lock comes first. Code that holds this lock never reads the
    /// epochs and never drops an `EpochPin`, because a pin takes the epoch lock on drop.
    handoff: Mutex<handoff::State>,
    /// Lock order: after the epoch lock and `handoff`.
    settle: Mutex<Settle>,
    /// The promotions in `settle`, so a write skips the lock while there is none.
    promoting: AtomicUsize,
    scan_wake: tokio::sync::Notify,
    scans: AtomicU64,
    ready: AtomicBool,
    probing: AtomicBool,
    /// The newest epoch generation of a batch that a peer sent, recorded before its entries
    /// apply. `handoff::drop_lost` keeps every key once it passes the current generation.
    pub(crate) peer_generation: AtomicU64,
    /// Adoptions since start, counted under the epoch lock in `register`. The drop of moved
    /// keys keeps every key once this changes during its pass.
    pub(crate) adoptions: AtomicU64,
}

impl Replicator {
    pub fn new(node: &Arc<Node>) -> Arc<Replicator> {
        let settings = Settings::from_config(&node.config);
        let replicator = Arc::new_cyclic(|me| Replicator {
            me: me.clone(),
            node: Arc::downgrade(node),
            id: node.id,
            store: node.store.clone(),
            settings,
            peers: RwLock::new(HashMap::new()),
            hints: Mutex::new(HintStore::new(settings.hints)),
            progress: watch::Sender::new(0),
            watched: Mutex::new(HashMap::new()),
            watching: AtomicUsize::new(0),
            charged: AtomicU64::new(0),
            contacts: Mutex::new(HashMap::new()),
            started: Instant::now(),
            stop: CancellationToken::new(),
            handoff: Mutex::new(handoff::State::default()),
            settle: Mutex::new(Settle::default()),
            promoting: AtomicUsize::new(0),
            scan_wake: tokio::sync::Notify::new(),
            scans: AtomicU64::new(0),
            ready: AtomicBool::new(false),
            probing: AtomicBool::new(false),
            peer_generation: AtomicU64::new(0),
            adoptions: AtomicU64::new(0),
        });
        // Under memory pressure the store frees the oldest hints after its normal entries
        // (spec section 11).
        let weak = Arc::downgrade(&replicator);
        node.store.set_pressure(Box::new(move |want| {
            weak.upgrade().map_or(0, |r| r.free_hints(want))
        }));
        // A primary eviction tombstones and queues the key here, so the replicas delete it too.
        node.store
            .set_evictor(Box::new(crate::evictor::NodeEvictor {
                node: Arc::downgrade(node),
            }));
        replicator
    }

    /// Run the gauge reporter and the rejoin listener until `stop`. Sender tasks start with
    /// their first key.
    pub fn spawn(self: &Arc<Self>, stop: CancellationToken) {
        let weak = Arc::downgrade(self);
        discus_telemetry::global().observe_replication(move || {
            weak.upgrade().map(|r| r.peer_metrics()).unwrap_or_default()
        });
        let me = self.clone();
        let s = stop.clone();
        tokio::spawn(async move { me.scan_loop(s).await });
        let me = self.clone();
        discus_store::every(TICK, stop.clone(), move || {
            me.tick();
            std::future::ready(())
        });
        let (mine, s) = (self.stop.clone(), stop.clone());
        tokio::spawn(async move {
            s.cancelled().await;
            mine.cancel();
        });
        let Some(membership) = self.node.upgrade().and_then(|n| n.membership().cloned()) else {
            return;
        };
        let me = self.clone();
        let events = membership.subscribe();
        tokio::spawn(discus_store::on_events(events, stop, move |event| {
            use discus_membership::Event;
            match event {
                Event::Rejoining { .. } => me.rejoining(me.absence()),
                Event::ClusterLost { .. } => me.flush(),
                _ => {}
            }
        }));
    }

    /// The replication gauges of every peer with a queue. `on_epoch` drops the queue of a peer
    /// that left, so the peer leaves the export too.
    fn peer_metrics(&self) -> Vec<discus_telemetry::metrics::PeerReplication> {
        self.peers
            .read()
            .values()
            .filter_map(|q| {
                Some(discus_telemetry::metrics::PeerReplication {
                    peer: q.label.clone()?,
                    depth: q.len() as u64,
                    lag: q.lag(),
                })
            })
            .collect()
    }

    fn tick(&self) {
        let metrics = discus_telemetry::global();
        metrics.tombstones(self.store.tombstones() as u64);
        let evicted = self.hints.lock().expire(Instant::now());
        self.count_evicted(&evicted);
        self.sync_charge();
        // A hint can be recorded for a peer whose queue is up: a write that saw the queue down
        // while it came back up, or an entry that the peer did not store. Nothing else replays
        // those.
        let targets = self.hints.lock().targets();
        if !targets.is_empty() {
            let peers = self.peers.read();
            for t in targets {
                if let Some(q) = peers.get(&t).filter(|q| !q.is_down()) {
                    q.want_replay();
                }
            }
        }
        if let Some(node) = self.node.upgrade() {
            let current = node.epochs().current().clone();
            self.prune_handoffs(&current);
            self.prune_promotions();
            self.probe_sources(&node);
        }
    }

    /// Ask the sources of incoming handoffs older than [`PROBE_AFTER`] whether they are idle. A
    /// source that adopted the epoch of the change and has no scan left will never send a done
    /// batch, for example after it gave up on this node, so it no longer counts.
    fn probe_sources(&self, node: &Arc<Node>) {
        let waiting: Vec<(NodeId, u64)> = {
            let st = self.handoff.lock();
            st.incoming
                .iter()
                .filter(|inc| inc.started.elapsed() >= PROBE_AFTER)
                .flat_map(|inc| inc.sources.iter().map(|s| (*s, inc.new.generation)))
                .collect()
        };
        if waiting.is_empty() || self.probing.swap(true, Ordering::AcqRel) {
            return;
        }
        let (Some(me), node) = (self.me.upgrade(), node.clone()) else {
            return;
        };
        tokio::spawn(async move {
            for (source, generation) in waiting {
                let probe = Message::Handoff(Batch::new(node.epoch_id()));
                if let Ok(Message::BatchAck(a)) = me.send(&node, source, probe).await {
                    if a.idle && a.epoch.generation >= generation {
                        let finished = me.handoff.lock().done(source, a.epoch);
                        drop(finished);
                    }
                }
            }
            me.probing.store(false, Ordering::Release);
        });
    }

    /// Register the handoffs of an adoption from `old` to `new`. `Node::adopt_epoch` calls
    /// this under the epoch lock, and `pin` pins `old` without taking the lock again.
    pub fn register(
        &self,
        old: &Arc<Epoch>,
        new: &Arc<Epoch>,
        mut pin: impl FnMut() -> Option<crate::node::EpochPin>,
    ) {
        self.adoptions.fetch_add(1, Ordering::SeqCst);
        let gone = digest::removed(old, new);
        let promoted = !gone.is_empty() && new.member(self.id).is_some();
        if !self.settings.handoff && !promoted {
            return;
        }
        let (outgoing, incoming) = if self.settings.handoff {
            handoff::changes(old, new, self.id, self.settings.rf)
        } else {
            (None, None)
        };
        if promoted || incoming.is_some() {
            let mut settle = self.settle.lock();
            settle.generation += 1;
            settle.confirmed.clear();
            if promoted {
                settle.promotions.push(Promotion {
                    old: old.clone(),
                    new: new.id(),
                    gone,
                    started: Instant::now(),
                });
                self.promoting
                    .store(settle.promotions.len(), Ordering::Release);
            }
        }
        let mut st = self.handoff.lock();
        if let Some(gained) = outgoing {
            if let Some(pin) = pin() {
                st.pending.push(handoff::Outgoing {
                    old: old.clone(),
                    gained,
                    _pin: pin,
                });
                self.scan_wake.notify_one();
            }
        }
        if let Some(sources) = incoming {
            if let Some(pin) = pin() {
                st.expect(handoff::Incoming {
                    old: old.clone(),
                    new: new.id(),
                    sources,
                    started: Instant::now(),
                    _pin: pin,
                });
            }
        }
    }

    /// Forget every handoff and promotion, after the history was replaced.
    pub fn reset_handoffs(&self) {
        let dropped = std::mem::take(&mut *self.handoff.lock());
        drop(dropped);
        let mut settle = self.settle.lock();
        *settle = Settle {
            generation: settle.generation + 1,
            ..Settle::default()
        };
        self.promoting.store(0, Ordering::Release);
    }

    /// The reconciliation of the change from `old` to `new` ended.
    pub(crate) fn promotion_done(
        &self,
        old: discus_placement::EpochId,
        new: discus_placement::EpochId,
    ) {
        let mut settle = self.settle.lock();
        settle
            .promotions
            .retain(|p| !(p.old.id() == old && p.new == new));
        self.promoting
            .store(settle.promotions.len(), Ordering::Release);
    }

    /// Give up on promotions older than the handoff timeout, and forget the confirmed keys once
    /// nothing is pending.
    fn prune_promotions(&self) {
        let pending = self.handoff_pending();
        let mut settle = self.settle.lock();
        let timeout = self.settings.handoff_timeout;
        settle.promotions.retain(|p| p.started.elapsed() < timeout);
        self.promoting
            .store(settle.promotions.len(), Ordering::Release);
        if settle.promotions.is_empty() && !pending {
            settle.confirmed = HashSet::new();
        }
    }

    /// The nodes that can hold a newer copy of `key` than this node, which is its primary and
    /// took it over in an epoch change that has not settled. `None` when there is none, or when a
    /// write already confirmed the key with them. The second value goes back to
    /// [`Self::confirmed`].
    ///
    /// The sources of a key from an incomplete handoff are the old owners that have not finished
    /// their scan. The sources of a key whose primary left are the other owners, and the members
    /// that left `NORMAL` while they stay in the epoch: a draining primary holds the newest copy.
    pub fn takeover_sources(
        &self,
        node: &Node,
        db: u32,
        key: &Bytes,
        owners: &[NodeId],
    ) -> Option<(Vec<NodeId>, u64)> {
        if owners.first() != Some(&self.id) {
            return None;
        }
        let promoting = self.promoting.load(Ordering::Acquire) > 0;
        let mut sources = self.fallback_sources(node, key);
        if !promoting && sources.is_empty() {
            return None;
        }
        let current = promoting.then(|| node.current_epoch());
        let settle = self.settle.lock();
        if let Some(current) = current {
            for p in &settle.promotions {
                if !p.old.primary(key).is_some_and(|o| p.gone.contains(&o)) {
                    continue;
                }
                let left = p.gone.iter().filter(|g| current.member(**g).is_some());
                for o in owners[1..].iter().chain(left) {
                    if *o != self.id && !sources.contains(o) {
                        sources.push(*o);
                    }
                }
            }
        }
        if sources.is_empty() || settle.confirmed.contains(&(db, &key[..]) as &dyn AsDbKey) {
            return None;
        }
        Some((sources, settle.generation))
    }

    /// Every source of [`Self::takeover_sources`] answered for `key`. `generation` is the value
    /// that came with the sources. If a change added sources since, the key is not recorded.
    pub fn confirmed(&self, db: u32, key: &Bytes, generation: u64) {
        let mut settle = self.settle.lock();
        if settle.generation == generation && settle.confirmed.len() < CONFIRMED_KEYS {
            settle.confirmed.insert(DbKey::new(db, key.clone()));
        }
    }

    fn prune_handoffs(&self, current: &Epoch) {
        let finished = self
            .handoff
            .lock()
            .prune(current, self.settings.handoff_timeout);
        drop(finished);
    }

    /// An incoming handoff is incomplete, so previous-epoch fallback is on.
    pub fn handoff_pending(&self) -> bool {
        !self.handoff.lock().incoming.is_empty()
    }

    /// A handoff scan runs or waits.
    pub fn scanning(&self) -> bool {
        let st = self.handoff.lock();
        st.scanning || !st.pending.is_empty()
    }

    /// Every write that this node took reached its other owners: each queue is up and empty with
    /// no batch in flight, no hint or lost hint waits, and no handoff runs. `WAIT` asks this of
    /// every member after its record overflowed.
    pub fn drained(&self) -> bool {
        self.peers
            .read()
            .values()
            .all(|q| !q.is_down() && !q.busy())
            && self.hints.lock().is_empty()
            && !self.scanning()
            && !self.handoff_pending()
    }

    /// Handoff scans finished since start.
    pub fn scans(&self) -> u64 {
        self.scans.load(Ordering::Relaxed)
    }

    /// The node reached `NORMAL` once with no incoming handoff left (spec section 15.2). It
    /// latches, so a later join of another node never makes this one unready.
    pub fn store_ready(&self) -> bool {
        if self.ready.load(Ordering::Acquire) {
            return true;
        }
        let Some(node) = self.node.upgrade() else {
            return false;
        };
        if node.reached_normal() && !self.handoff_pending() {
            self.ready.store(true, Ordering::Release);
            return true;
        }
        false
    }

    /// The previous owners of `key` to ask on a miss while a handoff toward this node is
    /// incomplete: the old owners that the current epoch still lists and that have not finished
    /// their part, the old primary first. An old owner that is still a current owner counts too:
    /// after a join to a cluster smaller than the replication factor, every old owner stays, and
    /// it is the only holder of the value until its scan reaches this node.
    pub fn fallback_sources(&self, node: &Node, key: &[u8]) -> Vec<NodeId> {
        if self.handoff.lock().incoming.is_empty() {
            return Vec::new();
        }
        // The epoch lock comes before the handoff lock, as in `register`.
        let current = node.epochs().current().clone();
        let st = self.handoff.lock();
        let mut out = Vec::new();
        for inc in &st.incoming {
            for o in inc.old.owners(key, self.settings.rf) {
                if inc.sources.contains(&o) && current.member(o).is_some() && !out.contains(&o) {
                    out.push(o);
                }
            }
        }
        out
    }

    async fn scan_loop(self: Arc<Self>, stop: CancellationToken) {
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = self.scan_wake.notified() => {}
            }
            let changes = {
                let mut st = self.handoff.lock();
                if st.pending.is_empty() {
                    continue;
                }
                st.scanning = true;
                std::mem::take(&mut st.pending)
            };
            let Some(node) = self.node.upgrade() else {
                return;
            };
            let to = node.epochs().current().clone();
            let watermark = node.hlc.current();
            if handoff::scan(&node, &changes, to.clone(), &self.settings).await {
                let dropped = handoff::drop_lost(&node, &to, watermark, &self.settings).await;
                tracing::info!(dropped, "dropped the keys that moved to other owners");
            }
            self.scans.fetch_add(1, Ordering::Relaxed);
            drop(changes);
            let more = {
                let mut st = self.handoff.lock();
                st.scanning = false;
                !st.pending.is_empty()
            };
            if more {
                self.scan_wake.notify_one();
            }
        }
    }

    /// Wait until the node is out of placement, its scans are done, and its queues are empty
    /// with no batch in flight. A down queue does not count: its keys become hints. A draining
    /// node calls this within its shutdown deadline (spec section 15.3).
    pub async fn idle(&self) {
        loop {
            let Some(node) = self.node.upgrade() else {
                return;
            };
            let placed = node.membership().is_some() && node.epochs().current().is_normal(self.id);
            let queued = self.peers.read().values().any(|q| q.busy() && !q.is_down());
            if !placed && !self.scanning() && !queued {
                return;
            }
            drop(node);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Keep the store charge equal to the hint bytes.
    fn sync_charge(&self) {
        let now = self.hints.lock().bytes();
        let before = self.charged.swap(now, Ordering::Relaxed);
        if now > before {
            self.store.charge(now - before);
        } else {
            self.store.release(before - now);
        }
    }

    fn free_hints(&self, want: u64) -> u64 {
        let (freed, evicted) = match self.hints.try_lock() {
            Some(mut h) => h.free(want),
            None => return 0,
        };
        self.count_evicted(&evicted);
        self.sync_charge();
        freed
    }

    fn count_evicted(&self, evicted: &[(NodeId, u64)]) {
        for (peer, n) in evicted {
            if let Some(label) = self.label(*peer) {
                discus_telemetry::global().hint_evicted(&label, *n);
            }
        }
    }

    /// The metric label of `peer`, from its queue when it has one.
    fn label(&self, peer: NodeId) -> Option<discus_telemetry::attrs::NodeLabel> {
        match self.peers.read().get(&peer) {
            Some(q) => q.label.clone(),
            None => crate::telemetry::node_label(peer),
        }
    }

    /// Record a hint for the peer of `q` with the current entry of `key`.
    fn hint(&self, q: &PeerQueue, key: DbKey) {
        let Some(entry) = self.store.entry(key.db, &key.key) else {
            return;
        };
        let evicted = self.hints.lock().record(q.peer, key, entry, Instant::now());
        if let Some(label) = &q.label {
            discus_telemetry::global().hint_recorded(label);
        }
        self.count_evicted(&evicted);
        self.sync_charge();
    }

    /// Record a hint for the peer of `q` for each of `keys`, under one hold of the hint lock.
    fn hint_all(&self, q: &PeerQueue, keys: Vec<DbKey>) {
        let entries: Vec<(DbKey, Entry)> = keys
            .into_iter()
            .filter_map(|k| self.store.entry(k.db, &k.key).map(|e| (k, e)))
            .collect();
        if entries.is_empty() {
            return;
        }
        let now = Instant::now();
        let mut evicted = Vec::new();
        {
            let mut hints = self.hints.lock();
            for (k, e) in entries {
                evicted.extend(hints.record(q.peer, k, e, now));
                if let Some(label) = &q.label {
                    discus_telemetry::global().hint_recorded(label);
                }
            }
        }
        self.count_evicted(&evicted);
        self.sync_charge();
    }

    /// Hints held for `target`.
    pub fn hints(&self, target: NodeId) -> usize {
        self.hints.lock().count(target)
    }

    /// Queue `key` of database `db`, which a local write just changed, for every other current
    /// owner.
    pub fn written(&self, node: &Node, db: u32, key: &Bytes) {
        self.queue_for(node.owners(key), db, key);
    }

    /// Queue `key` for every owner in `owners` but this node. One read of the peer map serves
    /// every owner that has a queue. Hints wait until the read ends, because `hint` reads the
    /// map again and a second read can deadlock behind a waiting writer.
    fn queue_for(&self, owners: impl IntoIterator<Item = NodeId>, db: u32, key: &Bytes) {
        let mut missing = Vec::new();
        let mut hints = Vec::new();
        {
            let peers = self.peers.read();
            for owner in owners {
                if owner == self.id {
                    continue;
                }
                let Some(q) = peers.get(&owner) else {
                    missing.push(owner);
                    continue;
                };
                if let Some(k) = q.push(db, key) {
                    hints.push((q.clone(), k));
                }
            }
        }
        for owner in missing {
            let q = self.queue(owner);
            if let Some(k) = q.push(db, key) {
                hints.push((q, k));
            }
        }
        for (q, k) in hints {
            self.hint(&q, k);
        }
    }

    fn queue(&self, peer: NodeId) -> Arc<PeerQueue> {
        if let Some(q) = self.peers.read().get(&peer) {
            return q.clone();
        }
        let mut peers = self.peers.write();
        let q = peers.entry(peer).or_insert_with(|| {
            let q = Arc::new(PeerQueue::new(peer, self.settings.queue_keys));
            if let Some(me) = self.me.upgrade() {
                tokio::spawn(me.send_loop(q.clone()));
            }
            q
        });
        q.clone()
    }

    /// The queue to `peer` is down. False without a queue.
    pub fn peer_down(&self, peer: NodeId) -> bool {
        self.peers.read().get(&peer).is_some_and(|q| q.is_down())
    }

    /// Keys waiting for `peer`.
    pub fn depth(&self, peer: NodeId) -> usize {
        self.peers.read().get(&peer).map_or(0, |q| q.len())
    }

    /// No queue, batch in flight, or hint holds `key` of database `db`: every replica
    /// acknowledged its latest write.
    pub fn settled(&self, db: u32, key: &[u8]) -> bool {
        let key: &dyn AsDbKey = &(db, key);
        self.peers.read().values().all(|q| !q.holds(key)) && !self.hints.lock().holds(key)
    }

    /// Drop the queued keys (not those in flight) and the hints of database `db`, after a flush of
    /// that database.
    pub fn flush_db(&self, db: u32) {
        for q in self.peers.read().values() {
            q.retain(|k| k.db != db);
        }
        self.hints.lock().retain(|_, k| k.db != db);
        self.sync_charge();
    }

    /// Drop the queued keys (not those in flight) and the hints of every database from `count`
    /// up, in one pass. It also covers databases whose map is empty.
    pub fn flush_databases_from(&self, count: u32) {
        for q in self.peers.read().values() {
            q.retain(|k| k.db < count);
        }
        self.hints.lock().retain(|_, k| k.db < count);
        self.sync_charge();
    }

    /// Wait until each of `keys` reached one other owner, for at most the replication timeout.
    /// Returns the number of keys without an acknowledgment. The caller replies anyway, because
    /// the queues and the hints go on delivering those keys.
    pub async fn unacked_after_wait(&self, node: &Node, keys: &[DbKey]) -> u64 {
        let deadline = tokio::time::Instant::now() + node.live_settings.get().replication_timeout;
        loop {
            // Subscribed before the evaluation, so a batch that ends after it wakes the wait.
            let mut progress = self.progress.subscribe();
            let unacked = self.unacked(node, keys);
            if unacked == 0 {
                return 0;
            }
            if tokio::time::timeout_at(deadline, progress.changed())
                .await
                .is_err()
            {
                return self.unacked(node, keys);
            }
        }
    }

    fn unacked(&self, node: &Node, keys: &[DbKey]) -> u64 {
        keys.iter().filter(|k| !self.acked(node, k)).count() as u64
    }

    fn acked(&self, node: &Node, key: &DbKey) -> bool {
        // Read before the locks below: `adopt_epoch` takes them under the epoch lock.
        let owners = node.owners(&key.key);
        let mut others = owners.iter().filter(|o| **o != self.id).peekable();
        if others.peek().is_none() {
            return true;
        }
        let peers = self.peers.read();
        let hints = self.hints.lock();
        others.any(|o| delivered(&peers, &hints, *o, key))
    }

    /// Enter `keys` in the table of watched keys. A write calls this before it runs, so no
    /// acknowledged batch carries its version before the table watches its keys.
    pub fn watch(self: &Arc<Self>, keys: Vec<DbKey>) -> AckWatch {
        {
            let mut watched = self.watched.lock();
            for k in &keys {
                let w = watched.entry(k.clone()).or_insert_with(|| {
                    self.watching.fetch_add(1, Ordering::Relaxed);
                    Watched::default()
                });
                w.waiters += 1;
            }
        }
        AckWatch {
            replicator: self.clone(),
            keys,
        }
    }

    /// Wait until each of `keys` reached `need` other owners at its version or newer, for at
    /// most the replication timeout. Returns the number of keys with fewer acknowledgments. The
    /// keys must be watched through [`Self::watch`] since before their write. The wait ends at
    /// once when a key cannot reach `need` before an owner reconnects (spec "Owners that cannot
    /// acknowledge").
    pub async fn wait_acks(&self, node: &Node, keys: &[(DbKey, Version)], need: usize) -> u64 {
        let deadline = tokio::time::Instant::now() + node.live_settings.get().replication_timeout;
        loop {
            // Subscribed before the evaluation, so a batch that ends after it wakes the wait.
            let mut progress = self.progress.subscribe();
            let (short, stuck) = self.short_of(node, keys, need);
            if short == 0 || stuck {
                return short;
            }
            if tokio::time::timeout_at(deadline, progress.changed())
                .await
                .is_err()
            {
                return self.short_of(node, keys, need).0;
            }
        }
    }

    /// The number of `keys` with fewer than `need` acknowledging owners, and whether one of them
    /// has fewer than `need` owners that acknowledged it or have a queue that is up.
    fn short_of(&self, node: &Node, keys: &[(DbKey, Version)], need: usize) -> (u64, bool) {
        // Read before the locks below: `adopt_epoch` takes them under the epoch lock.
        let owners: Vec<_> = keys.iter().map(|(k, _)| node.owners(&k.key)).collect();
        let peers = self.peers.read();
        let hints = self.hints.lock();
        let watched = self.watched.lock();
        let (mut short, mut stuck) = (0, false);
        for ((key, version), owners) in keys.iter().zip(&owners) {
            let stored = watched.get(key).map_or(&[][..], |w| &w.stored[..]);
            let (mut acked, mut reachable) = (0, 0);
            for o in owners.iter().filter(|o| **o != self.id) {
                if delivered(&peers, &hints, *o, key)
                    || stored.iter().any(|(p, v)| p == o && v >= version)
                {
                    acked += 1;
                    reachable += 1;
                } else if peers.get(o).is_some_and(|q| !q.is_down()) {
                    reachable += 1;
                }
            }
            if acked < need {
                short += 1;
                stuck |= reachable < need;
            }
        }
        (short, stuck)
    }

    /// Note that `peer` stored the entries of `stored` at their versions, after it acknowledged
    /// a batch. Only watched keys keep the version, the highest for each peer.
    pub(crate) fn record_stored<'a>(
        &self,
        peer: NodeId,
        stored: impl Iterator<Item = (&'a DbKey, Version)>,
    ) {
        if self.watching.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut watched = self.watched.lock();
        for (k, v) in stored {
            let Some(w) = watched.get_mut(k) else {
                continue;
            };
            match w.stored.iter_mut().find(|(p, _)| *p == peer) {
                Some((_, held)) => *held = (*held).max(v),
                None => w.stored.push((peer, v)),
            }
        }
    }

    #[cfg(test)]
    fn watching(&self) -> usize {
        self.watching.load(Ordering::Relaxed)
    }

    /// Wake the commands in `unacked_after_wait` and `wait_acks`.
    fn bump_progress(&self) {
        self.progress.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// The node adopted `new` after `old`, and `current` is its epoch now. Queues and hints stop
    /// carrying keys that the target no longer owns in `current`, and those keys go to the queues
    /// of their current owners instead (spec sections 5.1 and 9). A write that this node
    /// acknowledged while the epoch changed can be in no handoff scan, so it must not stay
    /// behind on this node, also when this node no longer owns the key. A peer that left
    /// `current` is `DEAD` or departed, so it loses its queue and hints. Only the promotion
    /// reconciliation uses the `old` to `new` step.
    pub fn on_epoch(&self, old: &Arc<Epoch>, new: &Arc<Epoch>, current: &Epoch) {
        let rf = self.settings.rf;
        let mut moved: Vec<DbKey> = Vec::new();
        self.peers.write().retain(|peer, q| {
            let member = current.member(*peer).is_some();
            q.retain(|k| {
                let keep = member && current.owners(&k.key, rf).contains(peer);
                if !keep {
                    moved.push(k.clone());
                }
                keep
            });
            if !member {
                q.close();
            }
            member
        });
        {
            let mut hints = self.hints.lock();
            for target in hints.targets() {
                if current.member(target).is_none() {
                    moved.extend(hints.drop_target(target));
                }
            }
            hints.retain(|target, k| {
                let keep = current.owners(&k.key, rf).contains(&target);
                if !keep {
                    moved.push(k.clone());
                }
                keep
            });
        }
        moved.sort_unstable();
        moved.dedup();
        for k in &moved {
            self.queue_for(current.owners(&k.key, rf), k.db, &k.key);
        }
        self.sync_charge();
        self.prune_handoffs(current);
        self.contacts
            .lock()
            .retain(|p, _| current.member(*p).is_some());
        if !digest::removed(old, new).is_empty() && new.member(self.id).is_some() {
            if let Some(node) = self.node.upgrade() {
                let (old, new) = (old.clone(), new.clone());
                tokio::spawn(async move {
                    let ids = (old.id(), new.id());
                    digest::reconcile(node.clone(), old, new).await;
                    if let Some(r) = node.replicator() {
                        r.promotion_done(ids.0, ids.1);
                    }
                });
            }
        }
    }

    /// Drop every queue and hint: after a flush or a lost merge.
    pub fn flush(&self) {
        for q in self.peers.read().values() {
            q.clear();
        }
        self.hints.lock().clear();
        self.sync_charge();
    }

    /// The time since the last message from a member of the current epoch.
    fn absence(&self) -> Duration {
        let Some(node) = self.node.upgrade() else {
            return Duration::ZERO;
        };
        let epoch = node.epochs().current().clone();
        let contacts = self.contacts.lock();
        let last = epoch
            .members()
            .iter()
            .filter(|m| m.id != self.id)
            .filter_map(|m| contacts.get(&m.id))
            .max()
            .copied()
            .unwrap_or(self.started);
        last.elapsed()
    }

    /// Note a message from `peer`.
    pub fn touch(&self, peer: NodeId) {
        self.contacts.lock().insert(peer, Instant::now());
    }

    /// The node rejoins after `away` without its cluster (spec sections 6.3 and 8.2). After at
    /// least the tombstone TTL, deletes it missed can be gone everywhere, so the store is
    /// cleared. After a shorter absence, only the shards marked `needs_refill` are cleared.
    pub fn rejoining(&self, away: Duration) {
        self.flush();
        if away >= self.settings.tombstone_ttl {
            tracing::warn!(
                ?away,
                "rejoining after the tombstone TTL, discarding the store"
            );
            self.store.clear();
            return;
        }
        let shards = self.store.needs_refill();
        tracing::info!(?away, shards = shards.len(), "rejoining, keeping the store");
        for shard in shards {
            self.store.clear_shard(shard);
        }
    }

    async fn send_loop(self: Arc<Self>, q: Arc<PeerQueue>) {
        loop {
            if q.is_closed() || self.stop.is_cancelled() {
                return;
            }
            let Some(node) = self.node.upgrade() else {
                return;
            };
            if q.is_down() {
                drop(node);
                tokio::select! {
                    _ = self.stop.cancelled() => return,
                    _ = tokio::time::sleep(self.settings.retry) => {}
                }
                let Some(node) = self.node.upgrade() else {
                    return;
                };
                // An empty batch tells whether the peer takes replication again.
                let probe = Message::Replicate(Batch::new(node.epoch_id()));
                if self.send(&node, q.peer, probe).await.is_ok() && self.replay(&node, q.peer).await
                {
                    q.set_up();
                    // Writes became hints until the queue came up, also while the replay ran,
                    // and nothing else replays them.
                    if !self.replay(&node, q.peer).await {
                        self.hint_all(&q, q.failed());
                    }
                    self.bump_progress();
                }
                continue;
            }
            #[cfg(feature = "testing")]
            if node.faults.hold_replication.load(Ordering::Relaxed) {
                drop(node);
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            if q.take_replay() && !self.replay(&node, q.peer).await {
                tracing::debug!(peer = %q.peer, "a hint replay to an up peer stopped");
            }
            let keys = q.take(self.settings.batch_keys);
            if keys.is_empty() {
                drop(node);
                tokio::select! {
                    _ = self.stop.cancelled() => return,
                    _ = q.notify.notified() => {}
                }
                for _ in 0..SEND_YIELDS {
                    tokio::task::yield_now().await;
                }
                continue;
            }
            let mut batch = Batch::new(node.epoch_id());
            batch.entries = fill(&self.store, &q, keys);
            // A write watches its keys before it runs. A fill that read the write therefore sees
            // `watching` above 0, and a batch filled before the watch carries an older version.
            let carried: Vec<(DbKey, Version)> = if self.watching.load(Ordering::Relaxed) > 0 {
                batch
                    .entries
                    .iter()
                    .map(|(k, e)| (k.clone(), e.version))
                    .collect()
            } else {
                Vec::new()
            };
            let sent = batch.entries.len();
            if let Some(label) = &q.label {
                discus_telemetry::global().replication_batch(label, sent as u64);
            }
            let started = Instant::now();
            let reply = match self.send(&node, q.peer, Message::Replicate(batch)).await {
                Ok(Message::BatchAck(a)) if a.applied as usize >= sent => Ok(Vec::new()),
                Ok(Message::BatchAck(_)) => self.unstored_inflight(&node, &q).await,
                Ok(other) => Err(TransportError::Frame(format!(
                    "a replication batch got message type {}",
                    other.type_code()
                ))),
                Err(e) => Err(e),
            };
            match reply {
                Ok(unstored) => {
                    q.acked();
                    self.record_stored(
                        q.peer,
                        carried
                            .iter()
                            .filter(|(k, _)| !unstored.contains(k))
                            .map(|(k, v)| (k, *v)),
                    );
                    if !unstored.is_empty() {
                        self.hint_all(&q, unstored);
                    }
                    self.bump_progress();
                    self.touch(q.peer);
                    q.set_lag(started.elapsed());
                    if q.take_drained() && !self.replay(&node, q.peer).await {
                        self.hint_all(&q, q.failed());
                        self.bump_progress();
                    }
                }
                Err(e) => {
                    tracing::debug!(peer = %q.peer, error = %e, "a replication batch failed");
                    self.hint_all(&q, q.failed());
                    self.bump_progress();
                }
            }
        }
    }

    /// The keys of the batch in flight to `q` that the peer does not hold at their current
    /// version, after it stored fewer entries than the batch carried. The acknowledgment counts
    /// only the entries it stored, and an entry that it already held is not stored again, so an
    /// offer of each key at its version tells the two apart. An entry refused for clock drift or
    /// for a database that the peer does not hold stays unacknowledged.
    async fn unstored_inflight(
        &self,
        node: &Arc<Node>,
        q: &PeerQueue,
    ) -> Result<Vec<DbKey>, TransportError> {
        let offers = q
            .inflight()
            .into_iter()
            .filter_map(|k| self.store.stored_version(k.db, &k.key).map(|v| (k, v)))
            .collect();
        self.unstored(node, q.peer, offers).await
    }

    /// The answer of `peer` to `offers`, for `WAIT`: the keys that it does not hold at the offered
    /// version or newer, with its epoch and boot id.
    pub(crate) async fn missing(
        &self,
        node: &Arc<Node>,
        peer: NodeId,
        offers: Vec<(DbKey, Version)>,
    ) -> Result<BatchAck, TransportError> {
        let mut batch = Batch::new(node.epoch_id());
        batch.offers = offers;
        match self.send(node, peer, Message::Handoff(batch)).await? {
            Message::BatchAck(a) => Ok(a),
            other => Err(TransportError::Frame(format!(
                "an offer got message type {}",
                other.type_code()
            ))),
        }
    }

    /// The keys of `offers` that `peer` does not hold at the offered version or newer.
    async fn unstored(
        &self,
        node: &Arc<Node>,
        peer: NodeId,
        offers: Vec<(DbKey, Version)>,
    ) -> Result<Vec<DbKey>, TransportError> {
        if offers.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self.missing(node, peer, offers).await?.want)
    }

    /// Replay the hints of `peer` (spec section 9). The refill buckets of lost hints come
    /// first: one batch tells the peer to discard its copies there, and [`Self::refill`] sends
    /// this node's entries of those buckets again. Then the hints go in HLC order, one
    /// acknowledged batch at a time. A hint is never newer than the entry that the refill sent,
    /// so this order is safe. Only a peer that the epoch lists as `NORMAL` gets a replay. A hint
    /// that the peer answered but did not store stays, and the replay ends there.
    /// Returns false when a batch failed or the epoch changed. The buckets stay lost until their
    /// refill ends, so the next replay discards and refills them again.
    async fn replay(&self, node: &Arc<Node>, peer: NodeId) -> bool {
        let epoch = node.epochs().current().clone();
        if !epoch.is_normal(peer) {
            return false;
        }
        let lost = self.hints.lock().lost(peer);
        if !lost.buckets.is_empty() {
            let mut batch = Batch::new(epoch.id());
            batch.discard = lost.buckets.clone();
            match self.send(node, peer, Message::HintReplay(batch)).await {
                // The peer picks the keys to discard by its own epoch, so the refill below
                // sends the same keys only when both epochs are one.
                Ok(Message::BatchAck(a)) if a.epoch == epoch.id() => {}
                Ok(_) => return false,
                Err(e) => {
                    tracing::debug!(%peer, error = %e, "a hint replay batch failed");
                    return false;
                }
            }
            if !self.refill(node, peer, &lost.buckets, &epoch).await {
                return false;
            }
            self.hints.lock().clear_lost(peer, &lost);
        }
        loop {
            let entries = self.hints.lock().batch(peer, REPLAY_BATCH);
            if entries.is_empty() {
                return true;
            }
            let sent: Vec<(DbKey, Version)> = entries
                .iter()
                .map(|(k, e)| (k.clone(), e.version))
                .collect();
            let mut batch = Batch::new(node.epoch_id());
            batch.entries = entries;
            let unstored = match self.send(node, peer, Message::HintReplay(batch)).await {
                Ok(Message::BatchAck(a)) if a.applied as usize >= sent.len() => Ok(Vec::new()),
                Ok(Message::BatchAck(_)) => self.unstored(node, peer, sent.clone()).await,
                Ok(other) => Err(TransportError::Frame(format!(
                    "a hint replay got message type {}",
                    other.type_code()
                ))),
                Err(e) => Err(e),
            };
            let unstored = match unstored {
                Ok(keys) => keys,
                Err(e) => {
                    tracing::debug!(%peer, error = %e, "a hint replay batch failed");
                    return false;
                }
            };
            // A hint that the peer did not store stays for the replay of a later tick. The peer
            // answered, so the replay still succeeds.
            let stored: Vec<(DbKey, Version)> = sent
                .into_iter()
                .filter(|(k, _)| !unstored.contains(k))
                .collect();
            self.hints.lock().confirm(peer, &stored);
            self.record_stored(peer, stored.iter().map(|(k, v)| (k, *v)));
            self.bump_progress();
            self.sync_charge();
            if let Some(label) = crate::telemetry::node_label(peer) {
                discus_telemetry::global().hint_replayed(&label, stored.len() as u64);
            }
            if !unstored.is_empty() {
                return true;
            }
        }
    }

    /// Send `peer` the entries of `buckets` that this node is the primary of and `peer` owns in
    /// `epoch`, after `peer` discarded its copies there. A read refills a discarded key only when
    /// it misses on `peer`, and with primary reads none does. Tombstones go too, so a delete that
    /// the lost hints carried stays a delete. Returns false when a batch failed or the epoch is
    /// no longer `epoch`, because then the keys that `peer` discarded can differ from the keys
    /// sent.
    async fn refill(
        &self,
        node: &Arc<Node>,
        peer: NodeId,
        buckets: &[u8],
        epoch: &Arc<Epoch>,
    ) -> bool {
        let mut wanted = [false; 256];
        for b in buckets {
            wanted[usize::from(*b)] = true;
        }
        let page = RefillPage {
            wanted,
            epoch: epoch.clone(),
            me: self.id,
            peer,
            rf: self.settings.rf,
            keys: self.settings.batch_keys,
        };
        let mut cursor = EntryCursor::default();
        loop {
            #[cfg(feature = "testing")]
            crate::node::Faults::wait(&node.faults.hold_refill, &node.faults.refill_held).await;
            if node.epochs().current().id() != epoch.id() {
                return false;
            }
            // The walk reads whole shards, so it runs off the async workers.
            let (store, p) = (self.store.clone(), page.clone());
            let Ok((next, entries)) =
                tokio::task::spawn_blocking(move || p.read(&store, cursor)).await
            else {
                return false;
            };
            // A page of large values can pass the frame limit, so it goes in batches by bytes.
            for entries in by_bytes(entries, BATCH_BYTES) {
                let mut batch = Batch::new(epoch.id());
                batch.entries = entries;
                if let Err(e) = self.send(node, peer, Message::HintReplay(batch)).await {
                    tracing::debug!(%peer, error = %e, "a refill batch failed");
                    return false;
                }
            }
            let Some(next) = next else {
                return node.epochs().current().id() == epoch.id();
            };
            cursor = next;
        }
    }

    /// Send one bulk message to `peer` and return its reply.
    pub(crate) async fn send(
        &self,
        node: &Arc<Node>,
        peer: NodeId,
        message: Message,
    ) -> Result<Message, TransportError> {
        let timeout = node.live_settings.get().replication_timeout;
        self.send_with(node, peer, message, timeout).await
    }

    /// [`Self::send`] with its own `timeout`.
    pub(crate) async fn send_with(
        &self,
        node: &Arc<Node>,
        peer: NodeId,
        message: Message,
        timeout: Duration,
    ) -> Result<Message, TransportError> {
        let link = node
            .link()
            .ok_or_else(|| TransportError::Connect("no transport".into()))?;
        let mut cluster = ClusterId::NIL;
        let build = |info: &PeerInfo| {
            cluster = info.cluster_id;
            link.saw_peer_epoch(peer, info.cluster_id, info.epoch);
            Ok(message)
        };
        let reply = node.request(peer, Lane::Bulk, build, timeout, true).await?;
        // An answered bulk message shows the peer is up (spec "Target health").
        link.note_forward(peer, true);
        // The ack carries the epoch that the peer adopted, so redirects need no forward first.
        if let Message::BatchAck(a) = &reply {
            link.saw_peer_epoch(peer, cluster, a.epoch);
        }
        Ok(reply)
    }

    /// Answer an inbound bulk message from `from`.
    pub async fn handle(&self, from: NodeId, message: Message) -> Message {
        let Some(node) = self.node.upgrade() else {
            return Message::Unsupported {
                message_type: message.type_code(),
            };
        };
        match message {
            Message::Replicate(b) => {
                self.saw_generation(&b);
                let applied = self.apply_entries(&node, b.entries);
                ack(&node, applied, Vec::new())
            }
            Message::HintReplay(b) => {
                self.saw_generation(&b);
                if !b.discard.is_empty() {
                    self.discard(&node, from, b.discard).await;
                }
                let applied = self.apply_entries(&node, b.entries);
                ack(&node, applied, Vec::new())
            }
            Message::Handoff(b)
                if b.entries.is_empty() && b.offers.is_empty() && b.done.is_none() =>
            {
                Message::BatchAck(BatchAck {
                    applied: 0,
                    want: Vec::new(),
                    epoch: node.epoch_id(),
                    idle: !self.scanning(),
                    boot: node.boot,
                })
            }
            Message::Handoff(b) => {
                self.saw_generation(&b);
                // The entries apply first, so an offer of a key that the same batch carries
                // confirms that this node stored it. An expired entry still counts: it was newer
                // than the offer, so the offered copy must not come back. An offer of a database
                // that this node does not hold stays wanted: the entry is refused, the second
                // round asks again, and the source keeps what may be its only copy.
                let applied = self.apply_entries(&node, b.entries);
                let want: Vec<DbKey> = b
                    .offers
                    .into_iter()
                    .filter(|(k, v)| {
                        !holds_db(&node, k.db)
                            || self
                                .store
                                .stored_version(k.db, &k.key)
                                .is_none_or(|local| local < *v)
                    })
                    .map(|(k, _)| k)
                    .collect();
                if let Some((_, to)) = b.done {
                    let finished = self.handoff.lock().done(from, to);
                    if !finished.is_empty() {
                        tracing::info!(source = %from, "an incoming handoff completed");
                    }
                    drop(finished);
                }
                ack(&node, applied, want)
            }
            Message::Fetch { keys } => {
                let mut out = Batch::new(node.epoch_id());
                for k in keys.into_iter().filter(|k| holds_db(&node, k.db)) {
                    if let Some(e) = self.store.entry(k.db, &k.key) {
                        out.entries.push((k, e));
                    }
                }
                Message::Entries(out)
            }
            Message::Digest {
                from: old,
                to,
                db,
                sums,
            } => {
                if !holds_db(&node, db) {
                    return Message::Entries(Batch::new(node.epoch_id()));
                }
                // A node that skipped the sender's new epoch uses its own current one, which
                // has the same members once both nodes saw the same change.
                let (old, new) = {
                    let epochs = node.epochs();
                    let current = epochs.current();
                    let new = epochs
                        .get(to)
                        .or_else(|| (current.id() > to).then_some(current))
                        .cloned();
                    (epochs.get(old).cloned(), new)
                };
                let (Some(old), Some(new)) = (old, new) else {
                    // The epochs are not here yet. The sender tries again.
                    return ack(&node, 0, Vec::new());
                };
                let (store, rf, me) = (self.store.clone(), self.settings.rf, self.id);
                let entries = tokio::task::spawn_blocking(move || {
                    digest::answer(
                        &store,
                        &old,
                        &new,
                        rf,
                        from,
                        me,
                        db,
                        &sums,
                        digest::REPLY_BYTES,
                    )
                })
                .await
                .unwrap_or_default();
                let mut out = Batch::new(node.epoch_id());
                out.entries = entries;
                Message::Entries(out)
            }
            other => Message::Unsupported {
                message_type: other.type_code(),
            },
        }
    }

    fn saw_generation(&self, b: &Batch) {
        self.peer_generation
            .fetch_max(b.epoch.generation, Ordering::SeqCst);
    }

    /// Drop the keys of the lost refill buckets whose primary is `from`, before a replay
    /// refills what it can (spec section 9). The walk of the store runs off the async workers.
    async fn discard(&self, node: &Node, from: NodeId, buckets: Vec<u8>) {
        let (epoch, store) = (node.epochs().current().clone(), self.store.clone());
        let walk = move || {
            store.retain(|k| {
                !(buckets.contains(&refill_bucket(k)) && epoch.primary(k) == Some(from))
            })
        };
        if let Err(e) = tokio::task::spawn_blocking(walk).await {
            tracing::warn!(error = %e, "the discard of lost hint buckets failed");
        }
    }

    /// Apply entries that are newer than the local ones. An entry with a version too far ahead
    /// of the local clock is dropped (spec section 8.1), and so is an entry of a database that
    /// this node does not hold.
    pub fn apply_entries(&self, node: &Node, entries: Vec<(DbKey, Entry)>) -> u32 {
        #[cfg(feature = "testing")]
        if node.faults.refuse_apply.load(Ordering::Relaxed) {
            return 0;
        }
        // A batch whose newest version is within the drift bound observes the clock once: every
        // older version is within the bound too, and the clock ends at the same maximum. Only a
        // batch with a version too far ahead checks each entry, to drop just those.
        let newest = entries.iter().map(|(_, e)| e.version).max();
        let checked = newest.is_some_and(|v| node.hlc.observe(v).is_ok());
        let mut applied = 0;
        for (k, e) in entries {
            if !holds_db(node, k.db) {
                discus_telemetry::global().database_dropped(1);
                if node.databases.first_drop(k.db) {
                    tracing::warn!(
                        db = k.db,
                        local = node.databases.local(),
                        "dropped replicated entries of a database that this node does not hold or dropped"
                    );
                }
                continue;
            }
            if !checked && node.hlc.observe(e.version).is_err() {
                tracing::warn!("dropped a replicated entry too far ahead of the local clock");
                continue;
            }
            if self.store.apply(k.db, &k.key, e) {
                applied += 1;
            }
        }
        applied
    }
}

/// What one refill sends: the entries of the wanted buckets whose primary is `me` and that
/// `peer` owns in `epoch`.
#[derive(Clone)]
struct RefillPage {
    wanted: [bool; 256],
    epoch: Arc<Epoch>,
    me: NodeId,
    peer: NodeId,
    rf: usize,
    keys: usize,
}

impl RefillPage {
    /// The next batch from `cursor`, in every database: about `keys` matching entries, or about
    /// [`BATCH_BYTES`]. Returns the cursor to go on from, `None` at the end.
    fn read(
        &self,
        store: &Store,
        mut cursor: EntryCursor,
    ) -> (Option<EntryCursor>, Vec<(DbKey, Entry)>) {
        let mut out = Vec::new();
        let mut bytes = 0;
        loop {
            let (next, entries) = store.scan_all_entries(cursor, self.keys, |_, k, _| {
                if !self.wanted[usize::from(refill_bucket(k))] {
                    return false;
                }
                let owners = self.epoch.owners(k, self.rf);
                owners.first() == Some(&self.me) && owners.contains(&self.peer)
            });
            for (k, e) in entries {
                bytes += discus_store::estimate_size(&k.key, &e);
                out.push((k, e));
            }
            match next {
                Some(next) if out.len() < self.keys && bytes < BATCH_BYTES => cursor = next,
                _ => return (next, out),
            }
        }
    }
}

/// Split `entries` in order into batches of at most `limit` bytes. An entry larger than `limit`
/// goes alone.
fn by_bytes(entries: Vec<(DbKey, Entry)>, limit: u64) -> Vec<Vec<(DbKey, Entry)>> {
    let mut out: Vec<Vec<(DbKey, Entry)>> = Vec::new();
    let mut bytes = 0;
    for (k, e) in entries {
        let size = discus_store::estimate_size(&k.key, &e);
        match out.last_mut() {
            Some(last) if bytes + size <= limit => {
                bytes += size;
                last.push((k, e));
            }
            _ => {
                bytes = size;
                out.push(vec![(k, e)]);
            }
        }
    }
    out
}

/// The current entries of `keys` for one replication batch, up to about [`BATCH_BYTES`]. The
/// keys past the limit go back to `q`, so acknowledging the batch does not drop them.
fn fill(store: &Store, q: &PeerQueue, keys: Vec<DbKey>) -> Vec<(DbKey, Entry)> {
    let mut entries = Vec::new();
    let mut bytes = 0;
    let mut keys = keys.into_iter();
    for k in keys.by_ref() {
        if let Some(e) = store.entry(k.db, &k.key) {
            bytes += discus_store::estimate_size(&k.key, &e);
            entries.push((k, e));
        }
        if bytes > BATCH_BYTES {
            break;
        }
    }
    q.untake(keys);
    entries
}

/// The queue of `peer` is up and holds no copy of `key`, and no hint for `peer` holds it, so a
/// batch delivered the latest write of `key` to `peer`. No queue means that no write reached this
/// owner, for example a new owner of the key, so it has acknowledged nothing.
fn delivered(
    peers: &HashMap<NodeId, Arc<PeerQueue>>,
    hints: &HintStore,
    peer: NodeId,
    key: &DbKey,
) -> bool {
    peers
        .get(&peer)
        .is_some_and(|q| !q.is_down() && !q.holds(key) && !hints.holds_for(peer, key))
}

/// This node holds database `db`. Inbound entries, offers, fetches, and digests of any other
/// database are dropped, so a peer with more databases cannot create maps here.
fn holds_db(node: &Node, db: u32) -> bool {
    node.databases.holds(db)
}

fn ack(node: &Node, applied: u32, want: Vec<DbKey>) -> Message {
    #[cfg(feature = "testing")]
    let epoch = node
        .faults
        .ack_epoch
        .lock()
        .unwrap_or_else(|| node.epoch_id());
    #[cfg(not(feature = "testing"))]
    let epoch = node.epoch_id();
    Message::BatchAck(BatchAck {
        applied,
        want,
        epoch,
        idle: false,
        boot: node.boot,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    use discus_placement::{EpochId, ManualClock, Member, MemberState, Weight};
    use discus_store::{EntryCursor, StoreConfig, Value};

    fn member(id: NodeId) -> Member {
        let addr = SocketAddr::from(([10, 0, 0, id.as_u128() as u8], 7000));
        Member {
            id,
            addr,
            rpc_addr: addr,
            client_addr: None,
            client_host: None,
            state: MemberState::Normal,
            weight: Weight::default(),
        }
    }

    #[test]
    fn entries_above_the_local_count_are_dropped() {
        let config = crate::Config::parse_from(["discus", "--databases", "2"]).unwrap();
        let live = crate::settings::Live::new(crate::settings::Reloadable::from_config(&config));
        let security = Arc::new(crate::security::tests::security(&[]));
        let node = Arc::new(Node::new(config, security, live));
        let r = Replicator::new(&node);
        let entry = Entry {
            version: node.stamp().unwrap(),
            ..Entry::new(Value::Str("v".into()), None)
        };
        let entries = vec![
            (DbKey::new(1, &b"k"[..]), entry.clone()),
            (DbKey::new(4, &b"k"[..]), entry),
        ];
        assert_eq!(r.apply_entries(&node, entries), 1);
        assert_eq!(node.store.db_len(1), 1);
        assert_eq!(node.store.db_len(4), 0);
        assert!(
            !node.databases.first_drop(4),
            "the drop of database 4 was not recorded"
        );
    }

    #[test]
    fn a_dropped_database_refuses_entries_until_a_raise() {
        let config = crate::Config::parse_from(["discus", "--databases", "3"]).unwrap();
        let live = crate::settings::Live::new(crate::settings::Reloadable::from_config(&config));
        let security = Arc::new(crate::security::tests::security(&[]));
        let node = Arc::new(Node::new(config, security, live));
        let r = Replicator::new(&node);
        let entry = |key: &'static [u8]| {
            let e = Entry {
                version: node.stamp().unwrap(),
                ..Entry::new(Value::Str("v".into()), None)
            };
            (DbKey::new(2, key), e)
        };
        assert_eq!(node.databases.set_view(1, true), Some(1));
        assert_eq!(node.databases.local(), 3);
        assert_eq!(r.apply_entries(&node, vec![entry(b"a")]), 0);
        assert_eq!(node.store.db_len(2), 0);
        assert_eq!(node.databases.set_view(3, true), None);
        assert_eq!(r.apply_entries(&node, vec![entry(b"b")]), 1);
        assert_eq!(node.store.db_len(2), 1);
    }

    #[test]
    fn a_partial_raise_keeps_refusing_the_databases_above_it() {
        let config = crate::Config::parse_from(["discus", "--databases", "3"]).unwrap();
        let live = crate::settings::Live::new(crate::settings::Reloadable::from_config(&config));
        let security = Arc::new(crate::security::tests::security(&[]));
        let node = Arc::new(Node::new(config, security, live));
        let r = Replicator::new(&node);
        let entry = |db: u32| {
            let e = Entry {
                version: node.stamp().unwrap(),
                ..Entry::new(Value::Str("v".into()), None)
            };
            vec![(DbKey::new(db, &b"k"[..]), e)]
        };
        assert_eq!(node.databases.set_view(1, true), Some(1));
        assert_eq!(node.databases.set_view(2, true), None);
        assert_eq!(r.apply_entries(&node, entry(1)), 1);
        assert_eq!(r.apply_entries(&node, entry(2)), 0);
        assert_eq!(node.store.db_len(2), 0);
        assert_eq!(node.databases.set_view(3, true), None);
        assert_eq!(r.apply_entries(&node, entry(2)), 1);
        assert_eq!(node.store.db_len(2), 1);
    }

    #[test]
    fn a_refill_page_crosses_databases() {
        let (me, peer) = (NodeId::from_u128(1), NodeId::from_u128(2));
        let id = EpochId {
            generation: 1,
            origin: me,
        };
        let epoch = Arc::new(
            Epoch::new(id, ClusterId::from_u128(1), vec![member(me), member(peer)]).unwrap(),
        );
        let store = Store::new(StoreConfig::default(), Arc::new(ManualClock::new(1)));
        let mut want = Vec::new();
        for db in [0, 3] {
            for i in 0..40 {
                let key = Bytes::from(format!("k{i}"));
                store.write(db, &key, Version::zero(), |slot| {
                    slot.set(Some(Entry::new(Value::Str("v".into()), None)));
                });
                if epoch.primary(&key) == Some(me) {
                    want.push(DbKey::new(db, key));
                }
            }
        }
        assert!(want.iter().any(|k| k.db == 0) && want.iter().any(|k| k.db == 3));
        let page = RefillPage {
            wanted: [true; 256],
            epoch,
            me,
            peer,
            rf: 2,
            keys: 3,
        };
        let mut got = Vec::new();
        let mut cursor = Some(EntryCursor::default());
        while let Some(c) = cursor {
            let (next, entries) = page.read(&store, c);
            got.extend(entries.into_iter().map(|(k, _)| k));
            cursor = next;
        }
        got.sort();
        want.sort();
        assert_eq!(got, want);
    }

    #[tokio::test]
    async fn a_batch_in_flight_keeps_the_replicator_busy() {
        let config = crate::Config::parse_from(["discus"]).unwrap();
        let live = crate::settings::Live::new(crate::settings::Reloadable::from_config(&config));
        let security = Arc::new(crate::security::tests::security(&[]));
        let node = Arc::new(Node::new(config, security, live));
        let r = Replicator::new(&node);
        let peer = NodeId::from_u128(9);
        let q = Arc::new(PeerQueue::new(peer, 8));
        r.peers.write().insert(peer, q.clone());
        q.push(0, &Bytes::from_static(b"k"));
        assert_eq!(q.take(8).len(), 1);
        let wait = tokio::time::timeout(Duration::from_millis(300), r.idle()).await;
        assert!(wait.is_err(), "idle with a batch in flight");
        q.acked();
        let wait = tokio::time::timeout(Duration::from_secs(10), r.idle()).await;
        assert!(wait.is_ok());
    }

    /// A node in a two-node epoch at replication factor 2, and the queue to its peer. No sender
    /// task drains the queue, so it holds every written key.
    fn two_owners(timeout_ms: &str) -> (Arc<Node>, Arc<Replicator>, NodeId, Arc<PeerQueue>) {
        let config = crate::Config::parse_from([
            "discus",
            "--replication-factor",
            "2",
            "--replication-timeout-ms",
            timeout_ms,
        ])
        .unwrap();
        let live = crate::settings::Live::new(crate::settings::Reloadable::from_config(&config));
        let security = Arc::new(crate::security::tests::security(&[]));
        let node = Arc::new(Node::new(config, security, live));
        let r = Replicator::new(&node);
        let peer = NodeId::from_u128(9);
        assert_ne!(peer, node.id);
        let at = |id: NodeId, last: u8| Member {
            addr: SocketAddr::from(([10, 0, 0, last], 7000)),
            rpc_addr: SocketAddr::from(([10, 0, 0, last], 7000)),
            ..member(id)
        };
        let id = EpochId {
            generation: node.epoch_id().generation + 1,
            origin: node.id,
        };
        let epoch = Epoch::new(id, node.cluster_id(), vec![at(node.id, 1), at(peer, 2)]).unwrap();
        node.adopt_epoch(epoch).unwrap();
        let q = Arc::new(PeerQueue::new(peer, 8));
        r.peers.write().insert(peer, q.clone());
        (node, r, peer, q)
    }

    #[tokio::test]
    async fn a_stored_newer_version_acknowledges_a_queued_key() {
        let (node, r, peer, q) = two_owners("60000");
        let key = DbKey::new(0, Bytes::from_static(b"k"));
        let watch = r.watch(vec![key.clone()]);
        r.written(&node, 0, &key.key);
        assert!(q.holds(&key));
        let v = node.stamp().unwrap();
        r.record_stored(peer, std::iter::once((&key, v)));
        let started = Instant::now();
        assert_eq!(r.wait_acks(&node, &[(key.clone(), v)], 1).await, 0);
        assert!(started.elapsed() < Duration::from_secs(30));
        drop(watch);
    }

    #[tokio::test]
    async fn an_older_stored_version_does_not_acknowledge() {
        let (node, r, peer, _q) = two_owners("200");
        let key = DbKey::new(0, Bytes::from_static(b"k"));
        let watch = r.watch(vec![key.clone()]);
        let older = node.stamp().unwrap();
        r.written(&node, 0, &key.key);
        let v = node.stamp().unwrap();
        assert!(older < v);
        r.record_stored(peer, std::iter::once((&key, older)));
        assert_eq!(r.wait_acks(&node, &[(key.clone(), v)], 1).await, 1);
        drop(watch);
    }

    #[tokio::test]
    async fn a_down_peer_ends_the_wait_at_once() {
        let (node, r, _peer, q) = two_owners("60000");
        let key = DbKey::new(0, Bytes::from_static(b"k"));
        let watch = r.watch(vec![key.clone()]);
        r.written(&node, 0, &key.key);
        let v = node.stamp().unwrap();
        q.failed();
        assert!(q.is_down());
        let started = Instant::now();
        assert_eq!(r.wait_acks(&node, &[(key.clone(), v)], 1).await, 1);
        assert!(started.elapsed() < Duration::from_secs(30));
        drop(watch);
    }

    #[tokio::test]
    async fn more_acks_than_other_owners_end_the_wait_at_once() {
        let (node, r, peer, _q) = two_owners("60000");
        let key = DbKey::new(0, Bytes::from_static(b"k"));
        let watch = r.watch(vec![key.clone()]);
        r.written(&node, 0, &key.key);
        let v = node.stamp().unwrap();
        r.record_stored(peer, std::iter::once((&key, v)));
        let started = Instant::now();
        assert_eq!(r.wait_acks(&node, &[(key.clone(), v)], 2).await, 1);
        assert!(started.elapsed() < Duration::from_secs(30));
        drop(watch);
    }

    #[tokio::test]
    async fn a_key_queued_again_while_in_flight_waits_for_its_own_version() {
        let (node, r, peer, q) = two_owners("200");
        let key = DbKey::new(0, Bytes::from_static(b"k"));
        let watch = r.watch(vec![key.clone()]);
        r.written(&node, 0, &key.key);
        let carried = node.stamp().unwrap();
        assert_eq!(q.take(8), std::slice::from_ref(&key));
        r.written(&node, 0, &key.key);
        let v = node.stamp().unwrap();
        q.acked();
        r.record_stored(peer, std::iter::once((&key, carried)));
        assert!(q.holds(&key));
        assert_eq!(r.wait_acks(&node, &[(key.clone(), v)], 1).await, 1);
        assert_eq!(q.take(8), std::slice::from_ref(&key));
        q.acked();
        r.record_stored(peer, std::iter::once((&key, v)));
        assert_eq!(r.wait_acks(&node, &[(key.clone(), v)], 1).await, 0);
        drop(watch);
    }

    #[tokio::test]
    async fn a_hint_for_the_peer_keeps_the_key_unacknowledged() {
        let (node, r, peer, q) = two_owners("200");
        let key = DbKey::new(0, Bytes::from_static(b"k"));
        let watch = r.watch(vec![key.clone()]);
        let v = node.stamp().unwrap();
        r.hints.lock().record(
            peer,
            key.clone(),
            Entry::new(Value::Str(Bytes::from_static(b"v")), None),
            Instant::now(),
        );
        assert!(!q.holds(&key) && !q.is_down());
        assert_eq!(r.wait_acks(&node, &[(key.clone(), v)], 1).await, 1);
        drop(watch);
    }

    #[tokio::test]
    async fn a_dropped_watch_empties_the_table() {
        let (_node, r, peer, _q) = two_owners("200");
        let key = DbKey::new(0, Bytes::from_static(b"k"));
        let watch = r.watch(vec![key.clone()]);
        let second = r.watch(vec![key.clone()]);
        drop(watch);
        assert_eq!(r.watching(), 1);
        drop(second);
        assert_eq!(r.watching(), 0);
        r.record_stored(peer, std::iter::once((&key, Version::zero())));
        assert!(r.watched.lock().is_empty());
    }

    #[test]
    fn a_refill_page_goes_in_batches_by_bytes() {
        let entry = |n: usize| {
            let key = DbKey::new(0, Bytes::from(format!("k{n}")));
            let value = Value::Str(Bytes::from(vec![b'x'; n]));
            (key, Entry::new(value, None))
        };
        let sizes = [100, 100, 5000, 100, 300, 300, 300];
        let entries: Vec<(DbKey, Entry)> = sizes.iter().map(|n| entry(*n)).collect();
        let limit = discus_store::estimate_size(&entries[4].0.key, &entries[4].1) * 2;
        let batches = by_bytes(entries.clone(), limit);
        let flat: Vec<DbKey> = batches.iter().flatten().map(|(k, _)| k.clone()).collect();
        let want: Vec<DbKey> = entries.iter().map(|(k, _)| k.clone()).collect();
        assert_eq!(flat, want);
        for b in &batches {
            let bytes: u64 = b
                .iter()
                .map(|(k, e)| discus_store::estimate_size(&k.key, e))
                .sum();
            assert!(b.len() == 1 || bytes <= limit, "{bytes}");
        }
        assert!(batches
            .iter()
            .any(|b| b.len() == 1 && b[0].0 == entries[2].0));
    }

    #[test]
    fn keys_past_the_batch_size_stay_queued() {
        let store = Store::new(StoreConfig::default(), Arc::new(ManualClock::new(1)));
        let q = PeerQueue::new(NodeId::from_u128(1), 1024);
        let big = Bytes::from(vec![b'x'; 100 << 10]);
        let keys: Vec<DbKey> = (0..64)
            .map(|i| DbKey::new(i % 2, Bytes::from(format!("k{i}"))))
            .collect();
        for k in &keys {
            store.write(k.db, &k.key, Version::zero(), |slot| {
                slot.set(Some(Entry::new(Value::Str(big.clone()), None)));
            });
            q.push(k.db, &k.key);
        }
        let entries = fill(&store, &q, q.take(keys.len()));
        assert!(entries.len() < keys.len());
        q.acked();
        let mut sent: Vec<DbKey> = entries.into_iter().map(|(k, _)| k).collect();
        while q.busy() {
            sent.extend(
                fill(&store, &q, q.take(keys.len()))
                    .into_iter()
                    .map(|(k, _)| k),
            );
            q.acked();
        }
        assert_eq!(sent, keys);
    }
}
