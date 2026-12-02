//! The Raft network: openraft RPCs as `RAFT_*` messages on the bulk lane (spec section 13.2).

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use discus_placement::NodeId;
use discus_wire::{Message, RaftHeader, RaftReply, Regime};
use futures::future::BoxFuture;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{Backoff, RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::{AnyError, OptionalSend};
use parking_lot::Mutex;

use super::convert;
use super::store::{Snapshot, SnapshotData};
use super::{Peer, TypeConfig, Vote};

/// Sends one counter message to a node and returns its reply. The node implements it over the
/// transport, and tests implement it in memory.
pub trait RaftLink: Send + Sync + 'static {
    fn send(
        &self,
        to: NodeId,
        message: Message,
        timeout: Duration,
    ) -> BoxFuture<'static, Result<Message, String>>;
}

/// What the leader knows about each replica: its last successful Raft reply, and whether a live
/// peer refused it. Silence counts against the voter timeout. A refusal is final (spec section
/// 10.2): a replica ID is never used twice, and a node answers `RAFT_CONFIG` with an ID only
/// after it installed that replica, so "not started yet" is impossible. A reply that succeeded
/// before the refusal can arrive after it, so a contact does not clear the mark.
#[derive(Debug, Default)]
pub struct Contacts(Mutex<HashMap<u64, Contact>>);

#[derive(Debug, Default)]
struct Contact {
    seen: Option<Instant>,
    refused: bool,
}

impl Contacts {
    pub fn saw(&self, replica: u64) {
        self.0.lock().entry(replica).or_default().seen = Some(Instant::now());
    }

    /// The time since the last reply, counted from `since` at the earliest. A reply from before
    /// `since` is from an earlier term of this leader, which sent nothing in between.
    pub fn silent_for(&self, replica: u64, since: Instant) -> Duration {
        let seen = self.0.lock().get(&replica).and_then(|c| c.seen);
        seen.map_or(since, |s| s.max(since)).elapsed()
    }

    pub fn refuse(&self, replica: u64) {
        self.0.lock().entry(replica).or_default().refused = true;
    }

    pub fn refused(&self, replica: u64) -> bool {
        self.0.lock().get(&replica).is_some_and(|c| c.refused)
    }
}

#[derive(Clone)]
pub struct NetFactory {
    pub link: Arc<dyn RaftLink>,
    pub group: u16,
    pub regime: Regime,
    pub contacts: Arc<Contacts>,
}

impl RaftNetworkFactory<TypeConfig> for NetFactory {
    type Network = NetClient;

    async fn new_client(&mut self, target: u64, node: &Peer) -> NetClient {
        NetClient {
            link: self.link.clone(),
            header: RaftHeader {
                group: self.group,
                regime: self.regime,
                target,
            },
            to: node.node,
            contacts: self.contacts.clone(),
        }
    }
}

/// The largest entry bytes of one `RAFT_APPEND`, as [`super::store::entry_bytes`] counts them.
/// A single larger entry still goes alone.
pub const APPEND_BYTES: u64 = 4 << 20;

/// The data bytes of one `RAFT_SNAPSHOT`: the leader sends a snapshot in chunks of this size.
pub const SNAPSHOT_CHUNK: usize = 1 << 20;

/// The part of `rpc` whose entries fit in `limit` bytes, at least one entry.
fn split_append(
    mut rpc: AppendEntriesRequest<TypeConfig>,
    limit: u64,
) -> AppendEntriesRequest<TypeConfig> {
    let mut total = 0;
    let keep = rpc
        .entries
        .iter()
        .position(|e| {
            total += super::store::entry_bytes(e);
            total > limit
        })
        .map(|i| i.max(1));
    if let Some(n) = keep {
        rpc.entries.truncate(n);
    }
    rpc
}

pub struct NetClient {
    link: Arc<dyn RaftLink>,
    header: RaftHeader,
    to: NodeId,
    contacts: Arc<Contacts>,
}

fn unreachable(why: impl std::fmt::Display) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(&AnyError::error(why.to_string())))
}

impl NetClient {
    /// One RPC: send `message`, read the reply with `of`, and count the contact.
    #[allow(clippy::result_large_err)] // the error type of `RaftNetworkV2`
    async fn rpc<R>(
        &self,
        message: Message,
        option: &RPCOption,
        of: impl FnOnce(RaftReply) -> Option<R>,
    ) -> Result<R, RPCError<TypeConfig>> {
        // A live replica also refuses a snapshot chunk that does not fit, so only the other
        // RPCs prove that the replica is gone.
        let definite = !matches!(message, Message::RaftSnapshot(_));
        let reply = match self.link.send(self.to, message, option.hard_ttl()).await {
            Ok(Message::RaftReply(r)) => match of(r) {
                Some(reply) => reply,
                None => {
                    if definite {
                        self.contacts.refuse(self.header.target);
                    }
                    return Err(unreachable("refused"));
                }
            },
            Ok(other) => {
                return Err(unreachable(format!(
                    "expected RAFT_REPLY, got message type {}",
                    other.type_code()
                )))
            }
            Err(e) => return Err(unreachable(e)),
        };
        self.contacts.saw(self.header.target);
        Ok(reply)
    }
}

impl RaftNetworkV2<TypeConfig> for NetClient {
    type SnapshotData = SnapshotData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        // openraft 0.10 bounds a batch by entry count only and has no "payload too large"
        // error. A batch past `APPEND_BYTES` goes out in part. The result then names the last
        // log ID that went out, and openraft sends the rest next.
        let rpc = split_append(rpc, APPEND_BYTES);
        let (prev, last) = (rpc.prev_log_id, rpc.last_log_id());
        let message = Message::RaftAppend(convert::append_to(self.header, &rpc));
        self.rpc(message, &option, |r| {
            convert::append_reply_of(r, prev, last)
        })
        .await
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let message = Message::RaftVote(convert::vote_req_to(self.header, &rpc));
        self.rpc(message, &option, convert::vote_reply_of).await
    }

    /// Send the snapshot in chunks, as `RAFT_SNAPSHOT` carries one chunk (spec section 13.2).
    /// The follower installs it when it has the last chunk. A chunk that fails ends the
    /// transfer, and openraft starts a new one after the backoff.
    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        // A new ID for each transfer, so the follower never joins the chunks of two transfers.
        let id = format!(
            "{}-{:x}",
            snapshot.meta.last_log_id.map_or(0, |l| l.index),
            fastrand::u64(..)
        );
        let data = Bytes::from(snapshot.snapshot.into_inner());
        let mut cancel = std::pin::pin!(cancel);
        let mut offset = 0;
        loop {
            let end = data.len().min(offset + SNAPSHOT_CHUNK);
            let done = end == data.len();
            let message = Message::RaftSnapshot(convert::snapshot_to(
                self.header,
                &vote,
                &snapshot.meta,
                &id,
                offset as u64,
                data.slice(offset..end),
                done,
            ));
            let theirs = tokio::select! {
                closed = &mut cancel => return Err(closed.into()),
                reply = self.rpc(message, &option, convert::snapshot_reply_of) => reply?,
            };
            // openraft takes a reply without a higher vote as proof of the install, so only
            // a higher vote can end the transfer early.
            if done || theirs > vote {
                return Ok(SnapshotResponse::new(theirs));
            }
            offset = end;
        }
    }

    /// The constant 500 ms of openraft 0.9.
    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(std::iter::repeat(Duration::from_millis(500))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::counter::cmd;
    use crate::counter::raft::{Entry, LogId, Op};
    use openraft::impls::leader_id_adv::LeaderId;
    use openraft::EntryPayload;

    fn append(sizes: &[usize]) -> AppendEntriesRequest<TypeConfig> {
        let entries = sizes
            .iter()
            .enumerate()
            .map(|(i, n)| Entry {
                log_id: LogId::new(
                    LeaderId {
                        term: 1,
                        node_id: 1,
                    },
                    i as u64 + 1,
                ),
                payload: EntryPayload::Normal(Op {
                    stamp_ms: 1,
                    db: 0,
                    command: cmd(&["SET", "cnt:x", &"v".repeat(*n)]),
                }),
            })
            .collect();
        AppendEntriesRequest {
            vote: convert::vote_of(discus_wire::RaftVote::default()),
            prev_log_id: None,
            entries,
            leader_commit: None,
        }
    }

    #[test]
    fn a_large_batch_goes_out_in_part() {
        let mb = 1 << 20;
        let rpc = split_append(append(&[mb; 10]), 4 * mb as u64);
        assert_eq!(rpc.last_log_id().map(|l| l.index), Some(3));
        // One entry above the limit still goes, alone.
        let rpc = split_append(append(&[8 * mb, mb]), 4 * mb as u64);
        assert_eq!(rpc.last_log_id().map(|l| l.index), Some(1));
        let rpc = split_append(append(&[mb, mb]), 4 * mb as u64);
        assert_eq!(rpc.entries.len(), 2);
        let rpc = split_append(append(&[8 * mb]), 4 * mb as u64);
        assert_eq!(rpc.entries.len(), 1);
    }

    #[test]
    fn a_refusal_stays_after_a_later_contact() {
        let contacts = Contacts::default();
        assert!(!contacts.refused(1));
        contacts.saw(1);
        contacts.refuse(1);
        contacts.saw(1);
        assert!(contacts.refused(1));
        assert!(!contacts.refused(2));
    }

    #[test]
    fn silence_counts_from_the_later_of_the_last_reply_and_since() {
        let contacts = Contacts::default();
        contacts.saw(1);
        std::thread::sleep(Duration::from_millis(10));
        let since = Instant::now();
        assert!(contacts.silent_for(1, since) <= since.elapsed());
        std::thread::sleep(Duration::from_millis(10));
        contacts.saw(1);
        assert!(contacts.silent_for(1, since) < since.elapsed());
    }
}
