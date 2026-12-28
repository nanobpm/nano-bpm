//! Admission for inbound Raft RPCs (#4706 review).
//!
//! openraft queues every inbound RPC on its core's unbounded channel, and a
//! sender that times out drops only its own waiter. A leadership check sends
//! one heartbeat per follower and ends once a quorum answered, so while one
//! follower's core is stalled, repeated reads would grow that follower's queue
//! at the request rate, whatever the leader's own cap
//! ([`super::MAX_OUTSTANDING_READ_INDEX_CHECKS`]). [`InboundRpcGate`] caps what
//! the receiver itself holds. A refused RPC is a transport failure to the
//! sender, which Raft retries. RPCs large enough to be decoded on the blocking
//! pool are capped lower, and from before they queue there ([`CodecGate`]).

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::codec_gate::CodecGate;
use crate::raft_net::RaftRpcRequest;

/// How many inbound RPCs of each lane one member may hold unanswered.
pub const MAX_OUTSTANDING_INBOUND_RPCS: usize = 1024;

/// The capped inbound RPCs of one Raft member. Heartbeats (AppendEntries
/// without entries, which reads can multiply) have a lane of their own, so a
/// burst of them never refuses replication, votes or a snapshot.
pub(crate) struct InboundRpcGate {
    heartbeats: Arc<Semaphore>,
    others: Arc<Semaphore>,
    pub(crate) large: CodecGate,
}

impl Default for InboundRpcGate {
    fn default() -> Self {
        let lane = || Arc::new(Semaphore::new(MAX_OUTSTANDING_INBOUND_RPCS));
        Self {
            heartbeats: lane(),
            others: lane(),
            large: CodecGate::inbound(),
        }
    }
}

impl InboundRpcGate {
    /// A slot for `req`, or a refusal at once, without queueing. The slot must
    /// be held until the core has answered, even if the sender gave up.
    pub(crate) fn admit(&self, req: &RaftRpcRequest) -> Result<OwnedSemaphorePermit, String> {
        let lane = match req {
            RaftRpcRequest::AppendEntries(r) if r.entries.is_empty() => &self.heartbeats,
            _ => &self.others,
        };
        Arc::clone(lane)
            .try_acquire_owned()
            .map_err(|_| "too many inbound raft rpcs are outstanding".to_string())
    }
}
