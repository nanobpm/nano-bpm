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

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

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
    /// The nodes whose promotion this member takes no RPC for, and since when.
    sealed: Mutex<BTreeMap<u64, tokio::time::Instant>>,
}

impl Default for InboundRpcGate {
    fn default() -> Self {
        let lane = || Arc::new(Semaphore::new(MAX_OUTSTANDING_INBOUND_RPCS));
        Self {
            heartbeats: lane(),
            others: lane(),
            large: CodecGate::inbound(),
            sealed: Mutex::default(),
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
        let slot = Arc::clone(lane)
            .try_acquire_owned()
            .map_err(|_| "too many inbound raft rpcs are outstanding".to_string())?;
        // After taking the slot: `seal` either is seen here or waits for it.
        if !self.sealed().is_empty() {
            return Err("this member is sealed for a promotion (#4684)".to_string());
        }
        Ok(slot)
    }

    pub(crate) fn sealed(&self) -> MutexGuard<'_, BTreeMap<u64, tokio::time::Instant>> {
        self.sealed.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Refuses every RPC from now on, for the promotion of node `candidate`,
    /// and waits until the core answered those already admitted. `false`: it
    /// did not within `budget`; the member stays sealed.
    pub(crate) async fn seal(&self, candidate: u64, budget: Duration) -> bool {
        self.sealed().insert(candidate, tokio::time::Instant::now());
        let all = MAX_OUTSTANDING_INBOUND_RPCS as u32;
        let drained = async {
            let _others = self.others.acquire_many(all).await;
            let _heartbeats = self.heartbeats.acquire_many(all).await;
        };
        tokio::time::timeout(budget, drained).await.is_ok()
    }
}
