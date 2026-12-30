//! Caps on the Raft codec jobs waiting for the blocking pool (#4706 review).
//!
//! `spawn_blocking` queues without bound, and a queued job keeps its payload
//! after the caller that awaited it timed out. While the pool is stalled, every
//! Raft retry would therefore add one more payload. A [`CodecSlot`] is taken
//! BEFORE a job is queued and moves into it, so an abandoned job still counts
//! until it has run.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::raft::NodeId;

/// How many large inbound RPCs one member may hold: queued for decoding, being
/// decoded, or waiting for the Raft core. A leader has one in flight per
/// follower, so only retries of slow ones add up.
pub const MAX_LARGE_INBOUND_RPCS: usize = 64;

/// How many codec jobs a sender may have queued per partition and target.
pub(crate) const MAX_SENDER_CODEC_JOBS: usize = 4;

/// Held by one large RPC; see the module doc.
pub type CodecSlot = OwnedSemaphorePermit;

/// The codec jobs of one source, capped.
#[derive(Clone)]
pub struct CodecGate(Arc<Semaphore>);

impl CodecGate {
    pub(crate) fn new(slots: usize) -> Self {
        Self(Arc::new(Semaphore::new(slots)))
    }

    /// The gate of a receiving member.
    pub fn inbound() -> Self {
        Self::new(MAX_LARGE_INBOUND_RPCS)
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> usize {
        self.0.available_permits()
    }

    /// A slot, or `None` at once. For a receiver: its peers' retries are not
    /// ended by waiting here.
    pub(crate) fn try_slot(&self) -> Option<CodecSlot> {
        Arc::clone(&self.0).try_acquire_owned().ok()
    }

    /// A slot once one is free. For a sender: openraft sends one RPC at a time
    /// to a target and drops this wait, with the RPC, at its deadline.
    pub(crate) async fn slot(&self) -> Result<CodecSlot, String> {
        Arc::clone(&self.0)
            .acquire_owned()
            .await
            .map_err(|e| format!("raft codec gate: {e}"))
    }
}

/// Runs `job` on the blocking pool. It owns `slot` until it has run, whether or
/// not this future is still awaited, and hands it back with the result.
pub(crate) async fn run<T: Send + 'static>(
    slot: CodecSlot,
    job: impl FnOnce() -> T + Send + 'static,
) -> Result<(T, CodecSlot), String> {
    tokio::task::spawn_blocking(move || (job(), slot))
        .await
        .map_err(|e| format!("raft rpc codec task: {e}"))
}

/// The sending side's gates, one per partition and target, so a stalled
/// target never holds up another. Clones share them, so they outlive the
/// connections openraft re-creates.
#[derive(Clone, Default)]
pub(crate) struct SenderCodecGates {
    gates: Arc<Mutex<HashMap<(u64, NodeId), CodecGate>>>,
}

impl SenderCodecGates {
    pub(crate) fn of(&self, partition: u64, target: NodeId) -> CodecGate {
        self.gates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry((partition, target))
            .or_insert_with(|| CodecGate::new(MAX_SENDER_CODEC_JOBS))
            .clone()
    }
}
