//! Admission for read-index checks (#4706 review).
//!
//! openraft queues every leadership check (`get_read_log_id`, and
//! `ensure_linearizable` on top of it) on its core's unbounded channel, and a
//! caller that times out drops only its waiter, not the queued request. While
//! the core is stalled, e.g. on a disk write, retried reads would therefore
//! grow that queue for as long as the stall lasts. [`ReadIndexGate`] is the
//! one way to ask for a check: it caps the requests openraft still holds,
//! abandoned ones included. `server/clippy.toml` disallows the raw methods.

use std::sync::Arc;

use tokio::sync::Semaphore;

use super::LogId;

/// How many read-index checks one gate may have outstanding in its Raft core.
pub const MAX_OUTSTANDING_READ_INDEX_CHECKS: usize = 1024;

/// The capped read-index checks of one Raft group. Clones share the cap.
#[derive(Clone)]
pub(crate) struct ReadIndexGate {
    raft: crate::oraft::Raft,
    permits: Arc<Semaphore>,
}

impl ReadIndexGate {
    pub(crate) fn new(raft: crate::oraft::Raft) -> Self {
        Self {
            raft,
            permits: Arc::new(Semaphore::new(MAX_OUTSTANDING_READ_INDEX_CHECKS)),
        }
    }

    /// openraft's `get_read_log_id`: `(read_log_id, applied)` once a quorum
    /// confirmed this node's leadership. Refused at once, without queueing,
    /// while [`MAX_OUTSTANDING_READ_INDEX_CHECKS`] checks are outstanding.
    pub(crate) async fn read_log_id(&self) -> Result<(Option<LogId>, Option<LogId>), String> {
        let permit = Arc::clone(&self.permits)
            .try_acquire_owned()
            .map_err(|_| "too many leadership checks are outstanding".to_string())?;
        let raft = self.raft.clone();
        // Detached, so the permit is held until the core has answered or
        // dropped the request, not only until the caller gives up.
        tokio::spawn(async move {
            let _permit = permit;
            #[allow(
                clippy::disallowed_methods,
                reason = "the gate's own call, under a permit"
            )]
            let checked = raft
                .get_read_log_id(openraft::raft::ReadPolicy::ReadIndex)
                .await;
            checked
        })
        .await
        .map_err(|e| format!("the leadership check failed: {e}"))?
        .map(|(read, applied)| (Some(*read.log_id()), applied))
        .map_err(|e| e.to_string())
    }

    /// openraft's `ensure_linearizable`: [`read_log_id`](Self::read_log_id),
    /// then wait until this member applied through it. The wait is unbounded,
    /// so callers set the timeout; it holds no permit and ends with the caller.
    pub(crate) async fn ensure_linearizable(&self) -> Result<Option<LogId>, String> {
        let (read_log_id, applied) = self.read_log_id().await?;
        let index = read_log_id.map(|l| l.index);
        if index > applied.map(|l| l.index) {
            self.raft
                .wait(None)
                .applied_index_at_least(index, "ensure_linearizable")
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(read_log_id)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::MAX_OUTSTANDING_READ_INDEX_CHECKS;
    use crate::deepthi::DeepthiHandle;
    use crate::journal::Journal;
    use crate::raft::RaftPartition;

    /// Checks whose callers gave up stay queued in a stalled Raft core, so
    /// they keep counting towards the cap: the next one is refused at once
    /// instead of growing the queue, and a drained core admits again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abandoned_checks_of_a_stalled_core_are_bounded() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine)
            .await
            .expect("bootstrap single-voter raft");
        part.raft
            .wait(Some(Duration::from_secs(10)))
            .state(openraft::ServerState::Leader, "elected")
            .await
            .expect("the single voter leads");
        part.ensure_linearizable().await.expect("a healthy leader");

        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let (in_tx, in_rx) = tokio::sync::oneshot::channel::<()>();
        part.raft
            .external_request(move |_| {
                let _ = in_tx.send(());
                let _ = gate_rx.recv();
            })
            .await
            .expect("the core runs");
        in_rx.await.expect("the core is stalled");
        for i in 0..MAX_OUTSTANDING_READ_INDEX_CHECKS {
            // Both entry points share one cap.
            let abandoned = if i % 2 == 0 {
                tokio::time::timeout(Duration::ZERO, part.ensure_linearizable())
                    .await
                    .is_err()
            } else {
                tokio::time::timeout(Duration::ZERO, part.read_log_id())
                    .await
                    .is_err()
            };
            assert!(abandoned, "check {i} is admitted and waits on the core");
        }
        let long = Duration::from_secs(10);
        let refused = tokio::time::timeout(long, part.read_log_id()).await;
        let refused_barrier = tokio::time::timeout(long, part.ensure_linearizable()).await;
        gate_tx.send(()).expect("release the core");
        assert!(matches!(refused, Ok(Err(_))), "refused: {refused:?}");
        assert!(
            matches!(refused_barrier, Ok(Err(_))),
            "refused: {refused_barrier:?}"
        );

        tokio::time::timeout(long, async {
            while part.ensure_linearizable().await.is_err() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a drained core admits checks again");
    }
}
