//! What became of a write openraft discarded (#4156).
//!
//! openraft 0.10 answers a write whose entry left the leader's log with
//! `LogEntryDiscarded`: its outcome is unknown. A truncated entry may still be
//! in another member's log, whose next leader commits it. But only one entry is
//! ever committed at an index. So once ANOTHER entry is committed at the write's
//! index, the write was never applied, and its caller may send it again.

use std::sync::Arc;
use std::time::Duration;

use openraft::{Raft, async_runtime::WatchReceiver};

use super::{PartitionStateMachine, ProposeError, RaftConfig, ReplicatedBatch};
use crate::oraft::LogId;

/// How long to wait for the new leader to commit an entry at the write's index.
const COMMIT_WAIT: Duration = Duration::from_secs(5);

/// Whether an entry other than `own` is committed at its index, or `None` while
/// nothing is known to be. `at_index` is this member's log id there, which is
/// gone once it is purged.
fn replaced(own: LogId, committed: Option<LogId>, at_index: Option<LogId>) -> Option<bool> {
    if committed.is_none_or(|upto| upto.index < own.index) {
        return None;
    }
    Some(at_index.is_some_and(|there| there != own))
}

/// The answer to `batch`'s callers: `Leader` when it was certainly not applied,
/// else `unknown`.
pub(super) async fn settle(
    raft: Raft<RaftConfig, Arc<PartitionStateMachine>>,
    batch: ReplicatedBatch,
    unknown: ProposeError,
) -> ProposeError {
    let Some(own) = batch.log_id() else {
        return unknown;
    };
    let settled = async {
        let mut metrics = raft.metrics();
        loop {
            // Marks the current metrics as seen, before the state is read.
            drop(metrics.borrow_and_update());
            let read = raft.with_raft_state(move |s| {
                replaced(own, s.local_committed().copied(), s.log_ids.get(own.index))
            });
            match read.await {
                Ok(None) => {}
                Ok(Some(replaced)) => return replaced,
                Err(_) => return false,
            }
            if metrics.changed().await.is_err() {
                return false;
            }
        }
    };
    match tokio::time::timeout(COMMIT_WAIT, settled).await {
        Ok(true) => ProposeError::Leader,
        _ => unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(term: u64, index: u64) -> LogId {
        LogId::new(crate::oraft::leader_id(term, 0), index)
    }

    #[test]
    fn only_another_committed_entry_proves_a_write_was_not_applied() {
        let own = id(1, 5);
        // Nothing is committed at the index yet, whatever the log holds there.
        assert_eq!(replaced(own, None, None), None);
        assert_eq!(replaced(own, Some(id(2, 4)), Some(id(2, 5))), None);
        assert_eq!(replaced(own, Some(id(2, 5)), Some(id(2, 5))), Some(true));
        assert_eq!(replaced(own, Some(id(2, 9)), Some(id(2, 5))), Some(true));
        // It was committed itself, or a snapshot covers its index.
        assert_eq!(replaced(own, Some(id(2, 9)), Some(own)), Some(false));
        assert_eq!(replaced(own, Some(id(2, 9)), None), Some(false));
    }
}
