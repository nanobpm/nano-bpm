//! Debug hook: a member receives, or a leader sends, only the first entries of a
//! partition's log, so a first copy (#4878) stops at a fixed point (#4995).

use std::path::PathBuf;
use std::sync::OnceLock;

use openraft::raft::AppendEntriesResponse;

use crate::raft_net::{RaftRpcRequest, RaftRpcResponse};

/// Names a file of limits, separated by whitespace and read again for each
/// message, so removing one lets the copy go on:
///
/// - `<partition>:<entries>`: this node receives no log entry of the partition
///   past the first `<entries>`, and no snapshot that covers more.
/// - `<partition>/<node>:<entries>`: this node sends `<node>` no more than that,
///   for a `<node>` on a release without this hook.
///
/// Only the end-to-end suites set it. Unset by default; never set it in
/// production.
pub const DEBUG_CUT_COPY_ENV: &str = "NANOBPMN_DEBUG_CUT_RAFT_COPY";

/// How many entries of `partition` this node may receive, or send to the node
/// `to`; `None`: all.
pub fn debug_copy_limit(partition: u64, to: Option<u64>) -> Option<u64> {
    static FILE: OnceLock<Option<PathBuf>> = OnceLock::new();
    let file = FILE.get_or_init(|| {
        std::env::var_os(DEBUG_CUT_COPY_ENV)
            .filter(|f| !f.is_empty())
            .map(PathBuf::from)
    });
    listed(
        &std::fs::read_to_string(file.as_ref()?).ok()?,
        partition,
        to,
    )
}

fn listed(limits: &str, partition: u64, to: Option<u64>) -> Option<u64> {
    let copy = match to {
        Some(node) => format!("{partition}/{node}"),
        None => partition.to_string(),
    };
    limits.split_whitespace().find_map(|pair| {
        let (listed, entries) = pair.split_once(':')?;
        (listed == copy).then(|| entries.parse().ok())?
    })
}

/// Drops the log entries past the first `limit` from `req`. `Ok(true)`: some
/// were dropped, so the sender must not take the answer as an acknowledgement
/// ([`acknowledges_all`]).
/// `Err`: `req` is a snapshot that covers more, which must not be dispatched.
pub fn cut_copy(limit: u64, req: &mut RaftRpcRequest) -> Result<bool, &'static str> {
    match req {
        RaftRpcRequest::AppendEntries(append) => {
            let sent = append.entries.len();
            append.entries.retain(|e| e.log_id.index < limit);
            Ok(append.entries.len() < sent)
        }
        RaftRpcRequest::InstallSnapshot(install)
            if super::first_copy::entries_through(install.meta.last_log_id) > limit =>
        {
            Err("debug: the snapshot covers more than this copy may hold")
        }
        RaftRpcRequest::InstallSnapshot(_) | RaftRpcRequest::Vote(_) => Ok(false),
    }
}

/// Whether openraft takes `resp` to mean that the follower holds every entry of
/// the request, which is wrong for one that [`cut_copy`] shortened. Any other
/// answer must reach the leader as it is: it steps down on a `HigherVote`, but
/// only retries an error.
pub fn acknowledges_all(resp: &RaftRpcResponse) -> bool {
    matches!(
        resp,
        RaftRpcResponse::AppendEntries(AppendEntriesResponse::Success)
    )
}

#[cfg(test)]
mod tests {
    use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest};
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, SnapshotMeta, Vote};

    use super::*;

    fn at(index: u64) -> LogId<u64> {
        LogId::new(CommittedLeaderId::new(1, 0), index)
    }

    #[test]
    fn only_a_listed_copy_is_limited() {
        let limits = "1:12\n2/0:7";
        assert_eq!(listed(limits, 1, None), Some(12));
        assert_eq!(listed(limits, 2, Some(0)), Some(7));
        assert_eq!(listed(limits, 1, Some(0)), None);
        assert_eq!(listed(limits, 2, None), None);
        assert_eq!(listed(limits, 2, Some(1)), None);
        assert_eq!(listed("12 1:x", 1, None), None);
    }

    #[test]
    fn entries_past_the_limit_are_dropped_and_reported() {
        let append = |indexes: std::ops::Range<u64>| {
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: indexes
                    .map(|i| Entry {
                        log_id: at(i),
                        payload: EntryPayload::Blank,
                    })
                    .collect(),
                leader_commit: None,
            })
        };
        for (sent, kept, cut) in [(0..3, 3, false), (0..5, 3, true), (3..5, 0, true)] {
            let mut req = append(sent);
            assert_eq!(cut_copy(3, &mut req), Ok(cut));
            let RaftRpcRequest::AppendEntries(req) = req else {
                unreachable!("still an append")
            };
            assert_eq!(req.entries.len(), kept);
        }
    }

    #[test]
    fn only_a_full_acknowledgement_is_withheld() {
        let answer = RaftRpcResponse::AppendEntries;
        assert!(acknowledges_all(&answer(AppendEntriesResponse::Success)));
        for passed_on in [
            AppendEntriesResponse::HigherVote(Vote::new_committed(2, 1)),
            AppendEntriesResponse::Conflict(None),
            // It names the last entry the follower holds.
            AppendEntriesResponse::PartialSuccess(Some(at(2))),
        ] {
            assert!(!acknowledges_all(&answer(passed_on)));
        }
    }

    #[test]
    fn a_snapshot_past_the_limit_is_refused() {
        let snapshot = |last| {
            RaftRpcRequest::InstallSnapshot(InstallSnapshotRequest {
                vote: Vote::new_committed(1, 0),
                meta: SnapshotMeta {
                    last_log_id: Some(at(last)),
                    ..SnapshotMeta::default()
                },
                offset: 0,
                data: Vec::new(),
                done: true,
            })
        };
        assert_eq!(cut_copy(3, &mut snapshot(2)), Ok(false));
        assert!(cut_copy(3, &mut snapshot(3)).is_err());
    }
}
