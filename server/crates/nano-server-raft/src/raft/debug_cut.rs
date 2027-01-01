//! Debug hook: a member receives, or a leader sends, only the first entries of a
//! partition's log, so a first copy (#4878) stops at a fixed point (#4995).

use std::path::PathBuf;
use std::sync::OnceLock;

use openraft::raft::AppendEntriesRequest;
use openraft_legacy::network_v1::InstallSnapshotResponse;

use crate::raft_net::{AppendEntriesResponse, RaftRpcRequest, RaftRpcResponse};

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

/// What [`cut_copy`] held back from a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "the answer to a cut request must pass through `Cut::answer`"]
pub enum Cut {
    Nothing,
    /// Some or all of the log entries.
    Entries,
    /// A snapshot: only its sender's vote is left, as an append of nothing.
    Snapshot,
}

/// Takes out of `req` what lies past the first `limit` log entries. The request
/// is still dispatched, so that the receiver checks the sender's vote.
pub fn cut_copy(limit: u64, req: &mut RaftRpcRequest) -> Cut {
    match req {
        RaftRpcRequest::AppendEntries(append) => {
            let sent = append.entries.len();
            append.entries.retain(|e| e.log_id.index < limit);
            if append.entries.len() < sent {
                Cut::Entries
            } else {
                Cut::Nothing
            }
        }
        RaftRpcRequest::InstallSnapshot(install)
            if super::first_copy::entries_through(install.meta.last_log_id) > limit =>
        {
            *req = RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: install.vote,
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: None,
            });
            Cut::Snapshot
        }
        RaftRpcRequest::InstallSnapshot(_)
        | RaftRpcRequest::Vote(_)
        | RaftRpcRequest::PreVote(_) => Cut::Nothing,
    }
}

impl Cut {
    /// The answer to the request as it was before the cut. `Err`: it would tell
    /// the leader that the follower holds what was held back. A `HigherVote`
    /// always reaches the leader: it steps down on one, but only retries an error.
    pub fn answer(self, resp: RaftRpcResponse) -> Result<RaftRpcResponse, &'static str> {
        use AppendEntriesResponse::{HigherVote, Success};
        match (self, resp) {
            (Cut::Snapshot, RaftRpcResponse::AppendEntries(HigherVote(vote))) => {
                Ok(RaftRpcResponse::InstallSnapshot(InstallSnapshotResponse {
                    vote,
                }))
            }
            (Cut::Snapshot, _) | (Cut::Entries, RaftRpcResponse::AppendEntries(Success)) => {
                Err("the first copy is cut off")
            }
            (Cut::Entries | Cut::Nothing, resp) => Ok(resp),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oraft::{Entry, EntryPayload, LogId, Vote, leader_id};
    use crate::raft_net::{InstallSnapshotRequest, TransferMeta};

    fn at(index: u64) -> LogId {
        LogId::new(leader_id(1, 0), index)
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
        for (sent, kept, cut) in [
            (0..3, 3, Cut::Nothing),
            (0..5, 3, Cut::Entries),
            (3..5, 0, Cut::Entries),
        ] {
            let mut req = append(sent);
            assert_eq!(cut_copy(3, &mut req), cut);
            let RaftRpcRequest::AppendEntries(req) = req else {
                unreachable!("still an append")
            };
            assert_eq!(req.entries.len(), kept);
        }
    }

    #[test]
    fn only_a_full_acknowledgement_of_a_cut_append_is_withheld() {
        let answer = RaftRpcResponse::AppendEntries;
        let full = || answer(AppendEntriesResponse::Success);
        assert!(Cut::Entries.answer(full()).is_err());
        assert!(Cut::Nothing.answer(full()).is_ok());
        for passed_on in [
            AppendEntriesResponse::HigherVote(Vote::new_committed(2, 1)),
            AppendEntriesResponse::Conflict(None),
            // It names the last entry the follower holds.
            AppendEntriesResponse::PartialSuccess(Some(at(2))),
        ] {
            assert!(Cut::Entries.answer(answer(passed_on)).is_ok());
        }
    }

    #[test]
    fn a_snapshot_past_the_limit_leaves_only_the_vote() {
        let vote = Vote::new_committed(1, 0);
        let snapshot = |last| {
            RaftRpcRequest::InstallSnapshot(InstallSnapshotRequest {
                vote,
                meta: TransferMeta {
                    last_log_id: Some(at(last)),
                    last_membership: crate::oraft::StoredMembership::default(),
                    snapshot_id: String::new(),
                },
                offset: 0,
                data: vec![0; 8],
                done: true,
            })
        };
        assert_eq!(cut_copy(3, &mut snapshot(2)), Cut::Nothing);
        let mut req = snapshot(3);
        assert_eq!(cut_copy(3, &mut req), Cut::Snapshot);
        let RaftRpcRequest::AppendEntries(left) = req else {
            panic!("still a snapshot: {req:?}")
        };
        assert_eq!((left.vote, left.prev_log_id), (vote, None));
        assert!(left.entries.is_empty() && left.leader_commit.is_none());

        let answer = |resp| Cut::Snapshot.answer(RaftRpcResponse::AppendEntries(resp));
        let newer = Vote::new_committed(2, 1);
        let rejected = answer(AppendEntriesResponse::HigherVote(newer));
        assert!(
            matches!(&rejected, Ok(RaftRpcResponse::InstallSnapshot(r)) if r.vote == newer),
            "{rejected:?}"
        );
        assert!(answer(AppendEntriesResponse::Success).is_err());
        assert!(answer(AppendEntriesResponse::Conflict(None)).is_err());
    }
}
