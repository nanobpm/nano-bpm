//! https://github.com/databendlabs/openraft/issues/2245: a replication stream
//! of a deposed leader that wins again later can send its old vote and entries
//! together with the later term's commit. A follower that saw none of the terms
//! in between then applied an entry the cluster had overwritten, so two
//! different entries were applied at one index.
//!
//! openraft's own test covers the sender. This one hands the resulting request
//! to a member with our log store and state machine.

use openraft::raft::AppendEntriesRequest;

use super::log_gap::{LEADER, assert_boot_state, boot_follower, entry, lid, write_log};
use super::*;

/// The last entry every member has applied.
const SHARED: u64 = 8;

fn at(term: u64, index: u64) -> LogId {
    LogId::new(crate::oraft::leader_id(term, LEADER), index)
}

/// The term-1 leader sends the entry after `SHARED` with the given commit.
/// Returns the commit point the member then holds.
async fn commit_after_old_entry(member: &RaftPartition, leader_commit: LogId) -> Option<LogId> {
    let response = member
        .raft
        .append_entries(AppendEntriesRequest {
            vote: Vote::new_committed(1, LEADER),
            prev_log_id: Some(lid(SHARED)),
            entries: vec![entry(SHARED + 1)],
            leader_commit: Some(leader_commit),
        })
        .await
        .expect("append");
    assert!(response.is_ok(), "{response:?}");
    // Read on the core, so a commit the request caused is visible even if the
    // state machine has not applied it yet.
    member
        .raft
        .with_raft_state(|state| state.local_committed().copied())
        .await
        .expect("running core")
}

#[tokio::test]
async fn a_later_terms_commit_never_applies_an_old_terms_entry() {
    let shared: Vec<u64> = (0..=SHARED).collect();

    // Control: with a commit of its own term, the same request commits the entry.
    let dir = unique_log_dir("3406-control");
    write_log(&dir, &shared, SHARED).await;
    let member = boot_follower(&dir).await.expect("boot");
    assert_boot_state(&member, SHARED, None).await;
    assert_eq!(
        commit_after_old_entry(&member, lid(SHARED + 1)).await,
        Some(lid(SHARED + 1))
    );
    member.crash().await.expect("crash");
    let _ = std::fs::remove_dir_all(&dir);

    // The stale stream: the old entry with a commit from term 3.
    let dir = unique_log_dir("3406-stale");
    write_log(&dir, &shared, SHARED).await;
    let member = boot_follower(&dir).await.expect("boot");
    assert_boot_state(&member, SHARED, None).await;
    assert_eq!(
        commit_after_old_entry(&member, at(3, SHARED + 5)).await,
        Some(lid(SHARED)),
        "committed an entry of term 1 on the word of term 3"
    );

    // The term-3 leader replaces the old entry with the one term 2 committed.
    let entries = [(2, 1), (3, 2), (3, 3), (3, 4), (3, 5)]
        .map(|(term, n)| Entry {
            log_id: at(term, SHARED + n),
            payload: EntryPayload::Blank,
        })
        .to_vec();
    let response = member
        .raft
        .append_entries(AppendEntriesRequest {
            vote: Vote::new_committed(3, LEADER),
            prev_log_id: Some(lid(SHARED)),
            entries,
            leader_commit: Some(at(3, SHARED + 5)),
        })
        .await
        .expect("append");
    assert!(response.is_ok(), "{response:?}");
    let metrics = member.raft.metrics();
    let applied = || metrics.borrow_watched().last_applied == Some(at(3, SHARED + 5));
    assert!(
        wait_until(5_000, applied).await,
        "{:?}",
        metrics.borrow_watched()
    );
    member.crash().await.expect("crash");
    let _ = std::fs::remove_dir_all(&dir);
}
