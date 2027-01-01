//! #5040: a former sole voter that restarted empty is sent the log from its
//! start. While the batches it holds end before the hand-off, the log names it
//! as the only voter. That membership is an old one: the member must neither
//! campaign from it nor refuse its leader.

use std::time::Duration;

use openraft::raft::{AppendEntriesRequest, VoteRequest};
use openraft::{CommittedLeaderId, Membership};

use super::*;
use crate::raft_net::{RaftRpcRequest, RaftRpcResponse, dispatch};

const ME: NodeId = 1;
const LEADER: NodeId = 0;
const BUDGET: Duration = Duration::from_secs(10);
/// Many election ticks: a sole voter campaigns on the first one.
const QUIET: Duration = Duration::from_secs(2);

fn log_id(term: u64, leader: NodeId, index: u64) -> LogId<NodeId> {
    LogId::new(CommittedLeaderId::new(term, leader), index)
}

fn membership(log_id: LogId<NodeId>, configs: &[NodeId]) -> Entry<RaftConfig> {
    Entry {
        log_id,
        payload: EntryPayload::Membership(Membership::new(
            configs.iter().map(|&n| BTreeSet::from([n])).collect(),
            None,
        )),
    }
}

async fn empty_member() -> RaftPartition {
    RaftPartition::bootstrap_member(
        ME,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        Arc::new(NullTransport),
        None,
    )
    .await
    .expect("empty member")
}

async fn append(
    part: &RaftPartition,
    vote: Vote<NodeId>,
    prev_log_id: Option<LogId<NodeId>>,
    entries: Vec<Entry<RaftConfig>>,
    leader_commit: Option<LogId<NodeId>>,
) -> anyhow::Result<()> {
    let req = RaftRpcRequest::AppendEntries(AppendEntriesRequest {
        vote,
        prev_log_id,
        entries,
        leader_commit,
    });
    match dispatch(&part.raft, req).await? {
        RaftRpcResponse::AppendEntries(openraft::raft::AppendEntriesResponse::Success) => Ok(()),
        other => anyhow::bail!("not accepted: {other:?}"),
    }
}

async fn replays(part: &RaftPartition) -> bool {
    part.replays_old_membership(BUDGET)
        .await
        .expect("the core answers")
}

/// The first batch ends after `[1]`. `old` wrote it, node 0 leads now with
/// `vote` and committed `commit`.
async fn copies_past_its_old_membership(
    old: LogId<NodeId>,
    vote: Vote<NodeId>,
    commit: Option<LogId<NodeId>>,
) {
    let part = empty_member().await;
    append(&part, vote, None, vec![membership(old, &[ME])], commit)
        .await
        .expect("the first batch");
    assert!(
        !part
            .wait_for_self_leadership(QUIET)
            .await
            .expect("the core runs"),
        "it does not campaign beside its leader"
    );
    assert!(replays(&part).await);

    // An explicit election, unlike the timer's, is asked for by the caller. Its
    // own vote would also end the replay state and refuse the leader for good.
    part.raft.trigger().elect().await.expect("the core runs");
    assert!(
        !part
            .wait_for_self_leadership(QUIET)
            .await
            .expect("the core runs"),
        "it does not lead beside its leader when told to elect"
    );
    assert!(replays(&part).await, "the election did not start");

    // Another candidate of the group is not refused either.
    let next = vote.leader_id().term + 1;
    let ask = RaftRpcRequest::Vote(VoteRequest::new(Vote::new(next, 2), commit));
    dispatch(&part.raft, ask).await.expect("a vote request");
    assert!(replays(&part).await, "a new candidate changes nothing");

    let vote = Vote::new_committed(next + 1, LEADER);
    let term = vote.leader_id().term;
    let (joint, last) = (log_id(term, LEADER, 1), log_id(term, LEADER, 2));
    let rest = vec![
        membership(joint, &[ME, LEADER]),
        membership(last, &[LEADER]),
    ];
    append(&part, vote, Some(old), rest, Some(last))
        .await
        .expect("the leader is not refused");
    assert_eq!(
        part.effective_voter_ids().await.expect("the core answers"),
        [LEADER]
    );
    assert!(!replays(&part).await);
    part.raft.shutdown().await.ok();
}

/// The log as a hand-off leaves it: an earlier leader wrote `[1]`. The current
/// one may not have announced a commit position yet.
#[tokio::test]
async fn a_membership_from_before_the_leader_is_not_the_members_own_group() {
    copies_past_its_old_membership(log_id(1, ME, 0), Vote::new_committed(3, LEADER), None).await;
}

/// The leader committed entries the member does not hold, which a group with
/// this member as the only voter cannot do.
#[tokio::test]
async fn a_sole_voter_missing_committed_entries_is_still_copying() {
    copies_past_its_old_membership(
        log_id(1, LEADER, 0),
        Vote::new_committed(1, LEADER),
        Some(log_id(1, LEADER, 100)),
    )
    .await;
}

/// The other side: the leader that wrote `[1]` handed the group over, so the
/// member leads without being asked to.
#[tokio::test]
async fn the_target_of_a_completed_hand_off_still_elects_itself() {
    let part = empty_member().await;
    let id = |index| log_id(3, LEADER, index);
    let entries = vec![
        membership(id(0), &[LEADER]),
        membership(id(1), &[LEADER, ME]),
        membership(id(2), &[ME]),
    ];
    let vote = Vote::new_committed(3, LEADER);
    append(&part, vote, None, entries, Some(id(2)))
        .await
        .expect("the hand-off");
    assert!(
        part.wait_for_self_leadership(BUDGET)
            .await
            .expect("the core runs"),
        "the new sole voter leads"
    );
    part.raft.shutdown().await.ok();
}

/// #4673: the leader that wrote `[1]` restarted before that entry committed and
/// won another election with this member's vote. Its first entry of the new
/// term follows `[1]`, so no later membership exists and the member leads.
#[tokio::test]
async fn the_target_of_a_hand_off_its_leader_finished_in_a_later_term_elects_itself() {
    let part = empty_member().await;
    let id = |index| log_id(3, LEADER, index);
    let entries = vec![
        membership(id(0), &[LEADER]),
        membership(id(1), &[LEADER, ME]),
        membership(id(2), &[ME]),
    ];
    let vote = Vote::new_committed(5, LEADER);
    append(&part, vote, None, entries, None)
        .await
        .expect("the hand-off");
    assert!(
        replays(&part).await,
        "a newer membership may follow until the leader's own entries arrive"
    );
    let own = |index| Entry {
        log_id: log_id(5, LEADER, index),
        payload: EntryPayload::Blank,
    };
    // The leader committed more than it sent: still a copy.
    let ahead = Some(log_id(5, LEADER, 4));
    append(&part, vote, Some(id(2)), vec![own(3)], ahead)
        .await
        .expect("the leader's first entry");
    assert!(replays(&part).await, "committed entries are missing");
    let first = Some(log_id(5, LEADER, 3));
    append(&part, vote, first, vec![own(4)], ahead)
        .await
        .expect("the rest");
    assert!(
        part.wait_for_self_leadership(BUDGET)
            .await
            .expect("the core runs"),
        "the new sole voter leads"
    );
    part.raft.shutdown().await.ok();
}

/// #4105: a sole voter can learn a superseded leader's higher vote without
/// having taken an entry from it, e.g. from a learner's answer. Its group is
/// still its own: it refuses that leader and leads again.
#[tokio::test]
async fn a_higher_vote_alone_does_not_make_a_sole_voter_a_copy() {
    let part = empty_member().await;
    part.initialize(BTreeMap::from([(ME, BasicNode::new("local"))]))
        .await
        .expect("form group");
    assert!(part.wait_for_self_leadership(BUDGET).await.expect("leads"));
    part.raft.runtime_config().elect(false);

    let foreign = Vote::new(50, LEADER);
    let granted = async {
        // The member's own leader lease has to run out first.
        loop {
            let ask = VoteRequest::new(foreign, Some(log_id(50, LEADER, 1_000)));
            if part.raft.vote(ask).await.expect("answers").vote_granted {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(BUDGET, granted)
        .await
        .expect("the higher vote is taken");

    assert!(!replays(&part).await);
    let vote = Vote::new_committed(50, LEADER);
    let refused = append(&part, vote, None, Vec::new(), None).await;
    assert!(refused.is_err_and(|e| e.to_string().contains("#4105")));
    part.raft.runtime_config().elect(true);
    assert!(
        part.wait_for_self_leadership(BUDGET)
            .await
            .expect("the core runs"),
        "it leads its own group again"
    );
    part.raft.shutdown().await.ok();
}
