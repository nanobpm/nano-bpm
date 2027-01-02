//! #5040: a former sole voter that restarted empty is sent the log from its
//! start. While the batches it holds end before the hand-off, the log names it
//! as the only voter. That membership is an old one: the member must neither
//! campaign from it nor refuse its leader.

use std::time::Duration;

use openraft::raft::{AppendEntriesRequest, VoteRequest};

use super::*;
use crate::oraft::{Entry, EntryPayload, LogId, Membership, Vote, leader_id};
use crate::raft_net::{AppendEntriesResponse, RaftRpcRequest, RaftRpcResponse, dispatch};

const ME: NodeId = 1;
const LEADER: NodeId = 0;
const BUDGET: Duration = Duration::from_secs(10);
/// Many election ticks: a sole voter campaigns on the first one.
const QUIET: Duration = Duration::from_secs(2);

fn log_id(term: u64, leader: NodeId, index: u64) -> LogId {
    LogId::new(leader_id(term, leader), index)
}

fn membership(log_id: LogId, configs: &[NodeId]) -> Entry {
    Entry {
        log_id,
        payload: EntryPayload::Membership(Membership::new_with_defaults(
            configs.iter().map(|&n| BTreeSet::from([n])).collect(),
            [],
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
    vote: Vote,
    prev_log_id: Option<LogId>,
    entries: Vec<Entry>,
    leader_commit: Option<LogId>,
) -> anyhow::Result<()> {
    let req = RaftRpcRequest::AppendEntries(AppendEntriesRequest {
        vote,
        prev_log_id,
        entries,
        leader_commit,
    });
    match dispatch(&part.raft, req).await? {
        RaftRpcResponse::AppendEntries(AppendEntriesResponse::Success) => Ok(()),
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
async fn copies_past_its_old_membership(old: LogId, vote: Vote, commit: Option<LogId>) {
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
    part.request_election_for_test();
    assert!(
        !part
            .wait_for_self_leadership(QUIET)
            .await
            .expect("the core runs"),
        "it does not lead beside its leader when told to elect"
    );
    assert!(replays(&part).await, "the election did not start");

    // Another candidate of the group is not refused either.
    let next = vote.leader_id.term + 1;
    let ask = RaftRpcRequest::Vote(VoteRequest::new(Vote::new(next, 2), commit));
    dispatch(&part.raft, ask).await.expect("a vote request");
    assert!(replays(&part).await, "a new candidate changes nothing");

    let vote = Vote::new_committed(next + 1, LEADER);
    let term = vote.leader_id.term;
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

    part.depose_for_test(LEADER)
        .await
        .expect("the higher vote is taken");
    let term = part.raft.metrics().borrow_watched().current_term;

    assert!(!replays(&part).await);
    let vote = Vote::new_committed(term, LEADER);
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

/// #5131: this member with its log and its engine on disk.
async fn durable_member(dir: &Path) -> (RaftPartition, DeepthiHandle) {
    std::fs::create_dir_all(dir).expect("a directory");
    let engine = durable_engine(&dir.join("journal"));
    let transport = Arc::new(NullTransport);
    let log = Some(dir.join("raft"));
    let part = RaftPartition::bootstrap_member(ME, 0, engine.clone(), transport, log)
        .await
        .expect("boot member");
    (part, engine)
}

async fn stop((part, engine): (RaftPartition, DeepthiHandle)) {
    part.crash().await.expect("crash");
    drop(part);
    shutdown_engine(engine).await;
}

async fn leads_within(part: &RaftPartition, budget: Duration) -> bool {
    part.wait_for_self_leadership(budget)
        .await
        .expect("the core runs")
}

/// #5131: the member restarts after a first batch that ends before the
/// hand-off. What it knew about its leader must survive that.
async fn restarts_in_the_middle_of_the_copy(tag: &str, old: LogId, vote: Vote, commit: LogId) {
    let dir = unique_log_dir(tag);
    let member = durable_member(&dir).await;
    let first = vec![membership(old, &[ME])];
    append(&member.0, vote, None, first, Some(commit))
        .await
        .expect("the first batch");
    assert!(replays(&member.0).await);
    stop(member).await;
    let proves_hand_off = durable_sole_voter(&dir.join("raft"), ME).expect("readable");

    // Twice: a restart must not use the evidence up.
    stop(durable_member(&dir).await).await;
    let member = durable_member(&dir).await;
    let part = &member.0;
    assert!(
        !leads_within(part, QUIET).await,
        "it does not campaign beside its leader after a restart"
    );
    assert!(
        !proves_hand_off,
        "an unfinished copy does not prove a hand-off"
    );
    part.request_election_for_test();
    assert!(
        !leads_within(part, QUIET).await,
        "it does not lead when told to elect after a restart"
    );
    assert!(replays(part).await);

    let term = vote.leader_id.term;
    let last = log_id(term, LEADER, commit.index);
    let rest = (old.index + 1..last.index)
        .map(|index| membership(log_id(term, LEADER, index), &[ME, LEADER]))
        .chain([membership(last, &[LEADER])])
        .collect();
    append(part, vote, Some(old), rest, Some(last))
        .await
        .expect("the leader is not refused");
    assert_eq!(
        part.effective_voter_ids().await.expect("the core answers"),
        [LEADER]
    );
    assert!(!replays(part).await);
    assert!(
        part.raft.runtime_config().is_elect_enabled(),
        "the finished copy has its elections back"
    );
    stop(member).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_restart_keeps_a_membership_from_before_the_leader_old() {
    restarts_in_the_middle_of_the_copy(
        "5131-newer-leader",
        log_id(1, ME, 0),
        Vote::new_committed(3, LEADER),
        log_id(3, LEADER, 2),
    )
    .await;
}

/// The leader wrote the old membership itself, so only its commit position
/// tells that the copy is not finished.
#[tokio::test]
async fn a_restart_keeps_the_commit_position_the_copy_has_to_reach() {
    restarts_in_the_middle_of_the_copy(
        "5131-same-leader",
        log_id(1, LEADER, 0),
        Vote::new_committed(1, LEADER),
        log_id(1, LEADER, 2),
    )
    .await;
}

/// #5131, the other side: the hand-off came through, in two batches so that the
/// member was a copy in between, and the restart is after it.
#[tokio::test]
async fn the_target_of_a_completed_hand_off_still_elects_itself_after_a_restart() {
    let dir = unique_log_dir("5131-handed-over");
    // No elections, so the restarted member is not simply a former leader.
    TEST_DISABLE_ELECTIONS.with(|off| off.set(true));
    let member = durable_member(&dir).await;
    TEST_DISABLE_ELECTIONS.with(|off| off.set(false));
    let (vote, id) = (Vote::new_committed(3, LEADER), |index| {
        log_id(3, LEADER, index)
    });
    let old = log_id(1, ME, 0);
    let first = vec![membership(old, &[ME])];
    append(&member.0, vote, None, first, Some(id(3)))
        .await
        .expect("the first batch");
    assert!(replays(&member.0).await);
    let rest = vec![
        membership(id(1), &[LEADER]),
        membership(id(2), &[LEADER, ME]),
        membership(id(3), &[ME]),
    ];
    append(&member.0, vote, Some(old), rest, Some(id(3)))
        .await
        .expect("the hand-off");
    assert!(!replays(&member.0).await);
    stop(member).await;
    assert!(durable_sole_voter(&dir.join("raft"), ME).expect("readable"));

    let member = durable_member(&dir).await;
    assert!(
        leads_within(&member.0, BUDGET).await,
        "the new sole voter leads"
    );
    stop(member).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// #5131 with #4105: the saved vote of an unrelated leader is no evidence, so a
/// real sole voter that restarts with it leads its group again.
#[tokio::test]
async fn a_sole_voter_that_learned_a_higher_vote_leads_after_a_restart() {
    let dir = unique_log_dir("5131-higher-vote");
    let member = durable_member(&dir).await;
    member
        .0
        .initialize(BTreeMap::from([(ME, BasicNode::new("local"))]))
        .await
        .expect("form group");
    assert!(leads_within(&member.0, BUDGET).await);
    member.0.raft.runtime_config().elect(false);
    member
        .0
        .depose_for_test(LEADER)
        .await
        .expect("the higher vote is taken");
    stop(member).await;

    let member = durable_member(&dir).await;
    assert!(
        leads_within(&member.0, BUDGET).await,
        "it leads its own group again"
    );
    stop(member).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// #5131: a crash can keep only the first entries of a batch, so the evidence
/// has to hold for them, although the whole batch finishes the copy.
#[tokio::test]
async fn the_saved_evidence_covers_a_batch_that_is_cut_short() {
    let dir = unique_log_dir("5131-cut-batch");
    let member = durable_member(&dir).await;
    let (old, last) = (log_id(1, LEADER, 0), log_id(1, LEADER, 1));
    let batch = vec![membership(old, &[ME]), membership(last, &[LEADER])];
    let vote = Vote::new_committed(1, LEADER);
    append(&member.0, vote, None, batch, Some(last))
        .await
        .expect("the batch");
    stop(member).await;
    let saved = crate::raft_logstore::peek_copy_evidence(&dir.join("raft"))
        .expect("readable")
        .expect("saved");
    assert!(saved.is_unfinished_at(Some(old)));
    assert!(!saved.is_unfinished_at(Some(last)));
    let _ = std::fs::remove_dir_all(&dir);
}

/// #5131: nothing was taken from a leader whose entries do not fit the log.
#[tokio::test]
async fn a_refused_append_leaves_no_evidence() {
    let dir = unique_log_dir("5131-refused");
    let member = durable_member(&dir).await;
    let entry = membership(log_id(1, LEADER, 6), &[ME]);
    let (vote, prev) = (Vote::new_committed(1, LEADER), log_id(1, LEADER, 5));
    append(
        &member.0,
        vote,
        Some(prev),
        vec![entry],
        Some(log_id(1, LEADER, 9)),
    )
    .await
    .expect_err("the log does not hold the entry before it");
    stop(member).await;
    assert_eq!(
        crate::raft_logstore::peek_copy_evidence(&dir.join("raft")).expect("readable"),
        None
    );
    let _ = std::fs::remove_dir_all(&dir);
}
