//! #5052: a leaderless sole voter is elected by a trigger that its caller
//! repeats until it leads. When saving a vote took longer than the time between
//! two triggers, every trigger replaced the candidate before its own vote was
//! counted. The term rose with each one, and the node led only after about a
//! thousand of them, when the raft core's message budget ran out.

use super::super::election::ElectionTrigger;
use super::super::replayed_vote::ReplayedVote;
use super::compacted_while_sending::{CompactingLogStore, Raft, boot};
use super::*;

async fn term_after_elect(raft: &Raft, elections: &ElectionTrigger) -> u64 {
    let before = raft.metrics().borrow_watched().current_term;
    // The trigger before this one may still be on its way.
    assert!(wait_until(10_000, || elections.trigger()).await, "stuck");
    let raised = || raft.metrics().borrow_watched().current_term > before;
    assert!(wait_until(10_000, raised).await, "no new election");
    raft.metrics().borrow_watched().current_term
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trigger_during_every_vote_save_does_not_restart_the_election() {
    let store = CompactingLogStore::default();
    let elect_during_vote_save = store.elect_during_vote_save.clone();
    let raft = boot(0, 300, store, Arc::new(NullTransport)).await;
    raft.runtime_config().elect(false);
    let nodes = BTreeMap::from([(0, BasicNode::new("sole voter"))]);
    raft.initialize(nodes).await.expect("initialize");
    let leads = || raft.metrics().borrow_watched().current_leader == Some(0);
    assert!(wait_until(10_000, leads).await, "no leader");

    // Another node's higher vote takes the leadership away.
    let term = raft.metrics().borrow_watched().current_term + 1;
    let ahead = LogId::new(crate::oraft::leader_id(term, 1), 1_000);
    let deposed = || raft.metrics().borrow_watched().current_leader.is_none();
    let mut vote = openraft::raft::VoteRequest::new(Vote::new(term, 1), Some(ahead));
    // A sole voter's lease never runs out, so the vote has to say that this
    // leader hands over to it.
    vote.leadership_transfer_from = Some(raft.metrics().borrow_watched().vote);
    raft.vote(vote).await.expect("vote");
    assert!(wait_until(10_000, deposed).await, "still leads");

    let elections = ElectionTrigger::new(raft.clone());
    assert!(elect_during_vote_save.set(elections.clone()).is_ok());
    assert!(elections.trigger());
    assert!(
        wait_until(10_000, leads).await,
        "the election never ends: {:?}",
        raft.metrics().borrow_watched()
    );
    assert_eq!(raft.metrics().borrow_watched().current_term, term + 1);
    raft.shutdown().await.expect("shutdown");
}

/// Once its own vote is counted, a candidate whose peers do not answer can
/// still be told to try again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_candidate_without_a_quorum_can_be_triggered_again() {
    let raft = boot(0, 300, Default::default(), Arc::new(NullTransport)).await;
    raft.runtime_config().elect(false);
    let nodes = BTreeMap::from([(0, BasicNode::new("me")), (1, BasicNode::new("silent"))]);
    raft.initialize(nodes).await.expect("initialize");
    let elections = ElectionTrigger::new(raft.clone());
    let first = term_after_elect(&raft, &elections).await;
    let second = term_after_elect(&raft, &elections).await;
    assert!(second > first);
    raft.shutdown().await.expect("shutdown");
}

async fn vote_of(raft: &Raft) -> Vote {
    let vote = raft.with_raft_state(|s| *s.vote_ref()).await;
    vote.expect("a running member")
}

/// #5282: an ordinary election that runs, or has just succeeded, is not
/// restarted in a higher term.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_conditional_campaign_does_not_restart_an_ordinary_election() {
    let raft = boot(0, 300, Default::default(), Arc::new(NullTransport)).await;
    raft.runtime_config().elect(false);
    let nodes = BTreeMap::from([(0, BasicNode::new("me")), (1, BasicNode::new("silent"))]);
    raft.initialize(nodes).await.expect("initialize");
    let elections = ElectionTrigger::new(raft.clone());
    term_after_elect(&raft, &elections).await;
    let candidate = vote_of(&raft).await;
    let campaigned = elections.campaign_if_vote_is(candidate).await;
    assert!(!campaigned.expect("a running member"), "it restarted");
    assert_eq!(vote_of(&raft).await, candidate);
    raft.shutdown().await.expect("shutdown");
}

/// #5282: a vote can be counted after the look at the state and before the
/// election command. The core then leads and must ignore the command.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_core_ignores_an_election_command_once_it_leads() {
    let raft = boot(0, 300, Default::default(), Arc::new(NullTransport)).await;
    let nodes = BTreeMap::from([(0, BasicNode::new("sole voter"))]);
    raft.initialize(nodes).await.expect("initialize");
    let leads = || raft.metrics().borrow_watched().current_leader == Some(0);
    assert!(wait_until(10_000, leads).await, "no leader");
    let leader = vote_of(&raft).await;
    raft.trigger().elect(false).await.expect("queue");
    assert_eq!(vote_of(&raft).await, leader);
    raft.shutdown().await.expect("shutdown");
}

/// #5282: an append whose caller went away goes on under the copying lock alone,
/// without the vote gate. The vote it brings must still stop the campaign.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_that_outlives_its_caller_stops_the_campaign() {
    let raft = boot(0, 300, Default::default(), Arc::new(NullTransport)).await;
    raft.runtime_config().elect(false);
    let nodes = BTreeMap::from([(0, BasicNode::new("me")), (1, BasicNode::new("other"))]);
    raft.initialize(nodes).await.expect("initialize");
    let before = vote_of(&raft).await;
    let successor = Vote::new_committed(before.leader_id.term + 1, 1);

    let (locked, is_locked) = tokio::sync::oneshot::channel();
    let (finish, finishes) = tokio::sync::oneshot::channel::<()>();
    let append = tokio::spawn({
        let raft = raft.clone();
        async move {
            let heartbeat = openraft::raft::AppendEntriesRequest {
                vote: successor,
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: None,
            };
            let append = async {
                locked.send(()).expect("the test waits");
                finishes.await?;
                raft.append_entries(heartbeat).await?.expect("accepted");
                Ok(false)
            };
            let copying = ReplayedVote::of(&raft);
            copying.elect_unless_replaying(&raft, append).await
        }
    });
    is_locked.await.expect("the append runs");

    let elections = ElectionTrigger::new(raft.clone());
    let campaign = elections.campaign_if_vote_is(before);
    tokio::pin!(campaign);
    // Long enough for a look at the vote that does not wait for the append.
    let waits = tokio::time::timeout(std::time::Duration::from_millis(300), &mut campaign);
    assert!(waits.await.is_err(), "it did not wait for the append");
    finish.send(()).expect("the append waits");
    assert!(!campaign.await.expect("a running member"), "it campaigned");
    append.await.expect("join").expect("append");
    assert_eq!(vote_of(&raft).await, successor);
    raft.shutdown().await.expect("shutdown");
}
