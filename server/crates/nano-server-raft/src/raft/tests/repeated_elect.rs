//! #5052: a leaderless sole voter is elected by a trigger that its caller
//! repeats until it leads. When saving a vote took longer than the time between
//! two triggers, every trigger replaced the candidate before its own vote was
//! counted. The term rose with each one, and the node led only after about a
//! thousand of them, when the raft core's message budget ran out.

use super::super::election::ElectionTrigger;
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
