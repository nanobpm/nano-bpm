//! #5052: a leaderless sole voter is elected by a trigger that its caller
//! repeats until it leads. When saving a vote took longer than the time between
//! two triggers, every trigger replaced the candidate before its own vote was
//! counted. The term rose with each one, and the node led only after about a
//! thousand of them, when the raft core's message budget ran out.

use super::compacted_while_sending::{CompactingLogStore, Raft, boot};
use super::*;

async fn term_after_elect(raft: &Raft) -> u64 {
    let before = raft.metrics().borrow_watched().current_term;
    raft.trigger().elect(false).await.expect("trigger election");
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
    let vote = openraft::raft::VoteRequest::new(Vote::new(term, 1), Some(ahead));
    let lease_over = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !deposed() {
        assert!(std::time::Instant::now() < lease_over, "still leads");
        raft.vote(vote.clone()).await.expect("vote");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    assert!(elect_during_vote_save.set(raft.clone()).is_ok());
    raft.trigger().elect(false).await.expect("trigger election");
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
    let first = term_after_elect(&raft).await;
    let second = term_after_elect(&raft).await;
    assert!(second > first);
    raft.shutdown().await.expect("shutdown");
}
