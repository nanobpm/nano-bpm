//! #4156: a member whose log directory was lost, but not its engine journal,
//! resumes the journal's applied position on an empty log without a vote. Its
//! first election must not reuse the term it already applied entries of: the
//! new leader would give their log ids to other commands.

use super::log_gap::engine;
use super::*;

async fn boot_leader(engine: DeepthiHandle, dir: &Path) -> RaftPartition {
    let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
    let member = RaftPartition::bootstrap_member(0, 0, engine, transport, Some(dir.into()))
        .await
        .expect("boot");
    member
        .initialize(BTreeMap::from([(0, BasicNode::new("sole voter"))]))
        .await
        .expect("initialize");
    let raft = &member.raft;
    let leads = || raft.metrics().borrow_watched().current_leader == Some(0);
    assert!(wait_until(10_000, leads).await, "no leader");
    member
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_lost_its_log_leads_in_a_term_it_never_applied() {
    let engine = engine();
    let (old, new) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let member = boot_leader(engine.clone(), old.path()).await;
    member.propose(deploy_command(), 1).await.expect("propose");
    let applied = member
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .expect("applied");
    drop(member.retire().await.expect("retire"));

    let member = boot_leader(engine, new.path()).await;
    let term = member.raft.metrics().borrow_watched().current_term;
    assert!(
        term > applied.committed_leader_id().term,
        "term {term} was already used by {applied}"
    );
    drop(member.retire().await.expect("retire"));
}

#[test]
fn only_a_vote_older_than_the_applied_leader_is_replaced() {
    let covering = super::super::partition::vote_covering_applied;
    let applied = Some(LogId::new(crate::oraft::leader_id(3, 1), 7));
    assert_eq!(covering(None, None), None);
    assert_eq!(covering(Some(Vote::new(1, 0)), None), None);
    for older in [None, Some(Vote::new(2, 9)), Some(Vote::new(3, 0))] {
        assert_eq!(covering(older, applied), Some(Vote::new(3, 1)));
    }
    for kept in [Vote::new(3, 1), Vote::new_committed(3, 1), Vote::new(4, 0)] {
        assert_eq!(covering(Some(kept), applied), None);
    }
}
