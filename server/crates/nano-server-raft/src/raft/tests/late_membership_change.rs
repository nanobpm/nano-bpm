//! #4337, ADR 0076 section 3: a layout change names the membership entry it
//! replaces, and the Raft core compares it in the turn that appends the new one.
//! A request that arrives late therefore changes nothing.

use super::*;
use crate::raft_net::LocalCluster;

/// Member 0 leads alone, and 1 and 2 are booted but not members yet.
async fn sole_voter_and_two_empty_members() -> Vec<RaftPartition> {
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let part = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, part.raft.clone());
        parts.push(part);
    }
    let sole = BTreeMap::from([(0, BasicNode::new("local-0"))]);
    parts[0].initialize(sole).await.expect("form group");
    let leads = || parts[0].raft.metrics().borrow().current_leader == Some(0);
    assert!(wait_until(10_000, leads).await, "no leader");
    parts
}

async fn step(part: &RaftPartition, change: MembershipStep) -> LogId<NodeId> {
    let current = part.membership_entry().log_id.expect("a formed group");
    let done = part.change_membership_once(change, current).await;
    done.expect("the current entry is accepted")
}

async fn with_learners() -> Vec<RaftPartition> {
    let parts = sole_voter_and_two_empty_members().await;
    for id in [1, 2] {
        let node = BasicNode::new(format!("local-{id}"));
        step(&parts[0], MembershipStep::AddLearner(id, node)).await;
    }
    parts
}

async fn shut_down(parts: Vec<RaftPartition>) {
    for part in parts {
        part.raft.shutdown().await.ok();
    }
}

fn all() -> MembershipStep {
    MembershipStep::Voters(BTreeSet::from([0, 1, 2]))
}

/// `{0}` becomes `{0,1,2}` in one change of two entries, each its own request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_phase_of_a_voter_change_is_one_request() {
    let parts = with_learners().await;
    let joint = step(&parts[0], all()).await;
    let entry = parts[0].membership_entry();
    assert_eq!(entry.log_id, Some(joint));
    assert_eq!(
        entry.voters,
        [BTreeSet::from([0]), BTreeSet::from([0, 1, 2])]
    );
    step(&parts[0], all()).await;
    let entry = parts[0].membership_entry();
    assert_eq!(entry.voters, [BTreeSet::from([0, 1, 2])]);
    assert_eq!(entry.learners, BTreeSet::new());
    shut_down(parts).await;
}

/// The runner stops after the joint entry, a cancel settles the change back to
/// `{0}`, and then the runner's second request arrives. Comparing the members
/// would let it through: they are again what they were before the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_that_arrives_after_a_cancel_changes_nothing() {
    let parts = with_learners().await;
    let before = parts[0].membership_entry();
    let first = before.log_id.expect("a formed group");
    let joint = step(&parts[0], all()).await;

    let back = MembershipStep::Voters(BTreeSet::from([0]));
    while parts[0].membership_entry().voters != before.voters {
        step(&parts[0], back.clone()).await;
    }
    let settled = parts[0].membership_entry();
    assert_eq!(settled.learners, before.learners);

    for late in [first, joint] {
        assert_eq!(
            parts[0].change_membership_once(all(), late).await,
            Err(MembershipStepError::Moved)
        );
    }
    assert_eq!(parts[0].membership_entry(), settled);
    shut_down(parts).await;
}

/// A cancel of a step that changed nothing writes the same membership again, and
/// that alone closes the partition to the request still on its way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_unchanged_membership_is_a_newer_entry() {
    let parts = with_learners().await;
    let before = parts[0].membership_entry();
    let first = before.log_id.expect("a formed group");
    let closed = step(&parts[0], MembershipStep::Voters(BTreeSet::from([0]))).await;
    assert!(closed > first);
    assert_eq!(parts[0].membership_entry().voters, before.voters);
    assert_eq!(parts[0].membership_entry().learners, before.learners);
    assert_eq!(
        parts[0].change_membership_once(all(), first).await,
        Err(MembershipStepError::Moved)
    );
    shut_down(parts).await;
}

/// C4: a step is finished only by an entry that is committed. This one needs a
/// majority of three, and only the leader is up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_that_is_not_committed_is_not_a_result() {
    let parts = with_learners().await;
    let before = parts[0].committed_membership_entry().await;
    assert_eq!(before, Some(parts[0].membership_entry()));
    let current = parts[0].membership_entry().log_id.expect("a formed group");
    for part in &parts[1..] {
        part.raft.shutdown().await.ok();
    }
    let change = parts[0].change_membership_once(all(), current);
    let waited = tokio::time::timeout(std::time::Duration::from_secs(1), change).await;
    assert!(waited.is_err(), "no majority of the new voters is up");
    assert_eq!(parts[0].membership_entry().voters.len(), 2);
    assert_eq!(parts[0].committed_membership_entry().await, None);
    shut_down(parts).await;
}

/// Taking a learner back leaves the voters alone, and never removes a voter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_learner_can_be_removed() {
    let parts = with_learners().await;
    step(&parts[0], MembershipStep::RemoveLearner(2)).await;
    let entry = parts[0].membership_entry();
    assert_eq!(entry.voters, [BTreeSet::from([0])]);
    assert_eq!(entry.learners, BTreeSet::from([1]));
    let current = entry.log_id.expect("a formed group");
    let refused = parts[0].change_membership_once(MembershipStep::RemoveLearner(0), current);
    assert!(matches!(refused.await, Err(MembershipStepError::Other(_))));
    assert_eq!(parts[0].membership_entry(), entry);
    shut_down(parts).await;
}
