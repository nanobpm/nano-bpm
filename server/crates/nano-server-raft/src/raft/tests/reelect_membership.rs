//! #4891: a leader is asked to campaign again (as `release_outbound` and the
//! leadership hand-off do) and to remove a node before the votes are in. The
//! new term used to start replication to the removed node, which panicked the
//! partition's Raft core.

use openraft::ChangeMembers;

use super::*;
use crate::raft_net::LocalCluster;

const LEARNER: NodeId = 1;

#[tokio::test]
async fn removing_a_node_while_the_leader_campaigns_keeps_the_raft_core_alive() {
    let cluster = LocalCluster::default();
    let mut parts = Vec::new();
    for id in [0, LEARNER] {
        let part = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            Arc::new(cluster.clone()),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, part.raft.clone());
        parts.push(part);
    }
    let raft = &parts[0].raft;
    parts[0]
        .initialize(BTreeMap::from([(0, BasicNode::new("local-0"))]))
        .await
        .expect("form group");
    let leads_since = |term: u64| {
        let m = raft.metrics().borrow_watched().clone();
        m.current_leader == Some(0) && m.current_term >= term
    };
    assert!(wait_until(3_000, || leads_since(1)).await);
    raft.add_learner(LEARNER, BasicNode::new("local-1"), true)
        .await
        .expect("add learner");
    let term = raft.metrics().borrow_watched().current_term;

    // One poll queues both requests, and the core takes all queued requests
    // before the vote it grants itself, so the removal is always handled
    // while the election is pending.
    let remove = || raft.change_membership(ChangeMembers::RemoveNodes([LEARNER].into()), false);
    let trigger = raft.trigger();
    let (elected, removed) = tokio::join!(trigger.elect(), remove());
    elected.expect("queue the election");
    let refused = removed.expect_err("a campaigning node does not lead");
    assert!(
        refused.forward_to_leader::<BasicNode>().is_some(),
        "the caller can retry: {refused:?}"
    );

    assert!(
        wait_until(3_000, || leads_since(term + 1)).await,
        "node 0 leads the next term"
    );
    remove().await.expect("the retried removal commits");
    let members = raft.metrics().borrow_watched().membership_config.clone();
    assert_eq!(members.nodes().map(|(id, _)| *id).collect::<Vec<_>>(), [0]);
    for part in &parts {
        part.raft.shutdown().await.expect("the raft core is alive");
    }
}
