//! #4312 review: the leader-durable lineage gate (#4684) resumes an owned
//! partition whose log predates the deploy-through-Raft-log marker. The legacy
//! cutover (#2241) builds that core with outbound replication held, so the
//! gate must publish it the way boot does: replicating, or suspended when a
//! peer's adoption is pending.

use super::*;
use crate::self_promotion_server::LineageView;

/// Voter 1 after a restart, before the gate decides `p`: an unmarked legacy
/// log of `p`, whose persisted leader is voter 1 and whose membership names
/// voter 2 as a learner, is on record.
async fn restarted_owner_with_a_legacy_log(node: &ServerImpl, root: &std::path::Path) -> u64 {
    let p = node.engine.topology().local_partitions()[0];
    set_promotion_root(node, root);
    let dir = node.raft_member_dir(p).expect("member dir");
    write_leader_log_with_learner(1, p, &dir, false, Some(2)).await;
    assert!(
        !crate::deploy_raft_log_marker(&dir).exists(),
        "precondition: a legacy log"
    );
    node.read_lineages_at_boot(|_| false).await;
    node.settle_lineage_peers();
    assert!(node.lineage_held(p), "the gate decides");
    p
}

/// The restored sole voter leads again, and what it acknowledges reaches its
/// learner. Red before the fix: the gate published the core still held, so the
/// write committed and no RPC ever left the node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gated_legacy_log_replicates_to_its_learner_after_a_restart() {
    let (nodes, _peers, handles) = serve_observer_cluster(ReplicationMode::LeaderDurable).await;
    let (node, follower) = (&nodes[1], &nodes[2]);
    let root = tempfile::tempdir().expect("tempdir");
    let p = restarted_owner_with_a_legacy_log(node, root.path()).await;
    let engine = follower.replica_engine_for(p).await.expect("engine");
    let transport = follower.raft_transport();
    let learner = crate::raft::RaftPartition::bootstrap_receiver_healing(2, p, engine, transport)
        .await
        .expect("receiver");
    follower.install_member(Arc::new(learner));

    let view = node
        .engine
        .topology()
        .replicas_of(p)
        .into_iter()
        .filter(|n| *n != 1)
        .fold(LineageView::default(), |view, n| {
            view.with_report(
                n,
                serde_json::json!({ "partitions": { p.to_string(): {
                    "leads": false,
                    "history": { "epoch": 0, "term": 0, "entries": 0 },
                }}}),
            )
        });
    node.resolve_lineage(p, &view).await;
    assert!(!node.lineage_held(p), "the gate let node 1 lead");
    let leader = node.raft_registry().get(p).expect("resumed");
    let leads = leader.wait_for_self_leadership(std::time::Duration::from_secs(30));
    assert!(leads.await.expect("the raft core runs"), "leads");
    leader
        .propose(deploy_cmd("after-the-restart"), 1_000)
        .await
        .expect("the sole voter commits");
    let written = leader.raft.metrics().borrow_watched().last_log_index;
    assert!(written.is_some());
    follower
        .raft_registry()
        .get(p)
        .expect("learner")
        .raft
        .wait(Some(std::time::Duration::from_secs(20)))
        .applied_index_at_least(written, "the acknowledged write reaches the learner")
        .await
        .expect("replicated");
    shutdown_cluster(&nodes, handles).await;
}

/// A promotion announced after the gate's own check, while it builds the core,
/// suspends that core. The node neither reports itself as leading nor takes the
/// partition over (`Ok(false)`), and stays able to adopt the announced lineage.
/// Red before the fix: the abandoned log was served by a running leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gated_legacy_log_never_leads_into_a_pending_adoption() {
    let mut node = unbooted_voter();
    node.replication_mode = ReplicationMode::LeaderDurable;
    let root = tempfile::tempdir().expect("tempdir");
    let p = restarted_owner_with_a_legacy_log(&node, root.path()).await;
    mark_adoption_pending(&node, p);

    let hosted = node.host_local_copy_for_test(p).await;
    assert!(
        hosted
            .as_ref()
            .is_err_and(|e| e.to_string().contains("not recorded yet")),
        "{hosted:?}"
    );
    assert_old_core_is_inert(&node, p).await;
    let core = node.raft_registry().get(p).expect("registered");
    assert!(!core.outbound_released());
    assert!(!crate::promoted_lineage_server::is_live_sole_voter(
        &core, 1
    ));

    assert!(
        node.handle_promotion(p, 99, u64::from(OBSERVER)).await,
        "the re-announcement is adopted"
    );
    let receiver = node.raft_registry().get(p).expect("receiver");
    assert!(!receiver.is_suspended() && !receiver.is_shutdown());
    shutdown_cluster(std::slice::from_ref(&node), Vec::new()).await;
}
