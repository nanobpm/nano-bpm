//! #2585: a member modelling a release without a capability must never open
//! that capability's gate as a LEADER.
//!
//! A featureless (pre-#1661) or withholding (#2471) member sees only upgraded
//! peers, so a gate that checked only the OTHER members opened on the groups
//! it leads: its leader stamped the replicated envelope (for example the
//! `message-correlation-ack-v1` bit on an `InstallDeployment`). Every
//! upgraded follower then recorded that feature as required on receipt, and
//! the requirement is node-wide, so it refused its links to the legacy member
//! for EVERY partition: the legacy member stopped receiving partition 1's
//! AppendEntries and heartbeats, and kept calling elections.

use nano_falcon_protocol::cluster_join::{
    FEATURE_EVENT_GATEWAY_RUNTIME, FEATURE_MESSAGE_CORRELATION_ACK,
    FEATURE_MESSAGE_CORRELATION_ACK_V2, FEATURE_START_DISPATCH_ACK, FEATURE_TERMINAL_DEADLINES,
};

use super::rf3_harness::{applied_barrier, await_agreed_leaders, leader_view, node_id, shutdown};
use super::*;

/// Every envelope bit a leader stamps behind a capability gate.
const STAMPED: [&str; 5] = [
    FEATURE_MESSAGE_CORRELATION_ACK,
    FEATURE_EVENT_GATEWAY_RUNTIME,
    FEATURE_MESSAGE_CORRELATION_ACK_V2,
    FEATURE_START_DISPATCH_ACK,
    FEATURE_TERMINAL_DEADLINES,
];

/// A second `InstallDeployment` proposed by the featureless member while it
/// leads partition 2 (as the deployment-log reconciler does early in every
/// term) is replicated without stamping any capability, so no upgraded
/// member cuts the legacy one off and every replica stays caught up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn featureless_leader_never_stamps_a_capability_it_lacks() {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        // A legacy member answers no capability, so lenient completion must
        // not wait on the gate.
        Some(ActivationPolicy::Always),
        None,
        Vec::new(),
        None,
        Node2Binary::Featureless,
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    assert_eq!(leader_view(&n0, 2), Some(2), "node 2 leads partition 2");

    // Back-to-back installs of partition 0's deployment set, proposed by
    // the legacy leader of partition 2 now that every link is up.
    let events = n0
        .engine_handle_for(0)
        .expect("partition 0 replica")
        .with(|j| deployment_replication_events(j))
        .await;
    assert!(!events.is_empty(), "the boot deployment is carried");
    for _ in 0..2 {
        n2.propose_deployment_install_local(
            2,
            events.clone(),
            nanobpmn_engine_core::InstallStage::Publish,
            None,
        )
        .await
        .expect("the legacy leader installs into its own partition");
    }

    for n in [&n0, &n1] {
        for feature in STAMPED {
            assert!(
                !n.peers.requires_feature(feature),
                "node {} requires {feature} from a featureless member",
                node_id(n)
            );
        }
    }
    applied_barrier(&nodes).await;

    shutdown(nodes, handles).await;
}
