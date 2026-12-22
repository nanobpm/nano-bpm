//! #4061: snapshot catch-up of the `subscription-process-id-v1` latch in a
//! mixed-version RF=3 cluster.
//!
//! A leader whose partition latched subscription process ids requires
//! `subscription-process-id-v1` from its recovered state
//! (`required_cluster_features`). A member modelling the previous release
//! (it withholds exactly that capability) whose log is behind the leader's
//! purged prefix can only catch up by snapshot install. It must be REFUSED,
//! never silently handed a snapshot whose subscription process ids its
//! binary would drop. Once it advertises the capability (it upgraded), the
//! same snapshot installs and carries the latch.

use nano_falcon_protocol::cluster_join::FEATURE_SUBSCRIPTION_PROCESS_ID as SPI;

use super::rf3_harness::{applied_barrier, await_agreed_leaders, leader_view, shutdown};
use super::*;

/// The rebuilt p0 member's installed snapshot index on `node`, if any.
fn installed_snapshot(node: &ServerImpl) -> Option<u64> {
    node.raft_registry().get(0).and_then(|part| {
        part.raft
            .metrics()
            .borrow_watched()
            .snapshot
            .map(|s| s.index)
    })
}

async fn latched(node: &ServerImpl) -> bool {
    node.engine_handle_for(0)
        .expect("p0 replica")
        .with(|j| j.state().subscription_process_id_latched)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_lacking_subscription_process_id_is_refused_a_latched_snapshot() {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        true,
        // A withholding member keeps the cluster-wide gates closed, so
        // lenient completion must not wait on them.
        Some(ActivationPolicy::Always),
        None,
        Vec::new(),
        None,
        Node2Binary::Withholding(&[SPI]),
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    assert_eq!(leader_view(&n0, 0), Some(0), "node 0 leads partition 0");
    assert!(!n0.peers.requires_feature(SPI), "precondition: not latched");

    // The leader's partition latched subscription process ids (as a
    // snapshot from a #3595 / latched binary would carry it).
    n0.engine_handle_for(0)
        .expect("p0 leader engine")
        .with(|j| {
            let mut snap = j.engine_snapshot();
            snap.state.subscription_process_id_latched = true;
            j.restore_engine_from_snapshot(snap)
        })
        .await
        .expect("latch the leader's state");
    assert_eq!(
        n0.required_cluster_features()
            .await
            .map(|f| f.contains(&SPI)),
        Some(true),
        "the latched state requires subscription-process-id-v1"
    );
    assert!(n0.peers.requires_feature(SPI), "outbound dials require it");

    // Snapshot partition 0 on the leader and purge the log it covers, so a
    // fresh member can only catch up by installing that snapshot.
    let leader = n0.raft_registry().get(0).expect("node 0 hosts p0");
    let applied = leader
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .map(|l| l.index)
        .expect("p0 applied");
    leader
        .raft
        .trigger()
        .snapshot()
        .await
        .expect("trigger snapshot");
    let snap = leader
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .metrics(
            |m| m.snapshot.is_some_and(|s| s.index >= applied),
            "leader snapshot covers the applied log",
        )
        .await
        .expect("leader builds its snapshot")
        .snapshot
        .expect("snapshot present")
        .index;
    leader
        .raft
        .trigger()
        .purge_log(snap)
        .await
        .expect("trigger purge");
    leader
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .metrics(
            |m| m.purged.is_some_and(|l| l.index >= snap),
            "leader purges its log up to the snapshot",
        )
        .await
        .expect("leader purges the snapshotted prefix");

    // Rebuild node 2's p0 member as an EMPTY receiver.
    n2.raft_registry()
        .get(0)
        .expect("node 2 replicates p0")
        .raft
        .shutdown()
        .await
        .ok();
    n2.raft_replicas
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&0);
    assert!(
        n2.recover_shutdown_partition(0).await,
        "node 2 rebuilds its p0 member as a fresh receiver"
    );

    // Refused: across many heartbeat intervals the legacy member never
    // installs the latched snapshot (nor any snapshot with the ids stripped).
    for _ in 0..150 {
        assert!(
            installed_snapshot(&n2).is_none_or(|i| i < snap),
            "a member lacking {SPI} installed the latched snapshot"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        !latched(&n2).await,
        "the legacy member holds no latched state"
    );
    assert!(
        installed_snapshot(&n2).is_none_or(|i| i < snap),
        "a member lacking {SPI} installed the latched snapshot"
    );

    // Positive control: the member upgrades (advertises the capability) and
    // re-handshakes, so the same snapshot now installs, latch included —
    // the refusal above was the capability gate, not a broken install path.
    n2.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    for (i, n) in nodes.iter().enumerate() {
        for peer in 0..3u32 {
            if peer as usize != i {
                n.peers.fail_node(peer).await;
                n.peers.heal_node(peer).await;
            }
        }
    }
    n2.raft_registry()
        .get(0)
        .expect("rebuilt p0 member")
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .metrics(
            |m| m.snapshot.is_some_and(|s| s.index >= snap),
            "the upgraded member installs the leader's snapshot",
        )
        .await
        .expect("the upgraded member catches up by snapshot install");
    assert!(
        latched(&n2).await,
        "the installed snapshot carries the subscription process id latch"
    );
    // The installer re-derives its requirements once the InstallSnapshot
    // RPC returns (after the metrics above publish), so poll briefly.
    let mut required = false;
    for _ in 0..250 {
        if n2.peers.requires_feature(SPI) {
            required = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        required,
        "the installer now requires {SPI} from its own peers"
    );

    shutdown(nodes, handles).await;
}
