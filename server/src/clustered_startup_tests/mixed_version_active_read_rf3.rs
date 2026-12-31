//! #4503: ACTIVE by-key reads while a release before v0.25 (no
//! `raft-read-index-v1`) is still in the cluster.
//!
//! A caught-up member confirms an ACTIVE row through a read index from the
//! partition's leader (#4502). A leader without the capability can never give
//! one, so only then the member serves the row without it; when the leader
//! has the capability, a fence that fails still answers 503.

use std::sync::atomic::Ordering::SeqCst;

use nano_falcon_protocol::cluster_join::{FEATURE_FENCED_INSTANCE_READ, FEATURE_RAFT_READ_INDEX};

use super::*;
use crate::falcon::ReadKind;
use crate::replica_read::LegacyLeader;

fn waiting() -> ProcessDefinition {
    ProcessBuilder::new("waiting")
        .start_event("s")
        .user_task("wait")
        .end_event("e")
        .connect("s", "wait")
        .connect("wait", "e")
        .build()
        .expect("valid process")
}

/// Creates a `waiting` instance on partition `p` through its `leader`.
async fn create(leader: &ServerImpl, p: u64) -> u64 {
    let (events, persisted) = leader
        .propose_partition_command(
            nanobpmn_engine_core::compose_key(p, 0),
            Command::create_instance("waiting"),
            false,
        )
        .await
        .expect("create through the leader");
    persisted.wait().await;
    events
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("the instance was created")
}

/// Both read paths of `node` for `key`: the replica fallback (row served?)
/// and the owner check behind `GetByKey`.
async fn served(node: &ServerImpl, key: u64) -> (bool, bool) {
    (
        node.process_instance_from_replica(key, LegacyLeader::Excused)
            .await
            .is_some(),
        node.owner_row_current(key, ProcessInstanceState::Active)
            .await,
    )
}

/// Waits until `node`'s own engine runs `key` and its Raft member counts as
/// caught up. The engine alone is not enough: Raft publishes `last_applied`
/// after the engine applied the entry, and until the member has latched its
/// catch-up on that, every ACTIVE read is refused.
async fn applied(node: &ServerImpl, key: u64) {
    let part = node
        .raft_registry()
        .get(nanobpmn_engine_core::partition_of(key))
        .expect("the node hosts the partition");
    for _ in 0..1500 {
        if matches!(
            node.process_instance_lookup_from_replica(key).await,
            Ok(Some(_))
        ) && !part.awaiting_leader_state()
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("instance {key} never applied on a caught-up member");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_reads_skip_the_fence_only_for_a_leader_without_read_index() {
    let (n0, n1, n2, serve) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        vec![waiting()],
        None,
        Node2Binary::Withholding(&[FEATURE_RAFT_READ_INDEX]),
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    // The previous-release node 2 leads partition 0, which node 0 owns.
    rf3_transfer_leadership(nodes, 0, 2).await;
    let old_led = create(&n2, 0).await;
    applied(&n0, old_led).await;

    // Capability missing: served, on both paths.
    let err = n0
        .partition_raft_fence(0, true, DELETE_HISTORY_PROJECTION_TIMEOUT)
        .await
        .expect_err("the old leader gives no read index");
    let replica_read::ReadFenceError::LeaderPredatesReadIndex { led, .. } = err else {
        panic!("{err:?}");
    };
    assert_eq!(led.leader, 2);
    assert_eq!(served(&n0, old_led).await, (true, true));
    let mut owner = (0, None);
    for _ in 0..1500 {
        owner = n0
            .read_by_key_owner(ReadKind::ProcessInstance, old_led)
            .await;
        if owner.0 == 200 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(owner.0, 200, "the owner serves its projected ACTIVE row");
    // #4706 review: a survivor asked in the owner's place advertises a fenced
    // answer, so the exception never reaches a peer. It answers 503 although
    // its own engine runs the instance.
    applied(&n1, old_led).await;
    assert_eq!(
        n1.read_by_key_owner(ReadKind::ProcessInstance, old_led)
            .await,
        (503, None),
        "no peer answer without a leader-confirmed position"
    );
    // Other callers of the fence still fail closed on the old leader.
    assert_eq!(
        n0.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT)
            .await
            .expect_err("history deletion needs the read index")
            .0,
        503
    );

    // #4706 review: node 0 is down for survivor 1, and the old leader 2 cannot
    // answer in its place. The direct get keeps the exception. A hierarchy hop
    // does not, since the row's process authorizes the whole chain. The
    // authorization of the projection-backed reads asks only the owner.
    *n2.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner()) =
        vec![FEATURE_RAFT_READ_INDEX, FEATURE_FENCED_INSTANCE_READ];
    n1.peers.drop_link(2).await;
    n1.peers.fail_node(0).await;
    let forward = async |legacy| {
        n1.forward_instance_get_with(0, old_led, &mut Default::default(), legacy)
            .await
            .0
    };
    assert_eq!(n1.forward_instance_get(0, old_led).await.0, 200);
    assert_eq!(forward(LegacyLeader::Refused).await, 503);
    let hierarchy = n1
        .get_process_instance_call_hierarchy_impl(
            &models::GetProcessInstanceCallHierarchyPathParams {
                process_instance_key: old_led.to_string(),
            },
        )
        .await;
    use apis::process_instance::GetProcessInstanceCallHierarchyResponse as Hierarchy;
    assert!(
        matches!(
            hierarchy,
            Ok(Hierarchy::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_))
        ),
        "no chain from an unconfirmed row: {hierarchy:?}"
    );
    let only =
        nanobpmn_engine_core::identity::read_scope::ReadScope::Only(["waiting".to_string()].into());
    assert!(
        n1.instance_readable(&only, old_led).await.is_err(),
        "an outage is an error, never an empty projection-backed answer"
    );
    n1.peers.heal_node(0).await;

    // Any other fence failure is not excused by the old leader.
    n0.owned_partitions_raft_fence_fault.store(true, SeqCst);
    assert_eq!(served(&n0, old_led).await, (false, false));
    n0.owned_partitions_raft_fence_fault.store(false, SeqCst);

    // Capability present (node 1 leads): the fence decides.
    let member = n0.raft_registry().get(0).expect("node 0 hosts partition 0");
    assert!(
        n0.fenced_member_confirms_row(0, &member, old_led, ProcessInstanceState::Active, Some(led))
            .await,
        "the old leader still leads"
    );
    rf3_transfer_leadership(nodes, 0, 1).await;
    // The exception was granted under node 2, and leadership moved before the
    // engine answered: it no longer holds, whoever leads now.
    assert!(
        !n0.fenced_member_confirms_row(
            0,
            &member,
            old_led,
            ProcessInstanceState::Active,
            Some(led)
        )
        .await,
        "an exception granted under a former leader serves nothing"
    );
    let new_led = create(&n1, 0).await;
    applied(&n0, new_led).await;
    assert_eq!(
        rf3_harness::settle(
            async || served(&n0, new_led).await,
            |served| *served != (true, true),
        )
        .await,
        (true, true)
    );
    for key in [old_led, new_led] {
        let answer = rf3_harness::settle(
            async || n1.read_by_key_owner(ReadKind::ProcessInstance, key).await,
            |(status, _)| *status == 503,
        )
        .await;
        assert_eq!(
            answer.0, 200,
            "a confirmed position lets the survivor answer a peer"
        );
    }
    // Its apply is held behind the leader's confirmed index.
    n0.owned_partitions_raft_fence_read_index_lead
        .store(1_000_000, SeqCst);
    assert_eq!(served(&n0, new_led).await, (false, false));
    assert_eq!(
        n0.read_by_key_owner(ReadKind::ProcessInstance, new_led)
            .await,
        (503, None)
    );

    // Same for a member left without a live leader after the exception was
    // granted: its stopped group vouches for nobody.
    let lineage = n0.local_read_lineage(&member, 0);
    let led = replica_read::LedLineage { leader: 1, lineage };
    assert!(
        n0.fenced_member_confirms_row(0, &member, new_led, ProcessInstanceState::Active, Some(led))
            .await
    );
    member.raft.shutdown().await.expect("stop the member");
    assert!(
        !n0.fenced_member_confirms_row(
            0,
            &member,
            new_led,
            ProcessInstanceState::Active,
            Some(led)
        )
        .await,
        "an exception without a live leader serves nothing"
    );
    parity_shutdown(nodes, serve).await;
}
