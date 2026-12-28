//! #4616: a gateway that cannot answer an instance read itself gets it from the
//! other survivor while the partition's owner is unreachable.

use std::sync::atomic::Ordering::SeqCst;

use apis::process_instance::GetProcessInstanceResponse;

use super::*;
use crate::replica_read::LegacyLeader;

/// Red without the peer probe in `forward_instance_get_with`, or when either
/// REST handler bypasses it: the gateway's own fence fails, so only the other
/// voter can answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gateway_serves_a_completed_instance_from_the_other_survivor() {
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_inner(false, false, None, None, vec![], None, Node2Binary::Current)
            .await;
    let nodes = [&n0, &n1, &n2];
    // Node 0 owns partition 0. Cut off, it never projects the instance, so the
    // survivors keep the ended row.
    rf3_transfer_leadership(nodes, 0, 2).await;
    rf3_harness::cut(nodes, 0).await;
    rf3_harness::await_agreed_leaders(&[&n1, &n2]).await;
    let leader = match rf3_harness::leader_view(&n1, 0) {
        Some(1) => &n1,
        _ => &n2,
    };
    let (events, persisted) = leader
        .propose_partition_command(
            nanobpmn_engine_core::compose_key(0, 0),
            Command::create_instance("auto"),
            false,
        )
        .await
        .expect("create through the leader");
    persisted.wait().await;
    let key = events
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("the instance was created");

    n1.owned_partitions_raft_fence_fault.store(true, SeqCst);
    assert!(
        n1.process_instance_from_replica(key, LegacyLeader::Excused)
            .await
            .is_none(),
        "the gateway cannot answer from its own replica"
    );
    // Through the REST handlers (#4706 review), so that a handler which stops
    // asking the other survivor fails here.
    match rf3_harness::settled_instance_read(&n1, key).await {
        GetProcessInstanceResponse::Status200_TheProcessInstanceIsSuccessfullyReturned(r) => {
            assert_eq!(r.process_instance_key.0, key.to_string());
            assert_eq!(r.state, models::ProcessInstanceStateEnum::Completed);
        }
        other => panic!("the other survivor answers the instance read, got {other:?}"),
    }
    use apis::process_instance::GetProcessInstanceCallHierarchyResponse as Hierarchy;
    let params = models::GetProcessInstanceCallHierarchyPathParams {
        process_instance_key: key.to_string(),
    };
    let hierarchy = rf3_harness::settle(
        async || {
            n1.get_process_instance_call_hierarchy_impl(&params)
                .await
                .expect("the call hierarchy answers")
        },
        |answer| {
            matches!(
                answer,
                Hierarchy::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
            )
        },
    )
    .await;
    match hierarchy {
        Hierarchy::Status200_TheCallHierarchyIsSuccessfullyReturned(chain) => {
            let keys: Vec<_> = chain
                .iter()
                .map(|e| e.process_instance_key.0.clone())
                .collect();
            assert_eq!(keys, [key.to_string()]);
        }
        other => panic!("the other survivor answers the call hierarchy, got {other:?}"),
    }
    // The same survivor must not authorize the projection-backed reads: only the
    // owner has their rows, so its outage is an error, not an empty `200`.
    let only =
        nanobpmn_engine_core::identity::read_scope::ReadScope::Only(["auto".to_string()].into());
    let readable = n1.instance_readable(&only, key).await;
    assert!(
        readable.is_err(),
        "the owner is down, so the read authorization is an error, got {readable:?}"
    );
    n1.owned_partitions_raft_fence_fault.store(false, SeqCst);
    parity_shutdown(nodes, serve).await;
}
