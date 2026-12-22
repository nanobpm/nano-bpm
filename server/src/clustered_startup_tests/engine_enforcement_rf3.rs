//! #4083: the engine enforcement setting reconciled on a three-node Raft
//! cluster, then enforced after a partition 0 leader change.

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::CallerClaims;
use nanobpmn_engine_core::identity::{
    AuthorizationResourceType, AuthorizationSpec, IdentityCommand, OwnerType, PermissionType,
    ResourceMatcher,
};

use super::rf3_harness::{applied_barrier, await_agreed_leaders, leader_view, shutdown};
use super::*;
use crate::engine_enforcement::Step;

fn spec(
    owner: &str,
    resource_type: AuthorizationResourceType,
    perms: &[PermissionType],
) -> IdentityCommand {
    IdentityCommand::CreateAuthorization(AuthorizationSpec {
        owner_type: OwnerType::User,
        owner_id: owner.into(),
        resource_type,
        resource: ResourceMatcher::Any,
        permissions: perms.iter().copied().collect(),
    })
}

async fn write_as(gateway: &ServerImpl, user: &str, n: usize) -> Result<Arc<Vec<Event>>, Refusal> {
    Box::pin(caller_scope::scope(
        Some(CallerClaims::user(user)),
        gateway.apply_identity_command(spec(
            &format!("granted-{user}-{n}"),
            AuthorizationResourceType::Message,
            &[PermissionType::Create],
        )),
    ))
    .await
}

async fn reconcile(node: &ServerImpl, desired: bool) -> Result<Step, (bool, String)> {
    Box::pin(node.reconcile_engine_enforcement_once(desired)).await
}

async fn assert_enforced(nodes: [&ServerImpl; 3], gateway: &ServerImpl, n: usize) {
    applied_barrier(&nodes).await;
    let ok = write_as(gateway, "root", n).await;
    assert!(ok.is_ok(), "an authorized write commits: {ok:?}");
    match write_as(gateway, "bob", n).await {
        Err((403, detail, _)) => assert!(detail.contains("Insufficient permissions"), "{detail}"),
        other => panic!("an unauthorized write is rejected: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_engine_enforcement_setting_enables_and_survives_a_leader_change() {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        Vec::new(),
        None,
        Node2Binary::Current,
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    assert_eq!(leader_view(&n1, 0), Some(0), "node 0 leads partition 0");

    assert_eq!(reconcile(&n0, true).await, Ok(Step::NoAdministrator));
    Box::pin(n1.apply_identity_command(spec(
        "root",
        AuthorizationResourceType::Authorization,
        AuthorizationResourceType::Authorization.supported(),
    )))
    .await
    .expect("administrator grant applies");
    applied_barrier(&nodes).await;
    assert!(matches!(reconcile(&n0, true).await, Ok(Step::Enable(_))));
    assert_enforced(nodes, &n1, 0).await;

    // A new partition 0 leader sees the committed policy: nothing to do, and
    // switching it off is reported, never applied.
    rf3_transfer_leadership(nodes, 0, 1).await;
    applied_barrier(&nodes).await;
    assert_eq!(reconcile(&n1, true).await, Ok(Step::Satisfied));
    assert_eq!(reconcile(&n1, false).await, Ok(Step::CannotDisable));
    assert_enforced(nodes, &n2, 1).await;

    shutdown(nodes, handles).await;
}

/// Polls until `node` sees enforcement in force on every partition it hosts
/// (the policy reaches partitions other than 0 through the identity copies).
async fn await_effective(node: &ServerImpl) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !node.refresh_engine_enforcement_effective().await {
        assert!(
            std::time::Instant::now() < deadline,
            "enforcement never took effect on every hosted partition"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// #4092: strict mode on every node of a three-node cluster started with no
/// administrator holds ordinary client writes (REST and Falcon) everywhere,
/// still admits identity set-up, and resumes once an administrator exists
/// and the policy is in force on each node's partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_strict_mode_holds_writes_until_enforcement_is_in_force() {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        Vec::new(),
        None,
        Node2Binary::Current,
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    for node in nodes {
        node.engine_enforcement
            .configure(crate::engine_enforcement::Setting {
                desired: Some(true),
                strict: true,
            });
    }
    let publish: nano_falcon_protocol::ClientFrame = serde_json::from_value(serde_json::json!({
        "type": "publishMessage", "corr": 1, "name": "go", "correlationKey": "k"
    }))
    .expect("a publish frame");

    let leader = nodes
        .into_iter()
        .find(|n| n.writes_partition0())
        .expect("a partition 0 writer");
    assert_eq!(reconcile(leader, true).await, Ok(Step::NoAdministrator));
    for node in nodes {
        assert!(!node.refresh_engine_enforcement_effective().await);
        assert!(!crate::falcon::strict_admits(node, &publish));
    }

    // Identity set-up is not held back: an administrator is created through
    // a follower, then the writer enables the policy.
    Box::pin(n1.apply_identity_command(spec(
        "root",
        AuthorizationResourceType::Authorization,
        AuthorizationResourceType::Authorization.supported(),
    )))
    .await
    .expect("administrator grant applies");
    applied_barrier(&nodes).await;
    assert!(matches!(reconcile(leader, true).await, Ok(Step::Enable(_))));
    applied_barrier(&nodes).await;
    for node in nodes {
        await_effective(node).await;
        assert!(crate::falcon::strict_admits(node, &publish));
    }
    assert_enforced(nodes, &n2, 0).await;

    shutdown(nodes, handles).await;
}
