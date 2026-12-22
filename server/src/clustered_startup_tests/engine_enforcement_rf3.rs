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
