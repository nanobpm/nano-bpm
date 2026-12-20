//! #3454 review: a synchronous `POST /messages/correlation` sent through a
//! gateway node that does NOT lead the target partition crosses a real peer
//! connection into Raft. The caller and the correlation-authorization flag
//! must survive that hop, so the target partition's leader authorizes the
//! correlation against the matched process, never by `MESSAGE:CREATE`.
//!
//! Three in-process nodes replicate every partition through Raft; node `p`
//! leads partition `p`. The gateway is node 1, so a message start
//! (partition 0) and a subscription whose instance and canonical
//! subscription both live on partition 0 are remote targets.

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::CallerClaims;
use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
use nanobpmn_engine_core::identity::{
    AuthorizationResourceType, AuthorizationSpec, IdentityCommand, OwnerType, PermissionType,
    ResourceMatcher,
};

use super::rf3_harness::{applied_barrier, await_agreed_leaders, leader_view, shutdown};
use super::*;

const START_MSG: &str = "authz-rf3-start";
const STARTER: &str = "authz-rf3-starter";
const CATCH_MSG: &str = "authz-rf3-catch";
const CATCHER: &str = "authz-rf3-catcher";
/// Bound on polling for replicated identity state to reach the deciding node.
const ROUNDS: usize = 200;

fn starter() -> ProcessDefinition {
    ProcessBuilder::new(STARTER)
        .message_start_event("ms", START_MSG)
        .service_task("work", "authz-rf3-work")
        .end_event("end")
        .connect("ms", "work")
        .connect("work", "end")
        .build()
        .expect("valid message-start process")
}

fn catcher() -> ProcessDefinition {
    ProcessBuilder::new(CATCHER)
        .start_event("s")
        .message_intermediate_catch_event("await", CATCH_MSG, "=key")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process")
}

async fn boot() -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        vec![starter(), catcher()],
        None,
        Node2Binary::Current,
    )
    .await;
    await_agreed_leaders(&[&n0, &n1, &n2]).await;
    applied_barrier(&[&n0, &n1, &n2]).await;
    for p in 0..3u64 {
        assert_eq!(leader_view(&n1, p), Some(p), "node {p} leads partition {p}");
    }
    (n0, n1, n2, handles)
}

async fn identity(node: &ServerImpl, command: IdentityCommand) {
    Box::pin(node.apply_identity_command(command))
        .await
        .expect("identity command applies");
}

async fn grant(
    node: &ServerImpl,
    resource_type: AuthorizationResourceType,
    resource: ResourceMatcher,
    permission: PermissionType,
) {
    identity(
        node,
        IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "alice".into(),
            resource_type,
            resource,
            permissions: [permission].into_iter().collect(),
        }),
    )
    .await;
}

/// Enforcement on, alice granted only `MESSAGE:CREATE` (issued through the
/// gateway, so the identity command itself is forwarded to partition 0).
async fn enforce(gateway: &ServerImpl) {
    identity(
        gateway,
        IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }),
    )
    .await;
    grant(
        gateway,
        AuthorizationResourceType::Message,
        ResourceMatcher::Any,
        PermissionType::Create,
    )
    .await;
}

async fn correlate(
    gateway: &ServerImpl,
    name: &str,
    key: Option<&str>,
) -> apis::message::CorrelateMessageResponse {
    let mut body = models::MessageCorrelationRequest::new(name.to_string());
    body.correlation_key = key.map(str::to_string);
    // Boxed: the handler's future is large enough to overflow the test
    // thread's stack when held inline beside the cluster's futures.
    Box::pin(caller_scope::scope(
        Some(CallerClaims::user("alice")),
        gateway.correlate_message_impl(&body),
    ))
    .await
    .expect("handler answers")
}

fn forbidden_for(resp: &apis::message::CorrelateMessageResponse, permission: &str) -> bool {
    matches!(resp, apis::message::CorrelateMessageResponse::Status403_Forbidden(p)
        if format!("{p:?}").contains(permission))
}

fn correlated(resp: &apis::message::CorrelateMessageResponse) -> bool {
    matches!(
        resp,
        apis::message::CorrelateMessageResponse::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(_)
    )
}

/// Polls `correlate` until `done` holds: identity state replicates
/// asynchronously to the gateway, so the first attempts may still see the
/// previous policy. Panics with the last answer after `ROUNDS`.
async fn correlate_until(
    gateway: &ServerImpl,
    name: &str,
    key: Option<&str>,
    what: &str,
    done: impl Fn(&apis::message::CorrelateMessageResponse) -> bool,
) {
    let mut last = None;
    for _ in 0..ROUNDS {
        let resp = correlate(gateway, name, key).await;
        if done(&resp) {
            return;
        }
        last = Some(resp);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{what}: last answer {last:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_remote_message_start_is_authorized_on_the_matched_process() {
    let (n0, n1, n2, handles) = boot().await;
    enforce(&n1).await;
    correlate_until(
        &n1,
        START_MSG,
        None,
        "MESSAGE:CREATE alone never authorizes a remote message start",
        |r| forbidden_for(r, "CREATE_PROCESS_INSTANCE"),
    )
    .await;
    grant(
        &n1,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id(STARTER.into()),
        PermissionType::CreateProcessInstance,
    )
    .await;
    correlate_until(
        &n1,
        START_MSG,
        None,
        "a grant on the matched process authorizes the remote message start",
        correlated,
    )
    .await;
    shutdown([&n0, &n1, &n2], handles).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_remote_subscription_is_authorized_on_the_matched_process() {
    let (n0, n1, n2, handles) = boot().await;
    // Instance and canonical subscription both on partition 0 (led by node
    // 0), so the correlation from gateway node 1 is remote and stays within
    // one partition (cross-partition process-scoped acceptance is deferred).
    let key = (0..)
        .map(|i| format!("authz-rf3-{i}"))
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 3) == 0)
        .expect("a key hashing to partition 0");
    let mut vars = std::collections::BTreeMap::new();
    vars.insert("key".to_string(), Value::Str(key.clone()));
    let RoutedApply::Applied(_) = n0
        .apply_routed_command(0, Command::create_instance_with(CATCHER, vars), None)
        .await
    else {
        panic!("the instance is created on partition 0's leader");
    };
    applied_barrier(&[&n0, &n1, &n2]).await;
    enforce(&n1).await;
    correlate_until(
        &n1,
        CATCH_MSG,
        Some(&key),
        "MESSAGE:CREATE alone never authorizes a remote subscription",
        |r| forbidden_for(r, "UPDATE_PROCESS_INSTANCE"),
    )
    .await;
    grant(
        &n1,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id(CATCHER.into()),
        PermissionType::UpdateProcessInstance,
    )
    .await;
    correlate_until(
        &n1,
        CATCH_MSG,
        Some(&key),
        "a grant on the matched process authorizes the remote subscription",
        correlated,
    )
    .await;
    shutdown([&n0, &n1, &n2], handles).await;
}
