//! #4083: the engine enforcement setting reconciled on a single node.

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::CallerClaims;
use nanobpmn_engine_core::identity::{
    AuthorizationResourceType, AuthorizationSpec, IdentityCommand, OwnerType, PermissionType,
    ResourceMatcher,
};

use super::engine_enforcement::Step;
use super::*;

async fn grant(
    server: &ServerImpl,
    user: &str,
    resource_type: AuthorizationResourceType,
    permissions: &[PermissionType],
) {
    Box::pin(
        server.apply_identity_command(IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: user.into(),
            resource_type,
            resource: ResourceMatcher::Any,
            permissions: permissions.iter().copied().collect(),
        })),
    )
    .await
    .expect("grant applies");
}

async fn reconcile(server: &ServerImpl, desired: bool) -> Result<Step, (bool, String)> {
    Box::pin(server.reconcile_engine_enforcement_once(desired)).await
}

async fn create_authorization_as(
    server: &ServerImpl,
    user: &str,
) -> Result<Arc<Vec<Event>>, Refusal> {
    let command = IdentityCommand::CreateAuthorization(AuthorizationSpec {
        owner_type: OwnerType::User,
        owner_id: format!("granted-by-{user}"),
        resource_type: AuthorizationResourceType::Message,
        resource: ResourceMatcher::Any,
        permissions: [PermissionType::Create].into_iter().collect(),
    });
    caller_scope::scope(
        Some(CallerClaims::user(user)),
        Box::pin(server.apply_identity_command(command)),
    )
    .await
}

async fn enforcing(server: &ServerImpl) -> bool {
    server
        .observe_engine_enforcement()
        .await
        .expect("partition 0 readable")
        .current
        .authorizations_enabled
}

async fn publish_as(
    server: &ServerImpl,
    user: &str,
) -> Result<apis::message::PublishMessageResponse, String> {
    let body = models::MessagePublicationRequest::new("go".to_string());
    caller_scope::scope(
        Some(CallerClaims::user(user)),
        Box::pin(server.publish_message_impl(&body)),
    )
    .await
    .map_err(|e| format!("{e:?}"))
}

#[tokio::test]
async fn enabling_needs_an_administrator_then_enforces_and_cannot_be_undone() {
    let server = ServerImpl::default();
    // Off requested on a fresh cluster: nothing to do, nothing changes.
    assert_eq!(reconcile(&server, false).await, Ok(Step::Satisfied));
    // Nobody could administer authorizations: refused, policy stays off.
    assert_eq!(reconcile(&server, true).await, Ok(Step::NoAdministrator));
    assert!(!enforcing(&server).await);

    grant(
        &server,
        "root",
        AuthorizationResourceType::Authorization,
        AuthorizationResourceType::Authorization.supported(),
    )
    .await;
    grant(
        &server,
        "alice",
        AuthorizationResourceType::Message,
        &[PermissionType::Create],
    )
    .await;
    // Before enforcement every caller may write.
    assert!(matches!(
        publish_as(&server, "bob").await,
        Ok(apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_))
    ));

    assert!(matches!(
        reconcile(&server, true).await,
        Ok(Step::Enable(_))
    ));
    assert!(enforcing(&server).await);
    // Idempotent on a restart or a new leader.
    assert_eq!(reconcile(&server, true).await, Ok(Step::Satisfied));

    // An identity write is engine-checked (AUTHORIZATION:CREATE).
    let authorized = create_authorization_as(&server, "root").await;
    assert!(
        authorized.is_ok(),
        "an authorized write commits: {authorized:?}"
    );
    let refused = create_authorization_as(&server, "bob").await;
    match refused {
        Err((403, detail, _)) => assert!(detail.contains("Insufficient permissions"), "{detail}"),
        other => panic!("an unauthorized write is rejected: {other:?}"),
    }

    // Switching it back off is reported, never applied.
    assert_eq!(reconcile(&server, false).await, Ok(Step::CannotDisable));
    assert!(enforcing(&server).await);
}

/// A router behind the strict-mode middleware (#4092) whose handlers answer
/// `200`, so a request's status says only whether the gate let it through.
fn strict_router(server: &ServerImpl) -> axum::Router {
    axum::Router::new()
        .fallback(|| async { "ok" })
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&server.engine_enforcement),
            crate::security_gate::strict_engine_enforcement,
        ))
}

async fn rest_status(router: &axum::Router, method: &str, path: &str) -> u16 {
    use tower::ServiceExt;
    let req = http::Request::builder()
        .method(method)
        .uri(path)
        .body(axum::body::Body::empty())
        .expect("request");
    router
        .clone()
        .oneshot(req)
        .await
        .expect("infallible")
        .status()
        .as_u16()
}

/// Every surface strict mode classifies: client writes are held while the
/// policy is not in force; reads, identity set-up and operator traffic pass.
async fn assert_strict_gate(server: &ServerImpl, holding: bool) {
    let router = strict_router(server);
    let write = if holding { 503 } else { 200 };
    assert_eq!(
        rest_status(&router, "POST", "/v2/messages/publication").await,
        write
    );
    assert_eq!(
        rest_status(&router, "POST", "/v2/process-instances").await,
        write
    );
    assert_eq!(
        rest_status(&router, "POST", "/v2/process-instances/search").await,
        200,
        "a search is a read"
    );
    assert_eq!(
        rest_status(&router, "GET", "/v2/process-instances/1").await,
        200
    );
    for identity in [
        "/v2/authorizations",
        "/v2/users",
        "/v2/roles/admin/users/root",
        "/v2/mapping-rules",
        "/v2/groups",
        "/v2/tenants",
    ] {
        assert_eq!(
            rest_status(&router, "POST", identity).await,
            200,
            "{identity}"
        );
    }
    assert_eq!(
        rest_status(&router, "PUT", "/v2/roles/admin/users/root").await,
        200
    );
    assert_eq!(
        rest_status(&router, "POST", "/cluster/v2/status").await,
        200
    );
    let publish: nano_falcon_protocol::ClientFrame = serde_json::from_value(serde_json::json!({
        "type": "publishMessage", "corr": 1, "name": "go", "correlationKey": "k"
    }))
    .expect("a publish frame");
    assert_eq!(
        crate::falcon::strict_admits(server, &publish),
        !holding,
        "the Falcon frame is held exactly like its REST twin"
    );
    assert_forwarded_operator_exemption(server, holding);
    assert_mcp_gate(server, holding).await;
}

/// A cancellation forwarded on `/cluster` keeps a trusted operator action's
/// exemption on the owner, but a forwarded client cancellation, or a client
/// claiming the operator member on `/falcon`, is held (#4092).
fn assert_forwarded_operator_exemption(server: &ServerImpl, holding: bool) {
    use nano_falcon_protocol::{Channel, ClientFrame, encode_forwarded_frame};
    let cancel: ClientFrame = serde_json::from_value(serde_json::json!({
        "type": "cancelInstance", "corr": 1, "instanceKey": "1"
    }))
    .expect("a cancel frame");
    let alice = CallerClaims::user("alice");
    let client = encode_forwarded_frame(&cancel, Some(&alice), false, false).expect("encodes");
    let operator = encode_forwarded_frame(&cancel, None, true, false).expect("encodes");
    let encode = |internal, continuation| {
        nano_falcon_protocol::encode_forwarded_work(
            &cancel,
            Some(&alice),
            false,
            internal,
            continuation,
        )
        .expect("encodes")
    };
    let origin_only = encode(true, false);
    let continuation = encode(true, true);
    let admits =
        |channel, text: &str| crate::falcon::strict_admits_on(server, channel, text, &cancel);
    assert_eq!(
        admits(Channel::Cluster, &client),
        !holding,
        "forwarded client write"
    );
    assert!(
        admits(Channel::Cluster, &operator),
        "forwarded operator cancel"
    );
    assert_eq!(
        admits(Channel::Client, &operator),
        !holding,
        "client cannot claim operator"
    );
    assert_eq!(
        admits(Channel::Cluster, &origin_only),
        !holding,
        "`internalOrigin` alone only stops shedding (R9356)"
    );
    assert!(
        admits(Channel::Cluster, &continuation),
        "accepted continuation (#4575)"
    );
    assert_eq!(
        admits(Channel::Client, &continuation),
        !holding,
        "client cannot claim internal work"
    );
}

/// MCP write tools are held like their REST twins; read tools run (#4092).
async fn assert_mcp_gate(server: &ServerImpl, holding: bool) {
    let refused =
        |v: &serde_json::Value| v.to_string().contains(engine_enforcement::STRICT_REFUSAL);
    let cluster = crate::mcp::cluster_tools::cluster_tool_servers().remove(0);
    let call = |name: &str| {
        crate::mcp::handle_tool_call(
            server,
            &cluster,
            serde_json::json!(1),
            serde_json::json!({ "name": name, "arguments": {} }),
        )
    };
    for write in [
        "createProcessInstance",
        "resolveIncident",
        "completeUserTask",
    ] {
        assert_eq!(refused(&call(write).await), holding, "{write}");
    }
    assert!(!refused(&call("getTopology").await), "a read tool runs");
}

#[tokio::test]
async fn strict_mode_holds_client_writes_until_an_administrator_lets_enforcement_in() {
    let server = ServerImpl::default();
    server
        .engine_enforcement
        .configure(engine_enforcement::Setting {
            desired: Some(true),
            strict: true,
        });
    let metrics = metrics_body(&server).await;
    assert!(
        metrics.contains("nanobpm_engine_enforcement_requested 1\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("nanobpm_engine_enforcement_effective 0\n"),
        "{metrics}"
    );

    // Started with no administrator: enforcement cannot switch on, writes held.
    assert_eq!(reconcile(&server, true).await, Ok(Step::NoAdministrator));
    assert!(!server.refresh_engine_enforcement_effective().await);
    assert_strict_gate(&server, true).await;

    // Identity set-up is not held: an administrator is created ...
    grant(
        &server,
        "root",
        AuthorizationResourceType::Authorization,
        AuthorizationResourceType::Authorization.supported(),
    )
    .await;
    assert!(!server.refresh_engine_enforcement_effective().await);
    // ... the reconcile then enables the policy, and writes resume.
    assert!(matches!(
        reconcile(&server, true).await,
        Ok(Step::Enable(_))
    ));
    assert!(server.refresh_engine_enforcement_effective().await);
    assert_strict_gate(&server, false).await;
    let metrics = metrics_body(&server).await;
    assert!(
        metrics.contains("nanobpm_engine_enforcement_effective 1\n"),
        "{metrics}"
    );
}

#[tokio::test]
async fn without_strict_mode_nothing_is_held() {
    let server = ServerImpl::default();
    server
        .engine_enforcement
        .configure(engine_enforcement::Setting {
            desired: Some(true),
            strict: false,
        });
    assert!(!server.refresh_engine_enforcement_effective().await);
    assert_strict_gate(&server, false).await;
    let metrics = metrics_body(&server).await;
    assert!(
        metrics.contains("nanobpm_engine_enforcement_strict 0\n"),
        "{metrics}"
    );
}

/// #4091: the reconciler checks for an administrator, then submits the
/// policy. The last administrator's grant is revoked in between: the guarded
/// command is rejected on the state it applies to and enforcement stays off.
#[tokio::test]
async fn revoking_the_last_administrator_between_check_and_command_keeps_enforcement_off() {
    use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
    let server = ServerImpl::default();
    let events = Box::pin(
        server.apply_identity_command(IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "root".into(),
            resource_type: AuthorizationResourceType::Authorization,
            resource: ResourceMatcher::Any,
            permissions: AuthorizationResourceType::Authorization
                .supported()
                .iter()
                .copied()
                .collect(),
        })),
    )
    .await
    .expect("grant applies");
    let key = events
        .iter()
        .find_map(|e| match e {
            Event::IdentityChanged {
                record: nanobpmn_engine_core::identity::IdentityRecord::AuthorizationCreated(a),
                ..
            } => Some(a.key),
            _ => None,
        })
        .expect("the grant's key");
    // The check.
    let observed = server
        .observe_engine_enforcement()
        .await
        .expect("partition 0 readable");
    let step = engine_enforcement::decide(true, observed);
    let Step::Enable(policy) = step else {
        panic!("an administrator exists: {step:?}");
    };
    // The concurrent revocation.
    Box::pin(
        server.apply_identity_command(IdentityCommand::DeleteAuthorization {
            authorization_key: key,
        }),
    )
    .await
    .expect("revocation applies");
    // The command, in the guarded form the reconciler submits.
    let outcome = Box::pin(server.apply_identity_command(
        IdentityCommand::SetEnforcementPolicyGuarded {
            policy,
            forwarded_claims: Vec::new(),
        },
    ))
    .await;
    match outcome {
        Err((_, detail, _)) => assert!(
            detail.contains("no principal could administer authorizations"),
            "{detail}"
        ),
        Ok(events) => panic!("the guarded command must be rejected: {events:?}"),
    }
    assert!(!enforcing(&server).await);
    assert_ne!(policy, AuthorizationPolicy::default());
    // The reconciler itself reports the missing administrator and retries.
    assert_eq!(reconcile(&server, true).await, Ok(Step::NoAdministrator));
}

/// #4091 rolling upgrade: beside a peer that cannot decode the guarded
/// command it is refused 503 (retryable) before any proposal; the unguarded
/// form keeps its own gate.
#[tokio::test]
async fn the_guarded_policy_waits_for_every_peer() {
    use nano_falcon_protocol::cluster_join::{
        FEATURE_AUTHZ_ENFORCEMENT_POLICY_GUARD, LOCAL_CLUSTER_FEATURES,
    };
    use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
        observers: Vec::new(),
    });
    let legacy: Vec<&str> = LOCAL_CLUSTER_FEATURES
        .iter()
        .copied()
        .filter(|f| *f != FEATURE_AUTHZ_ENFORCEMENT_POLICY_GUARD)
        .collect();
    let server = build_server_in_memory(vec![Journal::in_memory()], topology);
    let policy = AuthorizationPolicy {
        authorizations_enabled: true,
        multi_tenancy_checks_enabled: false,
    };
    let guarded = IdentityCommand::SetEnforcementPolicyGuarded {
        policy,
        forwarded_claims: Vec::new(),
    };
    let unguarded = IdentityCommand::SetEnforcementPolicy(policy);
    for node in [1, 2] {
        server.peers.seed_link_with_features(node, &legacy).await;
    }
    assert_eq!(
        server
            .identity_cluster_ready(&guarded)
            .await
            .map_err(|(s, _)| s),
        Err(503)
    );
    assert_eq!(server.identity_cluster_ready(&unguarded).await, Ok(()));
    for node in [1, 2] {
        server
            .peers
            .seed_link_with_features(node, LOCAL_CLUSTER_FEATURES)
            .await;
    }
    assert_eq!(server.identity_cluster_ready(&guarded).await, Ok(()));
}

/// #4092 defect class: a console mutation that drops operator provenance is
/// exempt locally but refused (503) by a remote owner while strict mode is
/// pending. Every console call into a shared mutation core must therefore run
/// inside `operator_origin`, so a forwarded frame carries the exemption.
#[test]
fn every_console_mutation_core_runs_with_operator_origin() {
    let src = include_str!("console_api.rs");
    let mut checked = 0;
    for (i, line) in src.lines().enumerate() {
        let calls_core = line.contains("_core(") || line.contains("resolve_incident_operator(");
        if !calls_core || line.trim_start().starts_with("//") || line.contains("fn ") {
            continue;
        }
        checked += 1;
        let start = i.saturating_sub(2);
        let window: Vec<&str> = src.lines().skip(start).take(i - start + 1).collect();
        assert!(
            window.iter().any(|l| l.contains("operator_origin(")),
            "console_api.rs:{} calls a mutation core without operator_origin: {line}",
            i + 1
        );
    }
    assert!(
        checked >= 5,
        "expected the five console mutations, found {checked}"
    );
}

/// #3519 / #3954 case 2: once the gateway delegates commands to the engine,
/// a peer that does not retain callers (an older release, voter or observer)
/// must be fenced in BOTH directions. The outbound fence drops cached links
/// to it; `/cluster` admission must refuse it too, or an older member could
/// still dial in and carry commands the gateway no longer checks.
#[tokio::test]
async fn the_caller_retention_fence_holds_inbound_and_outbound_for_observers_too() {
    use nano_falcon_protocol::cluster_join::{
        FEATURE_AUTHZ_CALLER_RETENTION as RETENTION, LOCAL_CLUSTER_FEATURES,
    };
    const OBSERVER: u32 = 3;
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
            "http://127.0.0.1:3".to_string(),
            "http://127.0.0.1:4".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 3,
        observers: vec![OBSERVER],
    });
    let legacy: Vec<&str> = LOCAL_CLUSTER_FEATURES
        .iter()
        .copied()
        .filter(|f| *f != RETENTION)
        .collect();
    let server = build_server_in_memory(vec![Journal::in_memory()], topology);
    for node in [1, 2] {
        server
            .peers
            .seed_link_with_features(node, LOCAL_CLUSTER_FEATURES)
            .await;
    }
    server
        .peers
        .seed_link_with_features(OBSERVER, &legacy)
        .await;
    // An observer never leads or proposes, so it does not hold the latch back.
    assert!(server.peers.all_peers_support(RETENTION).await);
    assert!(
        !server
            .required_cluster_features()
            .await
            .is_some_and(|f| f.contains(&RETENTION)),
        "precondition: not latched"
    );
    // What the enforcement watch does before it latches the bypass.
    server.peers.require_feature(RETENTION).await;
    assert!(
        server.peers.link(OBSERVER).await.is_err(),
        "the observer's legacy link must no longer be usable"
    );
    assert!(
        server
            .required_cluster_features()
            .await
            .is_some_and(|f| f.contains(&RETENTION)),
        "`/cluster` admission must refuse a peer that does not retain callers"
    );
}
