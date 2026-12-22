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
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
        observers: Vec::new(),
    };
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
