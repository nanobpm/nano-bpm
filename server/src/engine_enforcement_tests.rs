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
