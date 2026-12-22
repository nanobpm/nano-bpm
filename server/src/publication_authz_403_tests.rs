//! #4084: under engine authorization enforcement, a publication or signal
//! broadcast by a caller the engine refuses (`AuthorizationRejected`) is a
//! definite refusal that applied nothing: it must answer the engine's
//! `FORBIDDEN` problem (403 via the `engine_forbidden` layer), never a
//! retryable `503`.

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::CallerClaims;
use nanobpmn_engine_core::identity::IdentityCommand;
use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;

use super::*;

fn bob() -> Option<CallerClaims> {
    Some(CallerClaims::user("bob"))
}

async fn enforcing_server() -> ServerImpl {
    let server = ServerImpl::default();
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    server
}

fn assert_forbidden(problem: &models::ProblemDetail) {
    let body = serde_json::to_vec(problem).expect("problem serializes");
    assert!(
        engine_forbidden::is_forbidden_problem(&body),
        "the engine's FORBIDDEN problem (answered 403): {problem:?}"
    );
}

#[tokio::test]
async fn unauthorized_publication_is_forbidden_not_unavailable() {
    let server = enforcing_server().await;
    let body = models::MessagePublicationRequest::new("go".to_string());
    let resp = caller_scope::scope(bob(), server.publish_message_impl(&body))
        .await
        .expect("handler answers");
    match &resp {
        apis::message::PublishMessageResponse::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p) => {
            assert_forbidden(p)
        }
        other => panic!("an unauthorized publication must be 403: {other:?}"),
    }
}

/// The signal broadcast shares the fan-out shape: a partition's 403 is a
/// definite rejection that keeps its status through the reply, so the
/// handler answers it as FORBIDDEN, never as a retryable 503 or a 400. (The
/// engine does not authorize signal broadcasts today, so this is pinned at
/// the shared seams rather than end to end.)
#[test]
fn signal_broadcast_keeps_an_authorization_refusal_as_403() {
    assert!(is_definite_rejection(403));
    let reply = SignalBroadcastOutcome {
        signal_key: None,
        indeterminate: false,
        rejected: Some((403, "forbidden".to_string())),
    }
    .reply();
    assert_eq!(
        reply,
        SignalBroadcastReply::Rejected(403, "forbidden".into())
    );
    assert_eq!(signal_peer_reply_status(false, Some(403)), 403);
}
