//! The transport-neutral half of the choke point: the [`RequestGate`] trait
//! and the axum layer that runs it on every request (REST calls, Falcon
//! WebSocket upgrades, `/metrics`, the console).
//!
//! The gateway's full gate (authentication + authorization over the route
//! mapping) lives in the server binary (`server/src/security_gate.rs`) and
//! implements [`RequestGate`]; [`ChainGate`] is the authentication-only gate
//! the standalone console and tests use. Every admitted request carries its
//! [`Principal`] in the request extensions, so a WebSocket session keeps the
//! principal it upgraded with.

use std::sync::Arc;

use axum::extract::ConnectInfo;
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};

use super::chain::no_match_error;
use super::{AuthError, ChainOutcome, Principal, ProviderChain, RequestParts, metrics};
use crate::PeerAddr;

/// What the gate decided.
#[derive(Debug, Clone, PartialEq)]
pub enum GateVerdict {
    Allow(Principal),
    /// `401`: no valid credential.
    Unauthorized(AuthError),
    /// `403`: authenticated, but not permitted.
    Forbidden(Principal),
}

/// The single decision point every transport consults.
pub trait RequestGate: Send + Sync {
    fn check(&self, method: &Method, req: &RequestParts<'_>) -> GateVerdict;
}

/// Runs the chain, records metrics and the audit log line, and turns the
/// outcome into a verdict (authentication only).
pub fn authenticate_and_record(
    chain: &ProviderChain,
    method: &Method,
    req: &RequestParts<'_>,
) -> Result<Principal, AuthError> {
    match chain.authenticate(req) {
        ChainOutcome::Authenticated(p) => {
            metrics::record_success(&p);
            tracing::debug!(
                principal = %p.id,
                provider = %p.provider,
                kind = p.kind.as_str(),
                method = %method,
                path = req.path,
                "request authenticated"
            );
            Ok(p)
        }
        ChainOutcome::Rejected(e) => {
            metrics::record_failure(&e.provider, e.reason);
            tracing::info!(
                provider = %e.provider,
                reason = e.reason.as_str(),
                method = %method,
                path = req.path,
                peer = ?req.peer,
                "request rejected: authentication failed"
            );
            Err(e)
        }
        ChainOutcome::Unauthenticated => {
            let e = no_match_error();
            metrics::record_failure(&e.provider, e.reason);
            tracing::debug!(
                method = %method,
                path = req.path,
                peer = ?req.peer,
                "request rejected: no credential"
            );
            Err(e)
        }
    }
}

/// An authentication-only gate over a [`ProviderChain`].
#[derive(Debug, Clone)]
pub struct ChainGate {
    pub chain: ProviderChain,
}

impl RequestGate for ChainGate {
    fn check(&self, method: &Method, req: &RequestParts<'_>) -> GateVerdict {
        match authenticate_and_record(&self.chain, method, req) {
            Ok(p) => GateVerdict::Allow(p),
            Err(e) => GateVerdict::Unauthorized(e),
        }
    }
}

/// The `401` body detail (unchanged from issue #2299).
pub const UNAUTHORIZED_DETAIL: &str = crate::remote_auth::UNAUTHORIZED_DETAIL;

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer")],
        axum::Json(serde_json::json!({
            "error": "unauthorized",
            "detail": UNAUTHORIZED_DETAIL,
        })),
    )
        .into_response()
}

fn forbidden() -> Response {
    (
        StatusCode::FORBIDDEN,
        axum::Json(serde_json::json!({
            "error": "forbidden",
            "detail": "the authenticated principal is not permitted to perform this action",
        })),
    )
        .into_response()
}

async fn gate_layer(
    axum::extract::State(gate): axum::extract::State<Arc<dyn RequestGate>>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let peer = req
        .extensions()
        .get::<ConnectInfo<PeerAddr>>()
        .map(|ConnectInfo(p)| p.0.ip());
    let verdict = {
        let parts = RequestParts::new(
            req.headers(),
            peer,
            req.uri().path(),
            req.uri().authority().map(|a| a.as_str()),
        );
        gate.check(req.method(), &parts)
    };
    match verdict {
        GateVerdict::Allow(p) => {
            req.extensions_mut().insert(p);
            next.run(req).await
        }
        GateVerdict::Unauthorized(_) => unauthorized(),
        GateVerdict::Forbidden(_) => forbidden(),
    }
}

/// Puts `gate` in front of every route of `router`.
pub fn apply_gate<S>(router: axum::Router<S>, gate: Arc<dyn RequestGate>) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(axum::middleware::from_fn_with_state(gate, gate_layer))
}
