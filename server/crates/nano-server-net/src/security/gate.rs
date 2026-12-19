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
use super::{
    AuthError, AuthFailureReason, ChainOutcome, Principal, ProviderChain, RequestParts, metrics,
};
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
    /// The `WWW-Authenticate` challenges a `401` advertises.
    fn challenges(&self) -> Vec<&'static str> {
        vec!["Bearer"]
    }
    /// Whether [`check`](Self::check) may be CPU-expensive for `req`; the
    /// layer then runs it on a bounded blocking pool, never on an async worker.
    fn is_expensive(&self, _req: &RequestParts<'_>) -> bool {
        false
    }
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
                principal = %p.qualified_id(),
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
            Ok(p) => match cluster_peer_verdict(method, req.path, p) {
                GateVerdictOr::Decided(verdict) => verdict,
                GateVerdictOr::Other(p) => GateVerdict::Allow(p),
            },
            Err(e) => GateVerdict::Unauthorized(e),
        }
    }
    fn challenges(&self) -> Vec<&'static str> {
        self.chain.challenges()
    }
    fn is_expensive(&self, req: &RequestParts<'_>) -> bool {
        self.chain.is_expensive(req)
    }
}

/// The single scoping rule for a principal admitted by the cluster secret,
/// shared by every gate: on `/cluster` and the read-only `GET` peer probes
/// it is allowed, anywhere else it reached (a non-`GET` probe path) it is
/// forbidden, so the secret never grants a write. Any other provider's
/// principal is returned for the caller to decide.
pub fn cluster_peer_verdict(method: &Method, path: &str, principal: Principal) -> GateVerdictOr {
    if principal.provider != crate::secret::CLUSTER_PROVIDER_NAME {
        return GateVerdictOr::Other(principal);
    }
    GateVerdictOr::Decided(
        if crate::secret::cluster_secret_admits(method == Method::GET, path) {
            GateVerdict::Allow(principal)
        } else {
            GateVerdict::Forbidden(principal)
        },
    )
}

/// [`cluster_peer_verdict`]'s outcome.
pub enum GateVerdictOr {
    /// A cluster-secret principal: the gate's final verdict.
    Decided(GateVerdict),
    /// Not a cluster-secret principal: the caller decides.
    Other(Principal),
}

/// The `401` body detail (unchanged from issue #2299).
pub const UNAUTHORIZED_DETAIL: &str = crate::remote_auth::UNAUTHORIZED_DETAIL;

/// The RFC 9457 media type every gate rejection carries (#2907), shared
/// with the server's error layer.
pub use nanobpmn_request_diagnostics::PROBLEM_JSON;

/// The single gate-rejection body: a Camunda-shaped RFC 9457 problem
/// document (`type`/`title`/`status`/`detail`/`instance`), the shape every
/// other gateway error already has. A plain `{"error":…}` body made the
/// Camunda Java client misread a `401` as the endpoint's success type
/// (`MalformedResponseException`, #2907).
fn problem(status: StatusCode, detail: &str, instance: &str) -> Response {
    let title = nanobpmn_request_diagnostics::title_for_status(status.as_u16());
    let body = serde_json::json!({
        "type": "about:blank",
        "title": title,
        "status": status.as_u16(),
        "detail": detail,
        "instance": instance,
    });
    let mut resp = (status, body.to_string()).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static(PROBLEM_JSON),
    );
    resp
}

fn unauthorized(challenges: &[&'static str], instance: &str) -> Response {
    let mut resp = problem(StatusCode::UNAUTHORIZED, UNAUTHORIZED_DETAIL, instance);
    for c in challenges {
        resp.headers_mut().append(
            header::WWW_AUTHENTICATE,
            header::HeaderValue::from_static(c),
        );
    }
    resp
}

/// Upper bound on concurrently running expensive (password-hash) checks, so a
/// flood of Basic requests cannot occupy every blocking thread either.
fn expensive_permits() -> Arc<tokio::sync::Semaphore> {
    static SEM: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    SEM.get_or_init(|| {
        let n = std::thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get);
        Arc::new(tokio::sync::Semaphore::new(n.max(1)))
    })
    .clone()
}

/// `503` with `Retry-After` when every password-verification slot is busy.
fn overloaded(instance: &str) -> Response {
    let mut resp = problem(
        StatusCode::SERVICE_UNAVAILABLE,
        "too many concurrent credential verifications; retry shortly",
        instance,
    );
    resp.headers_mut()
        .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
    resp
}

/// `503`: the provider could not verify the credential right now (e.g.
/// argon2 admission saturated, an unreachable JWKS). Not a verdict on the
/// credential, so the client is told to retry rather than re-authenticate.
fn unavailable(instance: &str) -> Response {
    let mut resp = problem(
        StatusCode::SERVICE_UNAVAILABLE,
        "authentication is temporarily unavailable; retry the request",
        instance,
    );
    resp.headers_mut()
        .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
    resp
}

/// The single verdict -> wire mapping for every gated transport (REST and
/// Falcon upgrades alike): a retryable authentication failure is a `503`,
/// never the invalid-credential `401`.
pub fn verdict_status(verdict: &GateVerdict) -> StatusCode {
    match verdict {
        GateVerdict::Allow(_) => StatusCode::OK,
        GateVerdict::Unauthorized(e) if e.reason == AuthFailureReason::Unavailable => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        GateVerdict::Unauthorized(_) => StatusCode::UNAUTHORIZED,
        GateVerdict::Forbidden(_) => StatusCode::FORBIDDEN,
    }
}

fn forbidden(instance: &str) -> Response {
    problem(
        StatusCode::FORBIDDEN,
        "the authenticated principal is not permitted to perform this action",
        instance,
    )
}

#[derive(Clone)]
struct GateState {
    gate: Arc<dyn RequestGate>,
    permits: Arc<tokio::sync::Semaphore>,
}

async fn gate_layer(
    axum::extract::State(GateState { gate, permits }): axum::extract::State<GateState>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let peer = req
        .extensions()
        .get::<ConnectInfo<PeerAddr>>()
        .map(|ConnectInfo(p)| p.0.ip());
    let client_cert = req
        .extensions()
        .get::<crate::ClientCertificate>()
        .map(|c| std::sync::Arc::clone(&c.0));
    // The revocation handle the login layer captured: session-derived
    // providers admit only under this session (see `RequestParts::pinned_session`).
    let pinned = req
        .extensions()
        .get::<super::session::SessionHandle>()
        .map(super::session::SessionHandle::key);
    let instance = req.uri().path().to_owned();
    let expensive = {
        let parts = RequestParts::new(
            req.headers(),
            peer,
            req.uri().path(),
            req.uri().authority().map(|a| a.as_str()),
        )
        .with_method(req.method())
        .with_pinned_session(pinned);
        let parts = with_cert(parts, client_cert.as_deref());
        gate.is_expensive(&parts)
    };
    let verdict = if expensive {
        // Password hashing must not run on an async worker: offload it to the
        // blocking pool, bounded by a semaphore. Admission is bounded too: no
        // free permit means shed load now (503) rather than queue the request
        // (and its connection) without limit.
        let Ok(permit) = permits.try_acquire_owned() else {
            return overloaded(&instance);
        };
        let headers = req.headers().clone();
        let method = req.method().clone();
        let path = req.uri().path().to_owned();
        let authority = req.uri().authority().map(|a| a.as_str().to_owned());
        let g = Arc::clone(&gate);
        // The permit moves into the task: a cancelled request cannot free it
        // while the verification still runs.
        let joined = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let parts = RequestParts::new(&headers, peer, &path, authority.as_deref())
                .with_method(&method)
                .with_pinned_session(pinned);
            let parts = with_cert(parts, client_cert.as_deref());
            g.check(&method, &parts)
        })
        .await;
        match joined {
            Ok(v) => v,
            // A panicked check fails closed.
            Err(_) => return unauthorized(&gate.challenges(), &instance),
        }
    } else {
        let parts = RequestParts::new(
            req.headers(),
            peer,
            req.uri().path(),
            req.uri().authority().map(|a| a.as_str()),
        )
        .with_method(req.method())
        .with_pinned_session(pinned);
        let parts = with_cert(parts, client_cert.as_deref());
        gate.check(req.method(), &parts)
    };
    match verdict {
        GateVerdict::Allow(p) => {
            req.extensions_mut().insert(p);
            next.run(req).await
        }
        v => match verdict_status(&v) {
            StatusCode::SERVICE_UNAVAILABLE => unavailable(&instance),
            StatusCode::FORBIDDEN => forbidden(&instance),
            _ => unauthorized(&gate.challenges(), &instance),
        },
    }
}

/// `parts` carrying `cert` when the connection verified one.
fn with_cert<'a>(parts: RequestParts<'a>, cert: Option<&'a [u8]>) -> RequestParts<'a> {
    match cert {
        Some(der) => parts.with_client_cert(der),
        None => parts,
    }
}

/// Puts `gate` in front of every route of `router`.
pub fn apply_gate<S>(router: axum::Router<S>, gate: Arc<dyn RequestGate>) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    apply_gate_with_permits(router, gate, expensive_permits())
}

/// [`apply_gate`] with an explicit expensive-check admission semaphore.
fn apply_gate_with_permits<S>(
    router: axum::Router<S>,
    gate: Arc<dyn RequestGate>,
    permits: Arc<tokio::sync::Semaphore>,
) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(axum::middleware::from_fn_with_state(
        GateState { gate, permits },
        gate_layer,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::basic::{BasicProvider, CHALLENGE, UsersFile};

    /// A `401` advertises every enabled provider's challenge (Basic when the
    /// basic provider is configured), always including `Bearer`.
    #[test]
    fn unauthorized_advertises_configured_challenges() {
        let basic = BasicProvider::new(Arc::new(UsersFile::default())).unwrap();
        let gate = ChainGate {
            chain: ProviderChain::new(vec![Arc::new(basic)]),
        };
        let resp = unauthorized(&gate.challenges(), "/");
        let got: Vec<_> = resp
            .headers()
            .get_all(header::WWW_AUTHENTICATE)
            .iter()
            .map(|v| v.to_str().unwrap().to_owned())
            .collect();
        assert_eq!(got, vec![CHALLENGE.to_owned(), "Bearer".to_owned()]);

        let plain = ChainGate {
            chain: ProviderChain::new(vec![]),
        };
        let resp = unauthorized(&plain.challenges(), "/");
        let got: Vec<_> = resp
            .headers()
            .get_all(header::WWW_AUTHENTICATE)
            .iter()
            .collect();
        assert_eq!(got, vec!["Bearer"]);
    }

    /// The authentication-only gate scopes a cluster-secret principal like
    /// the security gate: `/cluster` and `GET` peer probes only, never a
    /// write.
    #[test]
    fn chain_gate_scopes_the_cluster_secret_to_read_only_probes() {
        use crate::secret::{ClusterSecretProvider, ClusterSecretSet, SharedClusterSecrets};
        let gate = ChainGate {
            chain: ProviderChain::new(vec![Arc::new(ClusterSecretProvider {
                header: crate::secret::CLUSTER_SECRET_HEADER,
                path: crate::remote_auth::CLUSTER_PATH,
                secrets: Arc::new(SharedClusterSecrets::new(ClusterSecretSet::single(
                    "s3cret",
                ))),
            })]),
        };
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            crate::secret::CLUSTER_SECRET_HEADER,
            "s3cret".parse().unwrap(),
        );
        let remote = Some(std::net::IpAddr::from([203, 0, 113, 7]));
        for path in crate::secret::PEER_PROBE_PATHS {
            let req = RequestParts::new(&headers, remote, path, None);
            assert!(
                matches!(gate.check(&Method::GET, &req), GateVerdict::Allow(_)),
                "{path}"
            );
            assert!(
                matches!(gate.check(&Method::POST, &req), GateVerdict::Forbidden(_)),
                "{path}"
            );
        }
        let req = RequestParts::new(&headers, remote, "/cluster", None);
        assert!(matches!(
            gate.check(&Method::GET, &req),
            GateVerdict::Allow(_)
        ));
        let req = RequestParts::new(&headers, remote, "/v2/process-instances", None);
        assert!(matches!(
            gate.check(&Method::GET, &req),
            GateVerdict::Unauthorized(_)
        ));
    }

    /// #2907: every gate rejection is an RFC 9457 problem document
    /// (`application/problem+json` with `type`/`title`/`status`/`detail`/
    /// `instance`), so a Camunda client reports the real cause instead of
    /// misreading the body as the endpoint's response type.
    #[tokio::test]
    async fn every_rejection_is_a_problem_json_document() {
        use tower::ServiceExt;
        struct Fixed(fn() -> GateVerdict);
        impl RequestGate for Fixed {
            fn check(&self, _: &Method, _: &RequestParts<'_>) -> GateVerdict {
                (self.0)()
            }
        }
        type Case = (fn() -> GateVerdict, u16, &'static str);
        let cases: [Case; 3] = [
            (
                || GateVerdict::Unauthorized(no_match_error()),
                401,
                "UNAUTHORIZED",
            ),
            (
                || GateVerdict::Unauthorized(AuthError::new("t", AuthFailureReason::Unavailable)),
                503,
                "UNAVAILABLE",
            ),
            (
                || {
                    GateVerdict::Forbidden(Principal::new(
                        "u",
                        super::super::PrincipalKind::Client,
                        "p",
                    ))
                },
                403,
                "FORBIDDEN",
            ),
        ];
        for (verdict, status, title) in cases {
            let router = apply_gate(
                axum::Router::new().route(
                    "/v2/jobs/activation",
                    axum::routing::post(|| async { "ok" }),
                ),
                Arc::new(Fixed(verdict)),
            );
            let req = axum::http::Request::post("/v2/jobs/activation")
                .body(axum::body::Body::empty())
                .unwrap();
            let resp = router.oneshot(req).await.unwrap();
            assert_eq!(resp.status().as_u16(), status);
            assert_eq!(resp.headers()[header::CONTENT_TYPE], PROBLEM_JSON);
            if status == 401 {
                assert!(resp.headers().contains_key(header::WWW_AUTHENTICATE));
            }
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(v["type"], "about:blank");
            assert_eq!(v["title"], title);
            assert_eq!(v["status"], status);
            assert!(v["detail"].as_str().is_some_and(|d| !d.is_empty()), "{v}");
            assert_eq!(v["instance"], "/v2/jobs/activation");
        }
    }

    #[test]
    fn overloaded_is_503_with_retry_after() {
        let resp = overloaded("/v2/topology");
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers()[header::RETRY_AFTER], "1");
        assert_eq!(resp.headers()[header::CONTENT_TYPE], PROBLEM_JSON);
        let body = futures_body(resp);
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["type"], "about:blank");
        assert_eq!(v["title"], "UNAVAILABLE");
        assert_eq!(v["status"], 503);
        assert_eq!(v["instance"], "/v2/topology");
    }

    fn futures_body(resp: Response) -> Vec<u8> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(axum::body::to_bytes(resp.into_body(), usize::MAX))
            .unwrap()
            .to_vec()
    }

    /// An expensive gate whose check blocks until released, reporting entry.
    struct BlockingGate {
        entered: std::sync::mpsc::SyncSender<()>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl RequestGate for BlockingGate {
        fn check(&self, _: &Method, _: &RequestParts<'_>) -> GateVerdict {
            let _ = self.entered.send(());
            let _ = self
                .release
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .recv();
            GateVerdict::Unauthorized(no_match_error())
        }
        fn is_expensive(&self, _: &RequestParts<'_>) -> bool {
            true
        }
    }

    fn blocking_router() -> (
        axum::Router,
        Arc<tokio::sync::Semaphore>,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(8);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(8);
        let gate = Arc::new(BlockingGate {
            entered: entered_tx,
            release: std::sync::Mutex::new(release_rx),
        });
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let router = apply_gate_with_permits(
            axum::Router::new().route("/x", axum::routing::get(|| async { "ok" })),
            gate,
            Arc::clone(&permits),
        );
        (router, permits, entered_rx, release_tx)
    }

    fn get_x() -> axum::extract::Request {
        axum::http::Request::get("/x")
            .body(axum::body::Body::empty())
            .unwrap()
    }

    /// With every permit held by an in-flight check, a further expensive
    /// request is shed with `503` + `Retry-After` instead of queuing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exhausted_permits_shed_with_503() {
        use tower::ServiceExt;
        let (router, permits, entered, release) = blocking_router();
        let first = tokio::spawn(router.clone().oneshot(get_x()));
        tokio::task::spawn_blocking(move || entered.recv().unwrap())
            .await
            .unwrap();
        assert_eq!(permits.available_permits(), 0);

        let resp = router.oneshot(get_x()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers()[header::RETRY_AFTER], "1");

        release.send(()).unwrap();
        let resp = first.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(permits.available_permits(), 1);
    }

    /// Cancelling an in-flight request does not free its permit while the
    /// blocking check still runs; the permit returns only when it exits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_request_keeps_permit_until_check_exits() {
        use tower::ServiceExt;
        let (router, permits, entered, release) = blocking_router();
        let first = tokio::spawn(router.clone().oneshot(get_x()));
        let entered = tokio::task::spawn_blocking(move || {
            entered.recv().unwrap();
            entered
        })
        .await
        .unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert_eq!(permits.available_permits(), 0);
        let resp = router.clone().oneshot(get_x()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        release.send(()).unwrap();
        // The blocking check exits and drops its permit.
        let _ = permits.acquire().await.unwrap();
        drop(entered);
    }
}

#[cfg(test)]
mod verdict_tests {
    use super::*;

    #[test]
    fn every_failure_reason_maps_to_its_status() {
        for r in AuthFailureReason::ALL {
            let want = if r == AuthFailureReason::Unavailable {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::UNAUTHORIZED
            };
            let v = GateVerdict::Unauthorized(AuthError::new("t", r));
            assert_eq!(verdict_status(&v), want, "{r:?}");
        }
    }

    #[tokio::test]
    async fn gate_layer_returns_retryable_503_for_unavailable() {
        struct Busy;
        impl RequestGate for Busy {
            fn check(&self, _: &Method, _: &RequestParts<'_>) -> GateVerdict {
                GateVerdict::Unauthorized(AuthError::new("t", AuthFailureReason::Unavailable))
            }
        }
        use tower::ServiceExt;
        let app = apply_gate(
            axum::Router::new().route("/x", axum::routing::get(|| async { "ok" })),
            Arc::new(Busy),
        );
        let resp = app
            .oneshot(
                axum::http::Request::get("/x")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(resp.headers().contains_key(header::RETRY_AFTER));
    }
}
