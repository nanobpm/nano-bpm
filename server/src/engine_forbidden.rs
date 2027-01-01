//! HTTP `403` for engine authorization rejections (#2828).
//!
//! The engine refuses a client command the caller is not authorized for
//! with [`nanobpmn_engine_core::EngineError::AuthorizationRejected`], whose
//! shared ProblemDetail is `403 FORBIDDEN` (`ProblemKind::Forbidden`). The
//! generated REST handlers map an engine rejection onto their typed
//! response variants by status, and their catch-all for a status they do
//! not declare is `500`, keeping the problem body (`status: 403`,
//! `title: "FORBIDDEN"`).
//!
//! Rather than add a `403` arm to every handler (a drift surface: the next
//! new endpoint would forget it), this layer secures the whole class: a
//! `500` whose problem body is the engine's `FORBIDDEN` problem is answered
//! with the status the body states, `403`.
//!
//! The layer lifts **any** error status (not only `500`) whose body is the
//! `FORBIDDEN` problem, so an adapter answering a typed `400` / `503` variant
//! is covered too. The adapters therefore only have to keep the body: every
//! catch-all that re-derives a status from an engine error or a `(status,
//! detail)` outcome goes through [`or_forbidden`] / [`engine_status`] (#3440),
//! the one place that carries the engine's `403` and problem kind through.
//!
//! The same holds for the shared
//! retryable `UNAVAILABLE` problem, answered `503` (#4165).

use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::middleware::Next;
use axum::response::Response;
use nanobpmn_engine_core::{EngineError, ProblemKind};

use crate::error_parity::Prefix;

/// Problem bodies are small; a larger body is never an engine rejection
/// (authorization problems carry a short, bounded message), so it is passed
/// through untouched.
const MAX_PROBLEM_BYTES: usize = 64 * 1024;

/// The longest denial `detail` kept, in bytes. A denial can echo caller input
/// (e.g. a requested decision id), so it is truncated well under
/// [`MAX_PROBLEM_BYTES`]: an oversized denial would otherwise escape the
/// guard's bounded inspection and keep its adapter's `500` (#3440).
pub(crate) const MAX_DENIAL_DETAIL_BYTES: usize = 4 * 1024;

/// `detail` cut to at most [`MAX_DENIAL_DETAIL_BYTES`] on a char boundary.
pub(crate) fn bound_detail(mut detail: String) -> String {
    if detail.len() > MAX_DENIAL_DETAIL_BYTES {
        let mut end = MAX_DENIAL_DETAIL_BYTES - '…'.len_utf8();
        while !detail.is_char_boundary(end) {
            end -= 1;
        }
        detail.truncate(end);
        detail.push('…');
    }
    detail
}

/// Wraps `router` with [`guard`]: the single wiring point used by `main` and
/// by the tests.
pub(crate) fn layer<S: Clone + Send + Sync + 'static>(router: axum::Router<S>) -> axum::Router<S> {
    router.layer(axum::middleware::from_fn(guard))
}

fn is_problem_json(res: &Response) -> bool {
    res.headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            let ct = ct.to_ascii_lowercase();
            ct.starts_with("application/json") || ct.starts_with("application/problem+json")
        })
}

/// Whether `body` is the engine's `FORBIDDEN` problem.
pub(crate) fn is_forbidden_problem(body: &[u8]) -> bool {
    is_problem_of(body, ProblemKind::Forbidden)
}

/// Whether `body` is the shared problem of `kind` (its status and title).
fn is_problem_of(body: &[u8], kind: ProblemKind) -> bool {
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(body) else {
        return false;
    };
    v.get("status").and_then(serde_json::Value::as_u64) == Some(u64::from(kind.status()))
        && v.get("title").and_then(serde_json::Value::as_str) == Some(kind.title())
}

/// Whether `status` is the engine's authorization-rejection status (`403`).
pub(crate) fn is_forbidden_status(status: u16) -> bool {
    status == ProblemKind::Forbidden.status()
}

/// The status an adapter must keep for an engine error: `Some(403)` for an
/// authorization rejection, `None` otherwise (the adapter's own mapping
/// applies). Derived from the shared engine problem kind, never re-matched
/// per variant.
pub(crate) fn engine_status(e: &EngineError) -> Option<u16> {
    let kind = e.problem_kind();
    (kind == ProblemKind::Forbidden).then(|| kind.status())
}

/// The problem body for an adapter's catch-all: the engine's `FORBIDDEN`
/// problem when `status` is `403`, else `fallback(detail)`. Whatever variant
/// the adapter wraps it in, [`guard`] answers a `FORBIDDEN` body with `403`.
pub(crate) fn or_forbidden(
    status: u16,
    detail: String,
    fallback: impl FnOnce(String) -> crate::models::ProblemDetail,
) -> crate::models::ProblemDetail {
    if is_forbidden_status(status) {
        crate::rejection(ProblemKind::Forbidden, detail)
    } else {
        fallback(detail)
    }
}

/// The status a typed adapter must answer for a problem it received under
/// `variant_status`: an error variant carrying the engine's `FORBIDDEN`
/// problem is `403` (the same rule as [`guard`], for transports that bypass
/// the HTTP layer, e.g. Falcon's REST-backed create path). Anything else
/// keeps `variant_status`.
pub(crate) fn problem_status(variant_status: u16, problem_status: u16, title: &str) -> u16 {
    let forbidden = ProblemKind::Forbidden;
    if variant_status >= 400 && problem_status == forbidden.status() && title == forbidden.title() {
        forbidden.status()
    } else {
        variant_status
    }
}

/// The catch-all problem for an engine error an adapter has no dedicated
/// variant for: the engine's own `FORBIDDEN` problem for an authorization
/// rejection (lifted to `403` by `layer`, #3440), else a
/// `500` titled `title`.
pub(crate) fn engine_problem(e: &EngineError, title: &str) -> crate::models::ProblemDetail {
    or_forbidden(engine_status(e).unwrap_or(500), e.to_string(), |d| {
        crate::problem(title, 500, d)
    })
}

/// A forwarded user-task problem as `(status, detail)` for the gateway: a
/// typed variant carrying the engine's denial is reported as `403`, whatever
/// variant held it (#3440).
pub(crate) fn forwarded_problem(
    variant_status: u16,
    p: crate::models::ProblemDetail,
) -> (u16, Option<String>) {
    (
        problem_status(variant_status, p.status, &p.title),
        Some(p.detail),
    )
}

/// The problem for a refused publish / correlate (`status`, `detail`): the
/// engine's `FORBIDDEN` problem for an authorization denial (answered `403`
/// by `layer`, #3440), else `INVALID_ARGUMENT`.
pub(crate) fn correlate_rejection(status: u16, detail: String) -> crate::models::ProblemDetail {
    or_forbidden(status, detail, |d| {
        crate::rejection(ProblemKind::InvalidArgument, d)
    })
}

/// A `500 Internal error` problem, or the engine's `FORBIDDEN` problem for an
/// authorization denial (#3440).
pub(crate) fn internal_or_forbidden(status: u16, detail: String) -> crate::models::ProblemDetail {
    or_forbidden(status, detail, |d| crate::problem("Internal error", 500, d))
}

/// A `500 Peer error` problem for a forwarded peer reply, or the engine's
/// `FORBIDDEN` problem when the peer denied it (#3440).
pub(crate) fn peer_or_forbidden(status: u16, detail: String) -> crate::models::ProblemDetail {
    or_forbidden(status, detail, |d| crate::problem("Peer error", 500, d))
}

/// Axum middleware answering the engine's `FORBIDDEN` problem with `403`,
/// whatever error status the adapter's typed variant carried.
pub(crate) async fn guard(req: Request, next: Next) -> Response {
    let res = next.run(req).await;
    let status = res.status();
    if !(status.is_client_error() || status.is_server_error())
        || status == StatusCode::FORBIDDEN
        || !is_problem_json(&res)
    {
        return res;
    }
    let (mut parts, body) = res.into_parts();
    // Lossless bounded inspection: a body over the cap is passed through
    // byte-identical (the read prefix chained with the unread rest), so an
    // unrelated large error keeps its body and its `Content-Length`.
    let bytes = match crate::error_parity::read_prefix(body, MAX_PROBLEM_BYTES).await {
        Ok(Prefix::Complete(b)) => b,
        Ok(Prefix::Partial(body)) => return Response::from_parts(parts, body),
        // A failed read leaves nothing to forward: answer the original
        // status with an empty body and no stale length.
        Err(_) => {
            parts.headers.remove(CONTENT_LENGTH);
            return Response::from_parts(parts, Body::empty());
        }
    };
    if is_forbidden_problem(&bytes) {
        parts.status = StatusCode::FORBIDDEN;
    } else if is_problem_of(&bytes, ProblemKind::Unavailable) {
        // A handler whose generated response enum declares no `503` answers a
        // retryable unavailability (e.g. a by-key read whose owner is down,
        // #4165) through its `500` variant with the `UNAVAILABLE` problem.
        parts.status = StatusCode::SERVICE_UNAVAILABLE;
    }
    Response::from_parts(parts, Body::from(bytes))
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::http::Request;
    use axum::response::IntoResponse;
    use axum::routing::get;
    use nanobpmn_engine_core::identity::authz::AuthorizationRejectionType;
    use tower::ServiceExt;

    use super::*;

    fn problem_500(kind_status: u16, title: &str) -> Response {
        let body = serde_json::json!({
            "type": "about:blank",
            "title": title,
            "status": kind_status,
            "detail": "d",
            "instance": ""
        });
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(CONTENT_TYPE, "application/problem+json")],
            body.to_string(),
        )
            .into_response()
    }

    fn app() -> Router {
        Router::new()
            .route(
                "/forbidden",
                get(|| async { problem_500(403, "FORBIDDEN") }),
            )
            .route("/internal", get(|| async { problem_500(500, "INTERNAL") }))
            .route(
                "/unavailable",
                get(|| async { problem_500(503, "UNAVAILABLE") }),
            )
    }

    async fn call(path: &str) -> Response {
        layer(app())
            .oneshot(
                Request::get(path)
                    .body(Body::empty())
                    .expect("request builds"),
            )
            .await
            .expect("infallible")
    }

    #[tokio::test]
    async fn an_engine_forbidden_problem_is_a_403() {
        assert_eq!(call("/forbidden").await.status(), StatusCode::FORBIDDEN);
    }

    /// A retryable `UNAVAILABLE` problem a handler could only answer through
    /// its `500` variant is a `503` (#4165).
    #[tokio::test]
    async fn an_unavailable_problem_is_a_503() {
        assert_eq!(
            call("/unavailable").await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    /// An oversized JSON 500 is forwarded byte-identical, with its length.
    #[tokio::test]
    async fn an_oversized_error_body_is_passed_through_losslessly() {
        let big = format!("{{\"pad\":\"{}\"}}", "x".repeat(MAX_PROBLEM_BYTES * 2));
        let len = big.len();
        let app = Router::new().route(
            "/big",
            get(move || {
                let big = big.clone();
                async move {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [(CONTENT_TYPE, "application/json")],
                        big,
                    )
                        .into_response()
                }
            }),
        );
        let res = layer(app)
            .oneshot(
                Request::get("/big")
                    .body(Body::empty())
                    .expect("request builds"),
            )
            .await
            .expect("infallible");
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(body.len(), len, "the body is not dropped");
    }

    #[tokio::test]
    async fn a_genuine_500_is_untouched() {
        assert_eq!(
            call("/internal").await.status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    async fn status_of(app: Router) -> StatusCode {
        let res = layer(app)
            .oneshot(
                Request::get("/")
                    .body(Body::empty())
                    .expect("request builds"),
            )
            .await
            .expect("infallible");
        let status = res.status();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        assert!(is_forbidden_problem(&body), "the FORBIDDEN body is kept");
        status
    }

    /// A typed `400` / `503` variant carrying the denial reaches the client as
    /// a `403` through the middleware, body intact.
    #[tokio::test]
    async fn forbidden_bodies_under_400_and_503_are_lifted_by_the_router() {
        for code in [StatusCode::BAD_REQUEST, StatusCode::SERVICE_UNAVAILABLE] {
            let app = Router::new().route(
                "/",
                get(move || async move {
                    let mut r = problem_500(403, "FORBIDDEN");
                    *r.status_mut() = code;
                    r
                }),
            );
            assert_eq!(status_of(app).await, StatusCode::FORBIDDEN, "{code}");
        }
    }

    /// A denial echoing oversized caller input is bounded at construction, so
    /// the guard can still inspect it and answer `403`.
    #[tokio::test]
    async fn an_oversized_denial_is_bounded_and_still_a_403() {
        let p = crate::rejection(ProblemKind::Forbidden, "x".repeat(MAX_PROBLEM_BYTES * 2));
        assert!(p.detail.len() <= MAX_DENIAL_DETAIL_BYTES);
        let body = serde_json::to_string(&p).expect("serialises");
        let app = Router::new().route(
            "/",
            get(move || {
                let body = body.clone();
                async move {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [(CONTENT_TYPE, "application/problem+json")],
                        body,
                    )
                        .into_response()
                }
            }),
        );
        assert_eq!(status_of(app).await, StatusCode::FORBIDDEN);
    }

    #[test]
    fn bound_detail_respects_char_boundaries() {
        let d = bound_detail("é".repeat(MAX_DENIAL_DETAIL_BYTES));
        assert!(d.len() <= MAX_DENIAL_DETAIL_BYTES && d.ends_with('…'));
        assert_eq!(bound_detail("short".into()), "short");
    }

    #[test]
    fn problem_status_lifts_only_a_forbidden_500() {
        assert_eq!(problem_status(500, 403, "FORBIDDEN"), 403);
        assert_eq!(problem_status(500, 500, "INTERNAL"), 500);
        assert_eq!(problem_status(500, 403, "OTHER"), 500);
        assert_eq!(problem_status(400, 403, "FORBIDDEN"), 403);
        assert_eq!(problem_status(200, 403, "FORBIDDEN"), 200);
    }

    /// The layer recognises exactly the body the shared engine mapping
    /// produces for an authorization rejection.
    #[test]
    fn matches_the_engine_problem() {
        let p = EngineError::AuthorizationRejected {
            kind: AuthorizationRejectionType::Forbidden,
            message: "Insufficient permissions".into(),
        }
        .problem();
        let body = serde_json::json!({"title": p.title, "status": p.status, "detail": p.detail});
        assert!(is_forbidden_problem(body.to_string().as_bytes()));
    }

    /// The shared status→outcome mappings keep an authorization denial
    /// (`403`) distinct instead of collapsing it into `Internal` (500).
    #[test]
    fn outcome_mappings_preserve_forbidden() {
        assert!(matches!(
            crate::TransitionInstanceOutcome::from(Err((403, "no".to_string()))),
            crate::TransitionInstanceOutcome::Forbidden(_)
        ));
        assert!(matches!(
            crate::rest::ModifyInstanceOutcome::from_status(403, "no".into()),
            crate::rest::ModifyInstanceOutcome::Forbidden(_)
        ));
    }
}
