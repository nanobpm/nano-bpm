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

use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::middleware::Next;
use axum::response::Response;
use nanobpmn_engine_core::ProblemKind;

/// Problem bodies are small; anything larger is not an engine rejection.
const MAX_PROBLEM_BYTES: usize = 64 * 1024;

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
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(body) else {
        return false;
    };
    let forbidden = ProblemKind::Forbidden;
    v.get("status").and_then(serde_json::Value::as_u64) == Some(u64::from(forbidden.status()))
        && v.get("title").and_then(serde_json::Value::as_str) == Some(forbidden.title())
}

/// Axum middleware answering the engine's `FORBIDDEN` problem with `403`.
pub(crate) async fn guard(req: Request, next: Next) -> Response {
    let res = next.run(req).await;
    if res.status() != StatusCode::INTERNAL_SERVER_ERROR || !is_problem_json(&res) {
        return res;
    }
    let (mut parts, body) = res.into_parts();
    let bytes = match axum::body::to_bytes(body, MAX_PROBLEM_BYTES).await {
        Ok(b) => b,
        // Too large (or failed to read): not an engine problem. The body is
        // consumed, so answer the original status with an empty body.
        Err(_) => return Response::from_parts(parts, Body::empty()),
    };
    if is_forbidden_problem(&bytes) {
        parts.status = StatusCode::FORBIDDEN;
    }
    Response::from_parts(parts, Body::from(bytes))
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::http::Request;
    use axum::response::IntoResponse;
    use axum::routing::get;
    use nanobpmn_engine_core::EngineError;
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

    #[tokio::test]
    async fn a_genuine_500_is_untouched() {
        assert_eq!(
            call("/internal").await.status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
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
}
