//! Every spec search route enforces the maximum result window (#3984).
//!
//! The routes are derived from the preprocessed spec (`spec_operations`), so
//! a new search operation is covered without a test edit. Each one is driven
//! through the real generated router, wrapped as `main` wraps it.

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use tower::ServiceExt;

use crate::optional_body_guard::spec_operations;
use crate::search_window::{MAX_RESULT_WINDOW, is_search_route};
use crate::{Journal, ServerImpl, build_server_in_memory, cluster};

fn app() -> Router {
    let server: ServerImpl =
        build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    crate::error_parity::layer(
        nanobpm_gateway_rest::server::new::<ServerImpl, ServerImpl, (), crate::RestCaller>(server)
            .layer(axum::middleware::from_fn(crate::search_window::layer)),
    )
}

async fn post(app: &Router, path: &str, body: String) -> (StatusCode, String) {
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .header("host", "localhost")
                .header("content-type", "application/json")
                .uri(path)
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("router responds");
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn every_search_route_caps_the_offset_window() {
    let routes: Vec<_> = spec_operations(false)
        .into_iter()
        .filter(|(m, p, _)| is_search_route(m, p))
        .collect();
    // The spec has dozens of search operations; an empty derivation would
    // make this guard vacuous.
    assert!(
        routes.len() >= 30,
        "derived only {} search routes",
        routes.len()
    );
    let app = app();
    let max = MAX_RESULT_WINDOW;
    let mut failures = Vec::new();
    for (_, path, op_id) in &routes {
        let past = format!(r#"{{"page":{{"from":{},"limit":10}}}}"#, max - 9);
        let (status, body) = post(&app, path, past).await;
        if status != StatusCode::BAD_REQUEST || !body.contains("maximum result window") {
            failures.push(format!(
                "{op_id} {path}: past the window -> {status}: {body}"
            ));
        }
        let at = format!(r#"{{"page":{{"from":{},"limit":10}}}}"#, max - 10);
        let (status, body) = post(&app, path, at).await;
        if body.contains("maximum result window") {
            failures.push(format!("{op_id} {path}: at the window -> {status}: {body}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} search route(s) do not enforce the result window:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn the_rejection_is_a_camunda_problem_detail() {
    let (status, body) = post(
        &app(),
        "/v2/jobs/search",
        r#"{"page":{"from":20000}}"#.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let v: serde_json::Value = serde_json::from_str(&body).expect("problem json");
    assert_eq!(v["status"], 400);
    assert_eq!(v["instance"], "/v2/jobs/search");
    let detail = v["detail"].as_str().expect("detail");
    assert!(
        detail.contains("10000") && detail.contains("cursor"),
        "{detail}"
    );
}

#[tokio::test]
async fn a_deeply_nested_unknown_property_cannot_hide_the_offset() {
    let body = format!(
        r#"{{"x":{}{},"page":{{"from":20000}}}}"#,
        "[".repeat(130),
        "]".repeat(130)
    );
    let (status, body) = post(&app(), "/v2/jobs/search", body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("maximum result window"), "{body}");
}

#[tokio::test]
async fn an_oversized_search_body_keeps_its_413() {
    let body = format!(r#"{{"x":"{}"}}"#, "a".repeat(3 * 1024 * 1024));
    let (status, body) = post(&app(), "/v2/jobs/search", body).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
}

#[tokio::test]
async fn duplicate_paging_fields_cannot_hide_the_offset() {
    for body in [
        r#"{"page":{"from":0,"from":20000}}"#,
        r#"{"page":{"from":0},"page":{"from":20000}}"#,
    ] {
        let (status, resp) = post(&app(), "/v2/process-instances/search", body.to_string()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {resp}");
        assert!(resp.contains("maximum result window"), "{resp}");
    }
}
