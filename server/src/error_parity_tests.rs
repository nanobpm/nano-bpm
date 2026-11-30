//! Error-parity guards (#1799): the exact Camunda answer for the reported
//! case, and a derived guard over every spec operation × malformed-request
//! shape that fails if any error body is not a problem detail or leaks
//! extractor / Rust text.

use axum::Router;
use axum::body::Body;
use axum::extract::DefaultBodyLimit;
use axum::http::{Method, Request, StatusCode};
use axum::routing::post;
use tower::ServiceExt;

use super::*;
use crate::optional_body_guard::spec_operations;
use crate::{Journal, ServerImpl, build_server_in_memory, cluster};

fn app() -> Router {
    let server: ServerImpl =
        build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    layer(nanobpm_gateway_rest::server::new::<
        ServerImpl,
        ServerImpl,
        (),
        (),
    >(server))
}

struct Answer {
    status: StatusCode,
    content_type: String,
    allow: Option<String>,
    body: String,
}

async fn send(app: &Router, method: Method, path: &str, ct: Option<&str>, body: Body) -> Answer {
    let mut req = Request::builder()
        .method(method)
        .header("host", "localhost")
        .uri(path);
    if let Some(ct) = ct {
        req = req.header("content-type", ct);
    }
    let res = app
        .clone()
        .oneshot(req.body(body).expect("request"))
        .await
        .expect("router responds");
    let status = res.status();
    let header = |name| {
        res.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let content_type = header("content-type").unwrap_or_default();
    let allow = header("allow");
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .expect("body");
    Answer {
        status,
        content_type,
        allow,
        body: String::from_utf8_lossy(&bytes).into_owned(),
    }
}

fn problem(a: &Answer) -> serde_json::Value {
    assert_eq!(a.content_type, PROBLEM_JSON, "{}", a.body);
    serde_json::from_str(&a.body).expect("problem json")
}

#[tokio::test]
async fn create_process_instance_with_empty_body_matches_camunda() {
    let a = send(
        &app(),
        Method::POST,
        "/v2/process-instances",
        Some("application/json"),
        Body::from("{}"),
    )
    .await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST, "{}", a.body);
    let p = problem(&a);
    assert_eq!(p["title"], "INVALID_ARGUMENT");
    assert_eq!(p["status"], 400);
    assert_eq!(p["type"], "about:blank");
    assert_eq!(p["instance"], "/v2/process-instances");
    assert_eq!(
        p["detail"],
        "At least one of [processDefinitionId, processDefinitionKey] is required."
    );
}

#[tokio::test]
async fn unknown_route_and_wrong_method_are_problem_details() {
    let app = app();
    let a = send(&app, Method::GET, "/v2/no-such-thing", None, Body::empty()).await;
    assert_eq!(a.status, StatusCode::NOT_FOUND);
    assert_eq!(problem(&a)["title"], "NOT_FOUND");

    let a = send(&app, Method::DELETE, "/v2/topology", None, Body::empty()).await;
    assert_eq!(a.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(problem(&a)["title"], "Method Not Allowed");
    assert!(a.allow.is_some(), "405 keeps its Allow header");
}

#[tokio::test]
async fn oversized_body_is_a_problem_detail() {
    let small = layer(
        Router::new()
            .route("/v2/echo", post(|body: String| async move { body }))
            .layer(DefaultBodyLimit::max(8)),
    );
    let a = send(
        &small,
        Method::POST,
        "/v2/echo",
        Some("text/plain"),
        Body::from("x".repeat(64)),
    )
    .await;
    assert_eq!(a.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(problem(&a)["title"], "Payload Too Large");
}

#[test]
fn sanitizer_removes_rust_type_names() {
    assert_eq!(
        sanitize_detail(
            "Failed to deserialize the JSON body into the target type: missing field `elementId` at line 1 column 2"
        ),
        "No elementId provided."
    );
    let d = sanitize_detail(
        "Failed to deserialize the JSON body into the target type: invalid type: string \"x\", expected struct FooRequest at line 1 column 3",
    );
    assert!(!d.contains("FooRequest") && !d.contains("struct"), "{d}");
    let d = sanitize_detail("Invalid URL: Cannot parse `abc` to a `u64`");
    assert!(!d.contains("u64"), "{d}");
}

#[tokio::test]
async fn every_operation_answers_malformed_requests_with_clean_problem_details() {
    let ops = spec_operations(false);
    assert!(ops.len() >= 150, "derived only {} operations", ops.len());
    let app = app();
    let mut failures = Vec::new();
    let mut seen_errors = 0usize;
    for (method, path, op_id) in &ops {
        let bad_key_path = path.replace("2251799813685249", "not-a-key");
        let cases: Vec<(&str, String, Option<&str>, &str)> = vec![
            (
                "malformed json",
                path.clone(),
                Some("application/json"),
                "{",
            ),
            ("wrong type", path.clone(), Some("application/json"), "[1]"),
            ("empty object", path.clone(), Some("application/json"), "{}"),
            ("wrong content type", path.clone(), Some("text/plain"), "{}"),
            ("bad path parameter", bad_key_path, None, ""),
        ];
        for (case, uri, ct, body) in cases {
            let a = send(&app, method.clone(), &uri, ct, Body::from(body)).await;
            if !(a.status.is_client_error() || a.status.is_server_error()) {
                continue;
            }
            seen_errors += 1;
            if a.status == StatusCode::UNPROCESSABLE_ENTITY {
                failures.push(format!("{op_id} {case}: 422 (Camunda answers 400)"));
            }
            if a.content_type != PROBLEM_JSON {
                failures.push(format!(
                    "{op_id} {case}: {} with content-type {:?}: {}",
                    a.status, a.content_type, a.body
                ));
            }
            if a.status == StatusCode::BAD_REQUEST && a.content_type == PROBLEM_JSON {
                let p: serde_json::Value = serde_json::from_str(&a.body).unwrap_or_default();
                if p["title"] != "INVALID_ARGUMENT" {
                    failures.push(format!("{op_id} {case}: 400 title {}", p["title"]));
                }
            }
            if let Some(leak) = LEAK_MARKERS.iter().find(|l| a.body.contains(*l)) {
                failures.push(format!("{op_id} {case}: leaks {leak:?}: {}", a.body));
            }
        }
    }
    assert!(seen_errors > ops.len(), "guard exercised too few errors");
    assert!(
        failures.is_empty(),
        "{} error response(s) break Camunda parity:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn create_instance_body_over_inspect_cap_is_not_rejected_by_guard() {
    // Regression: the guard capped inspected bodies at 64 KiB and answered 413
    // for create-instance requests between 64 KiB and the route's own limit.
    // A large body must get the same answer as the equivalent small body.
    let body_with = |blob: &str| {
        serde_json::json!({
            "processDefinitionId": "no-such-process",
            "variables": { "blob": blob },
        })
        .to_string()
    };
    let send_one = |body: String, with_len: bool| async move {
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/v2/process-instances")
            .header("content-type", "application/json");
        if with_len {
            req = req.header("content-length", body.len().to_string());
        }
        let res = app()
            .oneshot(req.body(Body::from(body)).expect("request"))
            .await
            .expect("router responds");
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    };
    for with_len in [false, true] {
        let (small, _) = send_one(body_with("x"), with_len).await;
        let (big, detail) = send_one(body_with(&"x".repeat(200 * 1024)), with_len).await;
        assert_ne!(big, StatusCode::PAYLOAD_TOO_LARGE, "{detail}");
        assert_eq!(big, small, "{detail}");
    }
}

#[tokio::test]
async fn streamed_create_instance_body_gets_camunda_detail() {
    // Regression: a body without Content-Length or an exact size hint skipped
    // inspection and got the generic accepted-shapes detail.
    let chunks = futures_util::stream::iter(vec![
        Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"{")),
        Ok(axum::body::Bytes::from_static(b"}")),
    ]);
    let a = send(
        &app(),
        Method::POST,
        "/v2/process-instances",
        Some("application/json"),
        Body::from_stream(chunks),
    )
    .await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST, "{}", a.body);
    assert_eq!(
        problem(&a)["detail"],
        "At least one of [processDefinitionId, processDefinitionKey] is required."
    );
}

#[tokio::test]
async fn nested_missing_field_is_sanitized() {
    // Regression: a strict-decoder problem detail `missing field `field``
    // carried no leak marker and reached the client raw.
    let a = send(
        &app(),
        Method::POST,
        "/v2/process-instances/search",
        Some("application/json"),
        Body::from(r#"{"sort":[{}]}"#),
    )
    .await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST, "{}", a.body);
    let p = problem(&a);
    assert_eq!(p["detail"], "No field provided.", "{}", a.body);
}

#[tokio::test]
async fn plain_json_error_becomes_problem_detail_keeping_fields() {
    // Regression: the response-contract guard's 500 `application/json` body
    // bypassed normalization. Plain JSON errors become problem details with
    // their original fields kept as extensions.
    let router: Router = layer(Router::new().route(
        "/v2/boom",
        post(|| async {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                [("content-type", "application/json")],
                r#"{"error":"response_contract_violation","message":"drift","violations":[1]}"#,
            )
        }),
    ));
    let a = send(&router, Method::POST, "/v2/boom", None, Body::empty()).await;
    assert_eq!(a.status, StatusCode::INTERNAL_SERVER_ERROR);
    let p = problem(&a);
    assert_eq!(p["title"], "INTERNAL");
    assert_eq!(p["status"], 500);
    assert_eq!(p["detail"], "drift");
    assert_eq!(p["instance"], "/v2/boom");
    assert_eq!(p["error"], "response_contract_violation");
    assert_eq!(p["violations"], serde_json::json!([1]));
}

#[tokio::test]
async fn plain_json_error_extensions_never_leak_extractor_text() {
    // Regression: only the derived `detail` was sanitized; the original
    // `message` / `error` and nested strings were kept verbatim as extensions.
    let router: Router = layer(Router::new().route(
        "/v2/leak",
        post(|| async {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                [("content-type", "application/json")],
                r#"{"message":"Failed to deserialize the JSON body into the target type: missing field `x`","error":"untagged enum Foo","nested":{"list":["invalid type: `u64`","ok"]}}"#,
            )
        }),
    ));
    let a = send(&router, Method::POST, "/v2/leak", None, Body::empty()).await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST);
    for m in LEAK_MARKERS {
        assert!(!a.body.contains(m), "leaked {m:?}: {}", a.body);
    }
    let p = problem(&a);
    assert_eq!(p["detail"], "No x provided.");
    assert_eq!(p["nested"]["list"][1], "ok");
}
