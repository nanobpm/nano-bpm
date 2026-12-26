//! Error-parity guards (#1799): the exact Camunda answer for the reported
//! case, and a derived guard over every spec operation × malformed-request
//! shape that fails if any error body is not a problem detail or leaks
//! extractor / Rust text.

use axum::Router;
use axum::body::Body;
use axum::extract::DefaultBodyLimit;
use axum::http::{Method, Request, StatusCode};
use axum::routing::post;
use nanobpmn_request_diagnostics::LEAK_MARKERS;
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
        crate::RestCaller,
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
    // Camunda 8.10.6, observed by the live differential (#2102).
    assert_eq!(p["title"], "Bad Request");
    assert_eq!(p["status"], 400);
    assert_eq!(p["type"], "about:blank");
    assert_eq!(p["instance"], "/v2/process-instances");
    assert_eq!(
        p["detail"],
        "At least one of [processDefinitionId, processDefinitionKey] is required"
    );
}

#[tokio::test]
async fn unknown_route_and_wrong_method_are_problem_details() {
    let app = app();
    let a = send(&app, Method::GET, "/v2/no-such-thing", None, Body::empty()).await;
    assert_eq!(a.status, StatusCode::NOT_FOUND);
    assert_eq!(problem(&a)["title"], "Not Found");

    let a = send(&app, Method::DELETE, "/v2/topology", None, Body::empty()).await;
    assert_eq!(a.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(problem(&a)["title"], "Method Not Allowed");
    assert!(a.allow.is_some(), "405 keeps its Allow header");
}

/// Camunda converts every `LongKey` path parameter before the handler (and
/// before body decoding) runs: a non-numeric key is a 400 conversion error,
/// never a domain 404 or a 415 (#2102, observed on Camunda 8.10.6).
#[tokio::test]
async fn non_numeric_long_key_path_parameter_is_a_conversion_error() {
    let app = app();
    for (method, path, name) in [
        (
            Method::GET,
            "/v2/process-instances/not-a-key",
            "processInstanceKey",
        ),
        (Method::POST, "/v2/jobs/not-a-key/completion", "jobKey"),
        (
            Method::POST,
            "/v2/element-instances/not-a-key/incidents/search",
            "elementInstanceKey",
        ),
        (
            Method::PUT,
            "/v2/authorizations/not-a-key",
            "authorizationKey",
        ),
    ] {
        let a = send(&app, method, path, None, Body::empty()).await;
        assert_eq!(a.status, StatusCode::BAD_REQUEST, "{path}: {}", a.body);
        let p = problem(&a);
        assert_eq!(p["title"], "Bad Request", "{path}");
        assert_eq!(
            p["detail"],
            format!("Failed to convert '{name}' with value: 'not-a-key'"),
            "{path}"
        );
    }
    // A literal segment wins over a key template, and a valid key passes.
    let a = send(
        &app,
        Method::POST,
        "/v2/process-instances/search",
        Some("application/json"),
        Body::from("{}"),
    )
    .await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.body);
    let a = send(
        &app,
        Method::GET,
        "/v2/process-instances/123",
        None,
        Body::empty(),
    )
    .await;
    assert_eq!(a.status, StatusCode::NOT_FOUND, "{}", a.body);
    assert_eq!(problem(&a)["title"], "NOT_FOUND");
}

/// Key-conversion routing mirrors the router (#2239 review): an encoded
/// numeric key is valid, an empty key segment is a routing 404, and a literal
/// segment wins over a key template even for a method only the template has.
#[tokio::test]
async fn long_key_guard_follows_router_matching() {
    let app = app();
    let a = send(
        &app,
        Method::GET,
        "/v2/process-instances/%31%32%33",
        None,
        Body::empty(),
    )
    .await;
    assert_eq!(a.status, StatusCode::NOT_FOUND, "{}", a.body);
    assert_eq!(problem(&a)["title"], "NOT_FOUND");
    let a = send(
        &app,
        Method::GET,
        "/v2/process-instances/%41",
        None,
        Body::empty(),
    )
    .await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST, "{}", a.body);
    assert_eq!(
        problem(&a)["detail"],
        "Failed to convert 'processInstanceKey' with value: 'A'"
    );
    // axum serves GET routes for HEAD: the key is converted the same way.
    let a = send(
        &app,
        Method::HEAD,
        "/v2/process-instances/not-a-key",
        None,
        Body::empty(),
    )
    .await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST, "{}", a.body);
    for path in ["/v2/process-instances/", "/v2/jobs//completion"] {
        let method = if path.ends_with('/') {
            Method::GET
        } else {
            Method::POST
        };
        let a = send(&app, method, path, None, Body::empty()).await;
        assert_eq!(a.status, StatusCode::NOT_FOUND, "{path}: {}", a.body);
    }
    let a = send(
        &app,
        Method::GET,
        "/v2/process-instances/search",
        None,
        Body::empty(),
    )
    .await;
    assert_eq!(a.status, StatusCode::METHOD_NOT_ALLOWED, "{}", a.body);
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

/// Every way `body` fails to be a complete problem detail for `status`.
fn problem_shape_issues(body: &str, status: StatusCode) -> Vec<String> {
    let Ok(serde_json::Value::Object(p)) = serde_json::from_str::<serde_json::Value>(body) else {
        return vec!["body is not a JSON object".into()];
    };
    let mut issues = Vec::new();
    for field in ["type", "title", "detail", "instance"] {
        if !p.get(field).is_some_and(serde_json::Value::is_string) {
            issues.push(format!("`{field}` missing or not a string"));
        }
    }
    if p.get("status").and_then(serde_json::Value::as_u64) != Some(u64::from(status.as_u16())) {
        issues.push(format!("`status` does not match HTTP {}", status.as_u16()));
    }
    issues
}

#[test]
fn problem_shape_check_rejects_incomplete_bodies() {
    assert!(!problem_shape_issues("{}", StatusCode::NOT_FOUND).is_empty());
    assert!(!problem_shape_issues("[]", StatusCode::NOT_FOUND).is_empty());
    let mismatched = r#"{"type":"about:blank","title":"NOT_FOUND","status":400,"detail":"d","instance":"/v2/x"}"#;
    assert!(!problem_shape_issues(mismatched, StatusCode::NOT_FOUND).is_empty());
    let ok = r#"{"type":"about:blank","title":"NOT_FOUND","status":404,"detail":"d","instance":"/v2/x"}"#;
    assert!(problem_shape_issues(ok, StatusCode::NOT_FOUND).is_empty());
}

#[test]
fn quoted_values_never_select_unrelated_diagnostics() {
    // Regression: substring matching mistook rejected values for diagnostics.
    let d = sanitize_detail(
        "Failed to deserialize the JSON body into the target type: a: invalid type: string \"missing field `x`\", expected u64 at line 1 column 9",
    );
    assert!(!d.contains("No x provided"), "{d}");
    let d = sanitize_detail(
        "invalid value: string \"data did not match any variant of untagged enum X\", expected y",
    );
    assert!(!d.contains("accepted shapes"), "{d}");
    assert!(!is_untagged_mismatch(
        "invalid value: string \"data did not match any variant of untagged enum X\""
    ));
    // The real diagnostics, with and without a field path, still classify.
    assert_eq!(
        sanitize_detail("missing field `x` at line 1 column 2"),
        "No x provided."
    );
    assert_eq!(
        sanitize_detail("sort[0]: missing field `field`"),
        "No field provided."
    );
    assert!(is_untagged_mismatch(
        "Failed to deserialize the JSON body into the target type: data did not match any variant of untagged enum X"
    ));
}

#[tokio::test]
async fn oversized_problem_detail_is_forwarded_unchanged() {
    // Regression: a problem detail over the rewrite cap was replaced by a
    // generic one, losing its detail, extensions and headers.
    let big = format!(
        r#"{{"type":"about:blank","title":"Bad","status":400,"detail":"{}","instance":"","extra":1}}"#,
        "d".repeat(MAX_REWRITE_BYTES * 2)
    );
    for streamed in [false, true] {
        let served = big.clone();
        let router: Router = layer(Router::new().route(
            "/v2/big",
            post(move || {
                let big = served.clone();
                async move {
                    let body = if streamed {
                        Body::from_stream(futures_util::stream::iter(
                            big.into_bytes()
                                .chunks(4096)
                                .map(|c| {
                                    Ok::<_, std::io::Error>(axum::body::Bytes::copy_from_slice(c))
                                })
                                .collect::<Vec<_>>(),
                        ))
                    } else {
                        Body::from(big)
                    };
                    (
                        StatusCode::BAD_REQUEST,
                        [("content-type", PROBLEM_JSON), ("x-trace", "keep")],
                        body,
                    )
                }
            }),
        ));
        let res = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v2/big")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("router responds");
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            res.headers().get("x-trace").map(|v| v.as_bytes()),
            Some(&b"keep"[..])
        );
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(bytes, big.as_bytes(), "streamed={streamed}");
    }
}

/// The malformed-request shapes sent to every spec operation: `(case, uri,
/// content type, body)`. The single source of the corpus, shared by the
/// in-process guard and the live Camunda differential (#2102).
fn error_corpus(path: &str) -> Vec<(&'static str, String, Option<&'static str>, &'static str)> {
    let bad_key_path = path.replace("2251799813685249", "not-a-key");
    vec![
        (
            "malformed json",
            path.to_string(),
            Some("application/json"),
            "{",
        ),
        (
            "wrong type",
            path.to_string(),
            Some("application/json"),
            "[1]",
        ),
        (
            "empty object",
            path.to_string(),
            Some("application/json"),
            "{}",
        ),
        (
            "wrong content type",
            path.to_string(),
            Some("text/plain"),
            "{}",
        ),
        ("bad path parameter", bad_key_path, None, ""),
    ]
}

#[tokio::test]
async fn every_operation_answers_malformed_requests_with_clean_problem_details() {
    let ops = spec_operations(false);
    assert!(ops.len() >= 150, "derived only {} operations", ops.len());
    let app = app();
    let mut failures = Vec::new();
    let mut seen_errors = 0usize;
    for (method, path, op_id) in &ops {
        for (case, uri, ct, body) in error_corpus(path) {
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
            if a.content_type == PROBLEM_JSON {
                for issue in problem_shape_issues(&a.body, a.status) {
                    failures.push(format!("{op_id} {case}: {issue}: {}", a.body));
                }
            }
            if a.status == StatusCode::BAD_REQUEST && a.content_type == PROBLEM_JSON {
                let p: serde_json::Value = serde_json::from_str(&a.body).unwrap_or_default();
                if p["title"] != "INVALID_ARGUMENT" && p["title"] != "Bad Request" {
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
        "At least one of [processDefinitionId, processDefinitionKey] is required"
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

#[tokio::test]
async fn unknown_route_stays_a_problem_detail_after_later_merges() {
    // Regression: axum's `merge` replaced the layered default fallback with
    // the merged router's unlayered default, so with the (default-on) MCP,
    // console or cluster routers merged after `layer`, an unknown `/v2`
    // route answered an empty 404.
    let app: Router = layer(Router::new().route("/v2/a", post(|| async { "a" })))
        .merge(Router::new().route("/mcp/x", post(|| async { "x" })))
        .merge(Router::new().route("/console/y", post(|| async { "y" })));
    let a = send(&app, Method::GET, "/v2/no-such-thing", None, Body::empty()).await;
    assert_eq!(a.status, StatusCode::NOT_FOUND);
    assert_eq!(problem(&a)["title"], "Not Found");
    // The merged routes still answer.
    let a = send(&app, Method::POST, "/mcp/x", None, Body::empty()).await;
    assert_eq!(a.status, StatusCode::OK);
}

#[test]
fn bare_primitive_expectations_are_leaks() {
    for raw in [
        "invalid type: string \"x\", expected i32",
        "invalid type: string \"x\", expected u8 at line 1 column 3",
        "invalid type: integer `1`, expected bool",
        "invalid type: integer `1`, expected String",
        "invalid type: map, expected f64.",
    ] {
        assert!(leaks(raw), "not detected: {raw}");
        let clean = sanitize_detail(raw);
        assert!(!leaks(&clean), "still leaky: {clean}");
    }
    // Plain prose naming a type-like word is not a leak.
    assert!(!leaks("The expected value was not found."));
    assert!(!leaks("bool flags are fine"));
}

const PRIMITIVES: &[&str] = &[
    "i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "usize", "isize", "f32", "f64", "bool",
    "String", "str",
];

fn has_bare_primitive(text: &str) -> bool {
    text.split(|c: char| !c.is_ascii_alphanumeric())
        .any(|w| PRIMITIVES.contains(&w))
}

#[tokio::test]
async fn bare_primitive_names_are_scrubbed_from_problems_and_extensions() {
    let router: Router = layer(
        Router::new()
            .route(
                "/v2/problem",
                post(|| async {
                    (
                        StatusCode::BAD_REQUEST,
                        [("content-type", PROBLEM_JSON)],
                        r#"{"type":"about:blank","title":"INVALID_ARGUMENT","status":400,"detail":"invalid type: string \"x\", expected i32","instance":"/v2/problem"}"#,
                    )
                }),
            )
            .route(
                "/v2/plain",
                post(|| async {
                    (
                        StatusCode::BAD_REQUEST,
                        [("content-type", "application/json")],
                        r#"{"message":"invalid type: string \"x\", expected u16","extra":"invalid type: map, expected bool"}"#,
                    )
                }),
            ),
    );
    for path in ["/v2/problem", "/v2/plain"] {
        let a = send(&router, Method::POST, path, None, Body::empty()).await;
        assert_eq!(a.status, StatusCode::BAD_REQUEST);
        let _ = problem(&a);
        assert!(!has_bare_primitive(&a.body), "leaked primitive: {}", a.body);
    }
}

#[tokio::test]
async fn duplicate_resource_409_is_already_exists_and_wrong_state_is_invalid_state() {
    // Regression: titles derived from status alone turned a duplicate create
    // into `INVALID_STATE`; the producing handler sets `ALREADY_EXISTS`.
    let app = app();
    let body = r#"{"name":"dup","value":{"a":1}}"#;
    for path in [
        "/v2/cluster-variables/global",
        "/v2/cluster-variables/tenants/tenant-a",
    ] {
        let first = send(
            &app,
            Method::POST,
            path,
            Some("application/json"),
            Body::from(body),
        )
        .await;
        assert_eq!(first.status, StatusCode::OK, "{}", first.body);
        let dup = send(
            &app,
            Method::POST,
            path,
            Some("application/json"),
            Body::from(body),
        )
        .await;
        assert_eq!(dup.status, StatusCode::CONFLICT, "{}", dup.body);
        assert_eq!(problem(&dup)["title"], "ALREADY_EXISTS", "{path}");
    }
    // A wrong-state rejection with a free-text title keeps the status
    // fallback: `INVALID_STATE`.
    let router: Router = layer(Router::new().route(
        "/v2/state",
        post(|| async {
            (
                StatusCode::CONFLICT,
                [("content-type", PROBLEM_JSON)],
                r#"{"type":"about:blank","title":"Job in wrong state","status":409,"detail":"d","instance":"/v2/state"}"#,
            )
        }),
    ));
    let a = send(&router, Method::POST, "/v2/state", None, Body::empty()).await;
    assert_eq!(problem(&a)["title"], "INVALID_STATE");
}

/// REST/WASM decode-error parity (#2173): a missing `jobKey`, an unknown
/// property and a wrong type give the SAME public error (status, title,
/// detail) through the gateway's real router + error-parity layer as through
/// the WASM engine's decoder (`nanobpmn_agent_command::decode_request`, whose
/// [`Rejection`](nanobpmn_agent_command::Rejection) engine-wasm throws as a
/// 400 ProblemDetail). Both format the diagnostic with the ONE shared
/// `nanobpmn_request_diagnostics::public_detail`.
#[tokio::test]
async fn agent_write_decode_errors_match_the_wasm_surface() {
    use nanobpm_gateway_rest::models::{AgentInstanceCreationRequest, AgentInstanceUpdateRequest};
    use nanobpmn_agent_command::decode_request;

    let turn = serde_json::json!({
        "historyItemId": "h1",
        "loopIteration": 1,
        "producedAt": "2026-01-02T05:04:05.250+02:00",
        "role": "CONFIGURATION",
        "content": [{ "contentType": "TEXT", "text": "hi" }],
    });
    let base = serde_json::json!({
        "elementInstanceKey": "7",
        "jobKey": "9",
        "jobLeaseToken": "lease",
        "history": [turn],
    });
    let mut missing_job_key = base.clone();
    missing_job_key
        .as_object_mut()
        .expect("object")
        .remove("jobKey");
    let mut unknown_property = base.clone();
    unknown_property["bogus"] = serde_json::json!(1);
    let mut wrong_type = base.clone();
    wrong_type["jobKey"] = serde_json::json!(true);
    let mut nested_wrong_type = base.clone();
    nested_wrong_type["history"][0]["loopIteration"] = serde_json::json!("one");

    let app = app();
    for (method, path) in [
        (Method::POST, "/v2/agent-instances"),
        (Method::PATCH, "/v2/agent-instances/2251799813685249"),
    ] {
        for (case, body) in [
            ("missing jobKey", missing_job_key.to_string()),
            ("unknown property", unknown_property.to_string()),
            ("wrong type", wrong_type.to_string()),
            ("nested wrong type", nested_wrong_type.to_string()),
            // A non-empty body that is not JSON: whitespace is a syntax
            // error on both surfaces, never an absent body.
            ("whitespace-only body", "  \n\t ".to_string()),
            ("null body", "null".to_string()),
        ] {
            let raw = body;
            let wasm = if method == Method::POST {
                decode_request::<AgentInstanceCreationRequest>(&raw).map(|_| ())
            } else {
                decode_request::<AgentInstanceUpdateRequest>(&raw).map(|_| ())
            }
            .expect_err(case);
            let a = send(
                &app,
                method.clone(),
                path,
                Some("application/json"),
                Body::from(raw),
            )
            .await;
            assert_eq!(
                a.status,
                StatusCode::BAD_REQUEST,
                "{path} {case}: {}",
                a.body
            );
            let p = problem(&a);
            assert_eq!(p["status"], 400, "{path} {case}");
            assert_eq!(p["title"], wasm.title, "{path} {case}");
            assert_eq!(p["detail"], wasm.detail.as_str(), "{path} {case}");
            assert!(!leaks(&wasm.detail), "{path} {case}: {}", wasm.detail);
        }
    }
    // The missing-property wording is Camunda's, on both surfaces.
    let wasm = decode_request::<AgentInstanceCreationRequest>(&missing_job_key.to_string())
        .expect_err("missing jobKey");
    assert_eq!(wasm.detail, "No jobKey provided.");
}

/// Known status/title mismatches against Camunda 8.10.6 (`<operationId>
/// <case>`), a shrink-only ratchet: the live differential fails on a mismatch
/// missing from it and on an entry that no longer mismatches.
const LIVE_MISMATCH_BASELINE: &str = include_str!("error_parity_live_baseline.txt");

/// Normalises a `detail` for the differential: lowercases and collapses
/// whitespace, so only wording differences remain.
fn normalised_detail(problem: &serde_json::Value) -> String {
    problem["detail"]
        .as_str()
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// Live differential (#2102): sends [`error_corpus`] for every spec operation
/// to both nano-bpm (in process) and a real Camunda 8 at
/// `CAMUNDA_PARITY_URL` (e.g. `http://localhost:8080`), and fails on any
/// `status` or `title` mismatch outside the baseline. `detail` wording differences are written to
/// `CAMUNDA_PARITY_REPORT` (if set) for the parity table in `error_parity.rs`.
///
/// The corpus sends `{}` to every write operation, so point it only at a
/// **disposable** Camunda with an unprotected API, e.g.
/// `docker run -d -p 8080:8080 -e CAMUNDA_SECURITY_AUTHENTICATION_UNPROTECTEDAPI=true
/// -e CAMUNDA_SECURITY_AUTHORIZATIONS_ENABLED=false -e CAMUNDA_DATA_SECONDARYSTORAGE_TYPE=rdbms
/// -e 'CAMUNDA_DATA_SECONDARYSTORAGE_RDBMS_URL=jdbc:h2:mem:cpt;DB_CLOSE_DELAY=-1;MODE=PostgreSQL'
/// -e CAMUNDA_DATA_SECONDARYSTORAGE_RDBMS_USERNAME=sa -e CAMUNDA_DATA_SECONDARYSTORAGE_RDBMS_PASSWORD=
/// camunda/camunda:8.10.6`. Known mismatches are the shrink-only
/// [`LIVE_MISMATCH_BASELINE`] (remaining fixes: #2237).
#[tokio::test]
#[ignore = "needs a disposable live Camunda 8: set CAMUNDA_PARITY_URL"]
async fn live_camunda_error_corpus_differential() {
    let base = std::env::var("CAMUNDA_PARITY_URL").expect("CAMUNDA_PARITY_URL");
    let client = nano_tls::reqwest_client();
    let app = app();
    let mut mismatches = Vec::new();
    let mut mismatch_keys: Vec<String> = Vec::new();
    let mut report = Vec::new();
    let mut compared = 0usize;
    for (method, path, op_id) in &spec_operations(false) {
        for (case, uri, ct, body) in error_corpus(path) {
            let nano = send(&app, method.clone(), &uri, ct, Body::from(body)).await;
            let mut req = client
                .request(method.clone(), format!("{base}{uri}"))
                .body(body);
            if let Some(ct) = ct {
                req = req.header("content-type", ct);
            }
            let res = req.send().await.expect("camunda responds");
            let c_status = res.status().as_u16();
            let c_body = res.text().await.unwrap_or_default();
            if !(nano.status.is_client_error() || nano.status.is_server_error()) && c_status < 400 {
                continue;
            }
            let n: serde_json::Value = serde_json::from_str(&nano.body).unwrap_or_default();
            let c: serde_json::Value = serde_json::from_str(&c_body).unwrap_or_default();
            // Not an error-parity question: an operation nano-bpm does not
            // implement (501), or a nano-bpm extension Camunda has no route
            // for (Spring's `No endpoint` 404).
            let c_detail = c["detail"].as_str().unwrap_or_default();
            if nano.status == StatusCode::NOT_IMPLEMENTED || c_detail.starts_with("No endpoint ") {
                continue;
            }
            compared += 1;
            if nano.status.as_u16() != c_status || n["title"] != c["title"] {
                mismatch_keys.push(format!("{op_id} {case}"));
                mismatches.push(format!(
                    "{op_id} {case} ({method} {uri}): nano {} {} | camunda {c_status} {} {}",
                    nano.status, n["title"], c["title"], c["detail"]
                ));
            } else if normalised_detail(&n) != normalised_detail(&c) {
                report.push(format!(
                    "{op_id}\t{case}\t{c_status}\t{}\t{}",
                    n["detail"], c["detail"]
                ));
            }
        }
    }
    if let Ok(out) = std::env::var("CAMUNDA_PARITY_REPORT") {
        std::fs::write(&out, report.join("\n")).expect("write report");
    }
    assert!(compared > 0, "differential compared no error responses");
    let baseline: Vec<&str> = LIVE_MISMATCH_BASELINE
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect();
    let new: Vec<&String> = mismatches
        .iter()
        .zip(&mismatch_keys)
        .filter(|(_, key)| !baseline.contains(&key.as_str()))
        .map(|(line, _)| line)
        .collect();
    let fixed: Vec<&&str> = baseline
        .iter()
        .filter(|key| !mismatch_keys.iter().any(|k| k == *key))
        .collect();
    assert!(
        new.is_empty() && fixed.is_empty(),
        "{} new status/title mismatch(es) against Camunda:\n{}\n\
         {} baseline entr(ies) now match (remove them from \
         error_parity_live_baseline.txt):\n{fixed:?}",
        new.len(),
        new.iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        fixed.len(),
    );
}

/// Native titles 404/405 HTTP-layer rejections from `canonical_reason()`;
/// WASM uses the shared constants. Pin them together so they cannot drift.
#[test]
fn shared_http_layer_titles_match_canonical_reasons() {
    use nanobpmn_request_diagnostics::{METHOD_NOT_ALLOWED_TITLE, ROUTE_NOT_FOUND_TITLE};
    for (status, title) in [
        (StatusCode::BAD_REQUEST, BAD_REQUEST_TITLE),
        (StatusCode::NOT_FOUND, ROUTE_NOT_FOUND_TITLE),
        (StatusCode::METHOD_NOT_ALLOWED, METHOD_NOT_ALLOWED_TITLE),
    ] {
        assert_eq!(http_layer_title(status), title, "{status}");
        assert!(CAMUNDA_TITLES.contains(&title), "{title}");
    }
}

/// A required body sent without an exact size hint (chunked, no
/// `Content-Length`) and carrying no bytes is a missing body, exactly like a
/// `Content-Length: 0` one; a chunked body with bytes is still forwarded.
#[tokio::test]
async fn chunked_empty_required_body_is_missing() {
    let app = app();
    let stream = |chunks: Vec<&'static str>| {
        Body::from_stream(futures_util::stream::iter(
            chunks
                .into_iter()
                .map(|c| Ok::<_, std::io::Error>(bytes::Bytes::from(c))),
        ))
    };
    for chunks in [vec![], vec![""], vec!["", ""]] {
        let a = send(&app, Method::PUT, "/v2/groups/g1", None, stream(chunks)).await;
        assert_eq!(a.status, StatusCode::BAD_REQUEST, "{}", a.body);
        assert_eq!(problem(&a)["detail"], "Required request body is missing");
    }
    let a = send(
        &app,
        Method::PUT,
        "/v2/groups/g1",
        None,
        stream(vec!["", "{}"]),
    )
    .await;
    assert_ne!(
        problem(&a)["detail"],
        "Required request body is missing",
        "a non-empty chunked body is not missing"
    );
}

/// A body that is an unbounded run of whitespace must not be buffered without
/// limit before the route's body limit applies: the look-ahead stops at its
/// cap and forwards the stream (#2237).
#[tokio::test]
async fn whitespace_prefix_look_ahead_is_bounded() {
    let endless = futures_util::stream::repeat_with(|| {
        Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"          "))
    });
    let (_body, first) = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        peek_first_non_ws(Body::from_stream(endless), PEEK_NON_WS_CAP),
    )
    .await
    .expect("look-ahead must stop at its cap")
    .expect("stream reads");
    assert!(first.is_empty());
}

/// A non-whitespace byte within the cap is still found, and the body is
/// forwarded byte-identical.
#[tokio::test]
async fn whitespace_prefix_look_ahead_finds_first_byte() {
    let chunks = vec![
        Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"  \n")),
        Ok(bytes::Bytes::from_static(b" [1]")),
    ];
    let (body, first) = peek_first_non_ws(
        Body::from_stream(futures_util::stream::iter(chunks)),
        PEEK_NON_WS_CAP,
    )
    .await
    .expect("stream reads");
    assert_eq!(first, b"[");
    let all = axum::body::to_bytes(body, usize::MAX).await.expect("body");
    assert_eq!(&all[..], b"  \n [1]");
}

/// Body-independent answers never wait on, or fail on, the body (#2237): a
/// chunked body that never yields (or errors) must neither stall a bodyless
/// route nor replace a header-decided 415 with a body-read 400.
#[tokio::test]
async fn body_independent_answers_do_not_read_the_body() {
    let app = app();
    let pending = || {
        Body::from_stream(futures_util::stream::pending::<
            Result<bytes::Bytes, std::io::Error>,
        >())
    };
    let failing = || {
        Body::from_stream(futures_util::stream::iter([Err::<bytes::Bytes, _>(
            std::io::Error::other("boom"),
        )]))
    };
    let within = |fut| tokio::time::timeout(std::time::Duration::from_secs(5), fut);
    // A bodyless route is not stalled by a withheld body.
    let a = within(send(&app, Method::GET, "/v2/topology", None, pending()))
        .await
        .expect("GET /v2/topology must not wait on the body");
    assert_eq!(a.status, StatusCode::OK, "{}", a.body);
    // A header-decided media-type rejection is immediate and wins over a
    // failing stream.
    for body in [pending(), failing()] {
        let a = within(send(
            &app,
            Method::POST,
            "/v2/process-instances",
            Some("text/plain"),
            body,
        ))
        .await
        .expect("415 must not wait on the body");
        assert_eq!(a.status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{}", a.body);
    }
}

/// The bounded whitespace look-ahead must not open a bypass (#2237): a
/// non-object body split after a whitespace prefix longer than the cap is
/// rejected exactly like the same bytes in one chunk, never deserialized
/// into a single-field request (`[1]` → `CancelProcessInstanceRequest`).
#[tokio::test]
async fn non_object_body_after_capped_whitespace_is_still_rejected() {
    let app = app();
    let path = "/v2/process-instances/2251799813685249/cancellation";
    let ws = " ".repeat(PEEK_NON_WS_CAP + 1);
    let one = send(
        &app,
        Method::POST,
        path,
        Some("application/json"),
        Body::from(format!("{ws}[1]")),
    )
    .await;
    let split = send(
        &app,
        Method::POST,
        path,
        Some("application/json"),
        Body::from_stream(futures_util::stream::iter([
            Ok::<_, std::io::Error>(bytes::Bytes::from(ws.clone())),
            Ok(bytes::Bytes::from_static(b"[1]")),
        ])),
    )
    .await;
    assert_eq!(one.status, StatusCode::BAD_REQUEST, "{}", one.body);
    assert_eq!(split.status, one.status, "{}", split.body);
    assert_eq!(split.body, one.body);
    // A legitimate object after the same prefix is unaffected.
    let ok = send(
        &app,
        Method::POST,
        path,
        Some("application/json"),
        Body::from_stream(futures_util::stream::iter([
            Ok::<_, std::io::Error>(bytes::Bytes::from(ws)),
            Ok(bytes::Bytes::from_static(b"{}")),
        ])),
    )
    .await;
    assert_ne!(ok.body, one.body);
}

/// A body stream that fails while the guard peeks it is an HTTP-layer
/// `Bad Request`, titled like the same failure reaching the extractor —
/// never `INVALID_ARGUMENT` (#2237).
#[tokio::test]
async fn body_read_failure_is_titled_bad_request() {
    let app = app();
    let a = send(
        &app,
        Method::POST,
        "/v2/process-instances/2251799813685249/cancellation",
        Some("application/json"),
        Body::from_stream(futures_util::stream::iter([Err::<bytes::Bytes, _>(
            std::io::Error::other("boom"),
        )])),
    )
    .await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST, "{}", a.body);
    let p: serde_json::Value = serde_json::from_str(&a.body).expect("json");
    assert_eq!(p["title"], BAD_REQUEST_TITLE, "{}", a.body);
}

/// On a `oneOf` creation route the guard itself reads the (shape-wrapped)
/// body prefix; a non-object top-level value past the capped look-ahead must
/// still get the shape rejection, not the generic body-read failure (#2237).
#[tokio::test]
async fn non_object_body_after_capped_whitespace_on_one_of_route_is_shape_rejected() {
    let app = app();
    let path = "/v2/process-instances";
    let ws = " ".repeat(PEEK_NON_WS_CAP + 1);
    let short = send(
        &app,
        Method::POST,
        path,
        Some("application/json"),
        Body::from("[1]"),
    )
    .await;
    let long = send(
        &app,
        Method::POST,
        path,
        Some("application/json"),
        Body::from_stream(futures_util::stream::iter([
            Ok::<_, std::io::Error>(bytes::Bytes::from(ws)),
            Ok(bytes::Bytes::from_static(b"[1]")),
        ])),
    )
    .await;
    assert_eq!(short.status, StatusCode::BAD_REQUEST, "{}", short.body);
    assert_eq!(long.status, short.status, "{}", long.body);
    assert_eq!(long.body, short.body);
}
