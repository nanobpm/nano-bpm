//! #2918 regression: free text containing `<…>` is legitimate input.
//!
//! The generated gateway used to run `ammonia::is_html` on every request
//! string field and answer `400 Validation error: xss detected`, so a worker
//! could not fail a job whose `errorMessage` read `GITHUB_TOKEN=<pat>` or
//! carried a Java stack trace (`java.util.List<String>`, `<init>`). Camunda
//! performs no HTML/XSS input validation; `scripts/postprocess-generated.py`
//! (`remove_xss_input_guard`) now removes the guard from codegen altogether.
//! Output escaping is the console's job.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use nanobpmn_engine_core::ProcessBuilder;
use tower::ServiceExt;

use super::{Journal, ServerImpl, build_server_in_memory, cluster};

const MESSAGES: [&str; 3] = [
    "missing GITHUB_TOKEN=<pat>",
    "java.util.List<String> at Foo.<init>",
    "<script>alert(1)</script>",
];

fn server() -> ServerImpl {
    build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1))
}

async fn call(
    srv: &ServerImpl,
    path: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let app = nanobpm_gateway_rest::server::new::<ServerImpl, ServerImpl, (), crate::RestCaller>(
        srv.clone(),
    );
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .header("host", "localhost")
                .header("content-type", "application/json")
                .uri(path)
                .body(Body::from(body.to_string()))
                .expect("request"),
        )
        .await
        .expect("router responds");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, json)
}

/// Deploys a one-service-task process, starts it and activates its job.
async fn activated_job(srv: &ServerImpl, process_id: &str) -> String {
    let proc = ProcessBuilder::new(process_id)
        .start_event("start")
        .service_task("task", process_id)
        .end_event("end")
        .connect("start", "task")
        .connect("task", "end")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert(process_id.to_string(), format!("{process_id}.bpmn"));
    srv.deploy_resources_locally(
        vec![proc],
        &names,
        Vec::new(),
        &std::collections::HashMap::new(),
        "<default>",
    )
    .await
    .expect("deploy process");
    let (status, body) = call(
        srv,
        "/v2/process-instances",
        serde_json::json!({ "processDefinitionId": process_id }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for _ in 0..300 {
        let (status, body) = call(
            srv,
            "/v2/jobs/activation",
            serde_json::json!({ "type": process_id, "maxJobsToActivate": 1, "timeout": 60000 }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        if let Some(key) = body["jobs"][0]["jobKey"].as_str() {
            return key.to_string();
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("job of {process_id} never activatable");
}

/// Polls `path` until an item has `field == expected`.
async fn await_item(
    srv: &ServerImpl,
    path: &str,
    query: serde_json::Value,
    field: &str,
    expected: &str,
) {
    for _ in 0..300 {
        let (status, body) = call(srv, path, query.clone()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        if body["items"]
            .as_array()
            .is_some_and(|items| items.iter().any(|i| i[field] == expected))
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("{path}: no item with {field} == {expected:?}");
}

#[tokio::test]
async fn fail_job_accepts_angle_bracket_error_messages_and_round_trips_them() {
    let srv = server();
    for (i, message) in MESSAGES.iter().enumerate() {
        let process_id = format!("fail-free-text-{i}");
        let job_key = activated_job(&srv, &process_id).await;
        let (status, body) = call(
            &srv,
            &format!("/v2/jobs/{job_key}/failure"),
            serde_json::json!({ "retries": 0, "errorMessage": message }),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{message}: {body}");
        await_item(
            &srv,
            "/v2/jobs/search",
            serde_json::json!({ "filter": { "jobKey": job_key } }),
            "errorMessage",
            message,
        )
        .await;
        await_item(
            &srv,
            "/v2/incidents/search",
            serde_json::json!({ "filter": { "jobKey": job_key } }),
            "errorMessage",
            message,
        )
        .await;
    }
}

#[tokio::test]
async fn throw_job_error_accepts_angle_bracket_error_messages_and_round_trips_them() {
    let srv = server();
    for (i, message) in MESSAGES.iter().enumerate() {
        let process_id = format!("throw-free-text-{i}");
        let job_key = activated_job(&srv, &process_id).await;
        let (status, body) = call(
            &srv,
            &format!("/v2/jobs/{job_key}/error"),
            serde_json::json!({ "errorCode": "E<1>", "errorMessage": message }),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{message}: {body}");
        await_item(
            &srv,
            "/v2/jobs/search",
            serde_json::json!({ "filter": { "jobKey": job_key } }),
            "errorMessage",
            message,
        )
        .await;
    }
}

/// Drift guard over the whole spec surface: every generated string, list and
/// map validator routes through `check_xss_string` (the postprocess fails
/// closed otherwise), so the generated models must contain no HTML sniff and
/// the one validator must accept HTML-looking text.
#[test]
fn no_request_field_is_html_sniffed() {
    let models = include_str!("../../generated/src/models.rs");
    assert!(
        !models.contains("ammonia::is_html("),
        "a generated validator still HTML-sniffs request text (#2918)"
    );
    use nanobpm_gateway_rest::models as m;
    for message in MESSAGES.iter().chain(&["<default>"]) {
        assert!(m::check_xss_string(message).is_ok(), "{message}");
        assert!(
            m::check_xss_vec_string(&[message.to_string()]).is_ok(),
            "{message}"
        );
        let map = std::collections::HashMap::from([(message.to_string(), message.to_string())]);
        assert!(m::check_xss_map_string(&map).is_ok(), "{message}");
    }
}
