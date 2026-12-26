//! Tests for the `handle(req) -> res` REST driver (#992): the route-table drift
//! guard against `spec/*.yaml`, the ProblemDetail mapping of every engine
//! rejection class, and an end-to-end flow driven only through `handle()`.

use nanobpmn_engine_core::EngineError;
use nanobpmn_search::models;
use serde_json::{json, Value as J};

use super::gateway::{BodyKind, HttpResponse, INJECTED_FAULT, ROUTES};
use super::TestEngine;

/// Every vendored spec document, read from disk so a newly vendored file is
/// covered without touching this guard.
fn spec_documents() -> Vec<(String, serde_yaml::Value)> {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../spec");
    let mut docs: Vec<(String, serde_yaml::Value)> = std::fs::read_dir(dir)
        .expect("spec dir")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "yaml"))
        .map(|p| {
            let src = std::fs::read_to_string(&p).expect("read spec");
            (
                p.display().to_string(),
                serde_yaml::from_str(&src).expect("spec parses"),
            )
        })
        .collect();
    docs.sort_by(|a, b| a.0.cmp(&b.0));
    docs
}

/// `(METHOD, path, operationId, success status, request body)` for every
/// spec operation.
fn spec_operations() -> Vec<(String, String, String, u16, BodyKind)> {
    let mut ops = Vec::new();
    for (_, doc) in spec_documents() {
        let Some(paths) = doc.get("paths").and_then(|p| p.as_mapping()) else {
            continue;
        };
        for (path, item) in paths {
            let path = path.as_str().expect("path key").to_string();
            let Some(item) = item.as_mapping() else {
                continue;
            };
            for (method, op) in item {
                let method = method.as_str().expect("method").to_ascii_uppercase();
                let Some(op_id) = op.get("operationId").and_then(|o| o.as_str()) else {
                    continue;
                };
                let status = op
                    .get("responses")
                    .and_then(|r| r.as_mapping())
                    .into_iter()
                    .flatten()
                    .filter_map(|(code, _)| match code {
                        serde_yaml::Value::String(s) => s.parse::<u16>().ok(),
                        serde_yaml::Value::Number(n) => n.as_u64().map(|n| n as u16),
                        _ => None,
                    })
                    .find(|c| (200..300).contains(c))
                    .expect("operation has a 2xx response");
                ops.push((
                    method,
                    path.clone(),
                    op_id.to_string(),
                    status,
                    body_kind(op),
                ));
            }
        }
    }
    ops
}

/// The request body an operation declares: absent, multipart, or JSON that is
/// `required` or not — the distinction that picks the native extractor.
fn body_kind(op: &serde_yaml::Value) -> BodyKind {
    let Some(rb) = op.get("requestBody") else {
        return BodyKind::None;
    };
    let multipart = rb
        .get("content")
        .and_then(|c| c.as_mapping())
        .is_some_and(|c| c.keys().any(|k| k.as_str() == Some("multipart/form-data")));
    if multipart {
        BodyKind::Multipart
    } else if rb.get("required").and_then(serde_yaml::Value::as_bool) == Some(true) {
        BodyKind::RequiredJson
    } else {
        BodyKind::OptionalJson
    }
}

/// Drift guard: every served route IS a spec operation — same operationId,
/// method, path template and success status. A route renamed, re-pathed or
/// re-statused in the spec fails here instead of silently serving the old shape.
#[test]
fn routes_match_the_spec() {
    let spec = spec_operations();
    assert!(!spec.is_empty(), "no spec operations found");
    for r in ROUTES {
        let found = spec
            .iter()
            .find(|(_, _, id, _, _)| id == r.operation_id)
            .unwrap_or_else(|| panic!("route {} is not a spec operation", r.operation_id));
        assert_eq!(
            (found.0.as_str(), found.1.as_str(), found.3, found.4),
            (r.method, r.path, r.status, r.body),
            "route {} drifted from the spec (method, path, success status, request body)",
            r.operation_id
        );
    }
    let mut ids: Vec<&str> = ROUTES.iter().map(|r| r.operation_id).collect();
    ids.sort_unstable();
    let n = ids.len();
    ids.dedup();
    assert_eq!(n, ids.len(), "an operationId is routed twice");
}

/// The shared conformance-suite process (`spec-conformance/rest/order.bpmn`, #997).
const BPMN: &str = include_str!("../../spec-conformance/rest/order.bpmn");

fn call(eng: &mut TestEngine, method: &str, path: &str, body: &J) -> HttpResponse {
    let headers = json!({ "Content-Type": "application/json" }).to_string();
    eng.handle_request(method, path, &headers, &body.to_string())
}

fn json_body(res: &HttpResponse) -> J {
    serde_json::from_str(&res.body).expect("JSON body")
}

/// Decode a success body with the gateway's strict decoder into the spec
/// model: the response must be exactly the contract's shape.
fn decode<T: serde::de::DeserializeOwned + serde::Serialize>(res: &HttpResponse) -> T {
    nanobpmn_search::strict::decode_strict::<T>(res.body.as_bytes())
        .expect("response matches the spec model")
        .expect("non-empty body")
}

fn deploy(eng: &mut TestEngine) -> models::DeploymentResult {
    let boundary = "nano-boundary";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"order.bpmn\"\r\nContent-Type: application/xml\r\n\r\n{BPMN}\r\n--{boundary}--\r\n"
    );
    let headers = json!({ "Content-Type": format!("multipart/form-data; boundary={boundary}") });
    let res = eng.handle_request("POST", "/v2/deployments", &headers.to_string(), &body);
    assert_eq!(res.status, 200, "{}", res.body);
    decode(&res)
}

fn create(eng: &mut TestEngine) -> models::CreateProcessInstanceResult {
    let res = call(
        eng,
        "POST",
        "/v2/process-instances",
        &json!({ "processDefinitionId": "order", "variables": { "amount": 42 } }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    decode(&res)
}

fn activate(eng: &mut TestEngine) -> models::JobActivationResult {
    let res = call(
        eng,
        "POST",
        "/v2/jobs/activation",
        &json!({ "type": "charge", "maxJobsToActivate": 5, "timeout": 60000, "worker": "w" }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    decode(&res)
}

fn user_task_key(eng: &mut TestEngine) -> String {
    let res = call(eng, "POST", "/v2/user-tasks/search", &json!({}));
    assert_eq!(res.status, 200, "{}", res.body);
    let page = json_body(&res);
    page["items"][0]["userTaskKey"]
        .as_str()
        .expect("one user task")
        .to_string()
}

/// End to end, through `handle()` only: deploy → create → activate → complete
/// job → search/assign/complete user task → the instance is COMPLETED.
#[test]
fn drives_a_process_end_to_end() {
    let mut eng = TestEngine::new();
    let deployment = deploy(&mut eng);
    assert_eq!(deployment.deployments.len(), 1);

    let created = create(&mut eng);
    assert_eq!(created.process_definition_id, "order");
    // Gateway parity: no variables echoed without `awaitCompletion`.
    assert!(created.variables.is_empty(), "{:?}", created.variables);

    let jobs = activate(&mut eng).jobs;
    assert_eq!(jobs.len(), 1);
    let job_key = &jobs[0].job_key.0;
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/jobs/{job_key}/completion"),
        &json!({ "variables": { "charged": true } }),
    );
    assert_eq!((res.status, res.body.as_str()), (204, ""));

    let task = user_task_key(&mut eng);
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/user-tasks/{task}/assignment"),
        &json!({ "assignee": "ada" }),
    );
    assert_eq!(res.status, 204, "{}", res.body);
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/user-tasks/{task}/completion"),
        &json!({}),
    );
    assert_eq!(res.status, 204, "{}", res.body);

    let res = call(
        &mut eng,
        "POST",
        "/v2/process-instances/search?ignored=1",
        &json!({ "filter": { "processInstanceKey": created.process_instance_key.0 } }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    assert_eq!(json_body(&res)["items"][0]["state"], json!("COMPLETED"));

    let res = call(
        &mut eng,
        "POST",
        "/v2/variables/search?truncateValues=false",
        &json!({ "filter": { "name": "charged" } }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    assert_eq!(json_body(&res)["items"][0]["value"], json!("true"));
}

/// #994: a no-retries `failJob` raises an incident that `searchIncidents`
/// returns, filtered by the server's algebra, and the instance reports
/// `hasIncident` on its process-instance result.
#[test]
fn no_retries_fail_job_incident_is_searchable() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    let failed = create(&mut eng);
    let healthy = create(&mut eng);
    let failed_key = &failed.process_instance_key.0;
    let jobs = activate(&mut eng).jobs;
    let job = jobs
        .iter()
        .find(|j| &j.process_instance_key.0 == failed_key)
        .expect("the failed instance's job");
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/jobs/{}/failure", job.job_key.0),
        &json!({ "retries": 0, "errorMessage": "card declined" }),
    );
    assert_eq!(res.status, 204, "{}", res.body);

    let res = call(&mut eng, "POST", "/v2/incidents/search", &json!({}));
    assert_eq!(res.status, 200, "{}", res.body);
    let page: models::IncidentSearchQueryResult = decode(&res);
    assert_eq!(page.items.len(), 1, "{}", res.body);
    let body = json_body(&res);
    let inc = &body["items"][0];
    assert_eq!(inc["processInstanceKey"], json!(failed_key));
    assert_eq!(inc["elementId"], json!("charge"));
    assert_eq!(inc["errorType"], json!("JOB_NO_RETRIES"));
    assert_eq!(inc["errorMessage"], json!("card declined"));
    assert_eq!(inc["state"], json!("ACTIVE"));
    assert_eq!(inc["jobKey"], json!(job.job_key.0));

    // The server's filter algebra: an operator filter on the instance key.
    let res = call(
        &mut eng,
        "POST",
        "/v2/incidents/search",
        &json!({ "filter": { "processInstanceKey": { "$eq": healthy.process_instance_key.0 } } }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    assert_eq!(json_body(&res)["items"], json!([]));
    let res = call(
        &mut eng,
        "POST",
        "/v2/incidents/search",
        &json!({ "filter": { "unknownField": 1 } }),
    );
    assert_eq!(res.status, 400, "{}", res.body);

    // Incident fields on the process-instance result.
    let res = call(
        &mut eng,
        "POST",
        "/v2/process-instances/search",
        &json!({ "filter": { "hasIncident": true } }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    let body = json_body(&res);
    assert_eq!(body["items"].as_array().map(Vec::len), Some(1), "{body}");
    assert_eq!(body["items"][0]["processInstanceKey"], json!(failed_key));
    assert_eq!(body["items"][0]["hasIncident"], json!(true));

    // The positional method answers the same as the route.
    let direct: serde_json::Value =
        serde_json::from_str(&eng.search_incidents_json("{}").unwrap()).unwrap();
    let routed = json_body(&call(&mut eng, "POST", "/v2/incidents/search", &json!({})));
    assert_eq!(direct, routed);
}

/// Assert `res` is the ProblemDetail of the given status / title / detail.
fn assert_problem(res: &HttpResponse, status: u16, title: &str, detail: &str) {
    assert_eq!(res.status, status, "{}", res.body);
    assert_eq!(
        res.headers.get("content-type").map(String::as_str),
        Some("application/problem+json")
    );
    let p: models::ProblemDetail = serde_json::from_str(&res.body).expect("ProblemDetail");
    assert_eq!(p.r_type, "about:blank");
    assert_eq!(p.status, status);
    assert_eq!(p.title, title);
    assert_eq!(p.detail, detail);
}

/// Each rejection class maps through the SHARED `EngineError::problem()` —
/// status, title and detail are exactly what the server would send.
#[test]
fn engine_rejections_map_through_problem() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    create(&mut eng);
    let job_key = activate(&mut eng).jobs[0].job_key.0.clone();

    // 400 — an unknown process definition (INVALID_ARGUMENT class).
    let res = call(
        &mut eng,
        "POST",
        "/v2/process-instances",
        &json!({ "processDefinitionId": "nope" }),
    );
    let p = EngineError::ProcessNotFound {
        process_id: "nope".into(),
    }
    .problem();
    assert_eq!(p.status, 400);
    assert_problem(&res, p.status, p.title, &p.detail);

    // 404 — completing a job that does not exist.
    let res = call(&mut eng, "POST", "/v2/jobs/999999/completion", &json!({}));
    let p = EngineError::JobNotFound { job_key: 999_999 }.problem();
    assert_eq!(p.status, 404);
    assert_problem(&res, p.status, p.title, &p.detail);

    // 409 — assigning an already-assigned task without allowOverride.
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/jobs/{job_key}/completion"),
        &json!({}),
    );
    assert_eq!(res.status, 204, "{}", res.body);
    let task = user_task_key(&mut eng);
    let assign = |eng: &mut TestEngine, who: &str| {
        call(
            eng,
            "POST",
            &format!("/v2/user-tasks/{task}/assignment"),
            &json!({ "assignee": who, "allowOverride": false }),
        )
    };
    assert_eq!(assign(&mut eng, "ada").status, 204);
    let res = assign(&mut eng, "bob");
    let p = EngineError::UserTaskAlreadyAssigned {
        user_task_key: task.parse().expect("key"),
    }
    .problem();
    assert_eq!(p.status, 409);
    assert_problem(&res, p.status, p.title, &p.detail);

    // 503 — the instance's state is unavailable (off-heap, #1388).
    INJECTED_FAULT
        .with(|f| *f.borrow_mut() = Some(EngineError::InstanceUnavailable { instance_key: 7 }));
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/user-tasks/{task}/completion"),
        &json!({}),
    );
    let p = EngineError::InstanceUnavailable { instance_key: 7 }.problem();
    assert_eq!(p.status, 503);
    assert_problem(&res, p.status, p.title, &p.detail);
}

/// Request-level rejections are ProblemDetails too: an unknown route (404), a
/// wrong method (405), an undefined body property and a malformed key (400).
#[test]
fn request_rejections_are_problem_details() {
    let mut eng = TestEngine::new();
    let res = call(&mut eng, "GET", "/v2/nothing-here", &json!(null));
    assert_eq!(res.status, 404);
    // HTTP-layer rejections carry Spring's reason phrase, as native does (#2102).
    assert_eq!(json_body(&res)["title"], json!("Not Found"));
    let res = call(&mut eng, "GET", "/v2/jobs/activation", &json!(null));
    assert_eq!(res.status, 405);
    assert_eq!(json_body(&res)["title"], json!("Method Not Allowed"));
    let res = call(
        &mut eng,
        "POST",
        "/v2/process-instances",
        &json!({ "processDefinitionId": "order", "bogus": 1 }),
    );
    assert_eq!(res.status, 400, "{}", res.body);
    let res = call(&mut eng, "POST", "/v2/jobs/abc/completion", &json!({}));
    assert_eq!(res.status, 400, "{}", res.body);
    let p: models::ProblemDetail = serde_json::from_str(&res.body).expect("ProblemDetail");
    assert_eq!(p.instance, "/v2/jobs/abc/completion");
}

fn deploy_raw(eng: &mut TestEngine, filename: &str, content: &str) -> HttpResponse {
    let boundary = "nano-boundary";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"{filename}\"\r\n\r\n{content}\r\n--{boundary}--\r\n"
    );
    let headers = json!({ "Content-Type": format!("multipart/form-data; boundary={boundary}") });
    eng.handle_request("POST", "/v2/deployments", &headers.to_string(), &body)
}

/// Review #1997: BPMN under any `.xml` name registers the process (gateway parity).
#[test]
fn bpmn_under_plain_xml_name_is_deployed_as_a_process() {
    let mut eng = TestEngine::new();
    let res = deploy_raw(&mut eng, "order.xml", BPMN);
    assert_eq!(res.status, 200, "{}", res.body);
    assert!(
        json_body(&res)["deployments"][0]["processDefinition"].is_object(),
        "{}",
        res.body
    );
    create(&mut eng);
    // Non-BPMN XML stays a generic resource.
    let res = deploy_raw(&mut eng, "data.xml", "<a/>");
    assert_eq!(res.status, 200, "{}", res.body);
    assert!(
        json_body(&res)["deployments"][0]["resource"].is_object(),
        "{}",
        res.body
    );
}

/// Review #1997: boundary text inside content is NOT framing; content is kept
/// verbatim, and a body without its closing delimiter is rejected.
#[test]
fn multipart_only_frames_on_complete_delimiter_lines() {
    let mut eng = TestEngine::new();
    let content = "prefix--nano-boundary--suffix\n--nano-boundaryX";
    let res = deploy_raw(&mut eng, "notes.txt", content);
    assert_eq!(res.status, 200, "{}", res.body);

    let headers = json!({ "Content-Type": "multipart/form-data; boundary=nano-boundary" });
    let body = "--nano-boundary\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"a.txt\"\r\n\r\nx\r\n";
    let res = eng.handle_request("POST", "/v2/deployments", &headers.to_string(), body);
    assert_eq!(res.status, 400, "{}", res.body);
}

/// Review #1997: conflicting lease tokens are rejected before any mutation, on
/// every job command; failure variables are accepted.
#[test]
fn job_commands_reject_conflicting_lease_tokens_and_accept_fail_variables() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    create(&mut eng);
    let job = activate(&mut eng).jobs[0].job_key.0.clone();
    let conflict = json!({ "jobLeaseToken": "a", "leaseToken": "b" });
    for (suffix, extra) in [
        ("completion", json!({})),
        ("failure", json!({})),
        ("error", json!({ "errorCode": "E" })),
    ] {
        let mut body = conflict.clone();
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let res = call(&mut eng, "POST", &format!("/v2/jobs/{job}/{suffix}"), &body);
        assert_eq!(res.status, 400, "{suffix}: {}", res.body);
    }
    // Failure variables are accepted (#2614): the job fails with a retry
    // left and returns to the pool; reactivate it before completing.
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/jobs/{job}/failure"),
        &json!({ "retries": 1, "variables": { "x": 1 } }),
    );
    assert_eq!(res.status, 204, "{}", res.body);
    let job = activate(&mut eng).jobs[0].job_key.0.clone();
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/jobs/{job}/completion"),
        &json!({}),
    );
    assert_eq!(res.status, 204, "{}", res.body);
}

/// Review #1997: an explicit empty `fetchVariable` returns all variables.
#[test]
fn empty_fetch_variable_returns_all_variables() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    create(&mut eng);
    let res = call(
        &mut eng,
        "POST",
        "/v2/jobs/activation",
        &json!({ "type": "charge", "maxJobsToActivate": 5, "timeout": 60000, "fetchVariable": [] }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    assert_eq!(json_body(&res)["jobs"][0]["variables"]["amount"], json!(42));
}

/// Review #1997: a `;` inside a quoted filename does not split the parameter.
#[test]
fn quoted_multipart_filename_keeps_semicolons() {
    let mut eng = TestEngine::new();
    let res = deploy_raw(&mut eng, "order;v2.bpmn", BPMN);
    assert_eq!(res.status, 200, "{}", res.body);
    assert!(
        json_body(&res)["deployments"][0]["processDefinition"].is_object(),
        "{}",
        res.body
    );
}

/// Review #1997: `operationReference` is rejected before mutation on every
/// mutating route, never accepted and silently dropped.
#[test]
fn operation_reference_is_rejected_not_dropped() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    let res = call(
        &mut eng,
        "POST",
        "/v2/process-instances",
        &json!({ "processDefinitionId": "order", "operationReference": 7 }),
    );
    assert_eq!(res.status, 400, "{}", res.body);
    let key = create(&mut eng).process_instance_key.0;
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/process-instances/{key}/cancellation"),
        &json!({ "operationReference": 7 }),
    );
    assert_eq!(res.status, 400, "{}", res.body);
    let res = call(
        &mut eng,
        "PUT",
        &format!("/v2/element-instances/{key}/variables"),
        &json!({ "variables": { "a": 1 }, "operationReference": 7 }),
    );
    assert_eq!(res.status, 400, "{}", res.body);
}

/// Review #1997: user-task `action` is rejected (never silently dropped) on
/// completion, assignment and update — before any mutation.
#[test]
fn user_task_action_is_rejected_before_mutation() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    create(&mut eng);
    let job_key = activate(&mut eng).jobs[0].job_key.0.clone();
    call(
        &mut eng,
        "POST",
        &format!("/v2/jobs/{job_key}/completion"),
        &json!({}),
    );
    let task = user_task_key(&mut eng);
    for (suffix, method, body) in [
        ("completion", "POST", json!({ "action": "approve" })),
        (
            "assignment",
            "POST",
            json!({ "assignee": "ada", "action": "approve" }),
        ),
        (
            "",
            "PATCH",
            json!({ "action": "approve", "changeset": { "priority": 10 } }),
        ),
    ] {
        let path = if suffix.is_empty() {
            format!("/v2/user-tasks/{task}")
        } else {
            format!("/v2/user-tasks/{task}/{suffix}")
        };
        let res = call(&mut eng, method, &path, &body);
        assert_eq!(res.status, 400, "{path}: {}", res.body);
    }
    let res = call(&mut eng, "POST", "/v2/user-tasks/search", &json!({}));
    let item = &json_body(&res)["items"][0];
    assert_eq!(item["state"], json!("CREATED"), "{item}");
    assert!(item.get("assignee").is_none_or(J::is_null), "{item}");
}

/// Review #1997: an empty assignee is a 400, not an assignment to "".
#[test]
fn empty_assignee_is_rejected() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    create(&mut eng);
    let job_key = activate(&mut eng).jobs[0].job_key.0.clone();
    call(
        &mut eng,
        "POST",
        &format!("/v2/jobs/{job_key}/completion"),
        &json!({}),
    );
    let task = user_task_key(&mut eng);
    let res = call(
        &mut eng,
        "POST",
        &format!("/v2/user-tasks/{task}/assignment"),
        &json!({ "assignee": "" }),
    );
    assert_eq!(res.status, 400, "{}", res.body);
}

/// Review #1997: `pinClock` sets the exact instant, including an earlier one.
#[test]
fn pin_clock_can_move_backwards() {
    let mut eng = TestEngine::new();
    for t in [2000, 1000] {
        let res = call(&mut eng, "PUT", "/v2/clock", &json!({ "timestamp": t }));
        assert_eq!(res.status, 204, "{}", res.body);
        assert_eq!(eng.now(), t as f64);
    }
}

/// Review #1997: a resource part is accepted whatever its form name.
#[test]
fn deployment_accepts_resource_parts_with_any_form_name() {
    let mut eng = TestEngine::new();
    let boundary = "nano-boundary";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"tenantId\"\r\n\r\n<default>\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"order.bpmn\"; filename=\"order.bpmn\"\r\n\r\n{BPMN}\r\n--{boundary}--\r\n"
    );
    let headers = json!({ "Content-Type": format!("multipart/form-data; boundary={boundary}") });
    let res = eng.handle_request("POST", "/v2/deployments", &headers.to_string(), &body);
    assert_eq!(res.status, 200, "{}", res.body);
}

/// Native parity (`activate_jobs_impl`): `timeout` is clamped to `>= 0` and a
/// non-positive `maxJobsToActivate` drains nothing — 200 `{jobs: []}`, never 400.
#[test]
fn activation_clamps_timeout_and_non_positive_max_like_native() {
    for max in [0, -1] {
        let mut eng = TestEngine::new();
        deploy(&mut eng);
        create(&mut eng);
        let res = call(
            &mut eng,
            "POST",
            "/v2/jobs/activation",
            &json!({ "type": "charge", "maxJobsToActivate": max, "timeout": 60000 }),
        );
        assert_eq!(res.status, 200, "{}", res.body);
        assert_eq!(json_body(&res), json!({ "jobs": [] }));
        // No command ran: the job is still activatable.
        assert_eq!(activate(&mut eng).jobs.len(), 1);
    }
    for timeout in [0, -5] {
        let mut eng = TestEngine::new();
        deploy(&mut eng);
        create(&mut eng);
        let res = call(
            &mut eng,
            "POST",
            "/v2/jobs/activation",
            &json!({ "type": "charge", "maxJobsToActivate": 5, "timeout": timeout }),
        );
        assert_eq!(res.status, 200, "{}", res.body);
        assert_eq!(json_body(&res)["jobs"].as_array().map(Vec::len), Some(1));
    }
}

/// Query keys and values are `application/x-www-form-urlencoded`-decoded.
#[test]
fn query_parameters_are_form_decoded() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    create(&mut eng);
    for q in ["truncateValues=%66alse", "%74runcateValues=false"] {
        let res = call(
            &mut eng,
            "POST",
            &format!("/v2/variables/search?{q}"),
            &json!({}),
        );
        assert_eq!(res.status, 200, "{q}: {}", res.body);
    }
    // `+` decodes to a space, so the value is not a boolean.
    let res = call(
        &mut eng,
        "POST",
        "/v2/variables/search?truncateValues=+false",
        &json!({}),
    );
    assert_eq!(res.status, 400, "{}", res.body);
    // A query decode failure is unreadable input, titled as native (#2102).
    assert_eq!(json_body(&res)["title"], json!("Bad Request"));
    for bad in [
        "truncateValues=%6",
        "truncateValues=%zz",
        "%G1=x",
        "a=%ff",
        "truncateValues=%+fals",
        "a=%-1",
    ] {
        let res = call(
            &mut eng,
            "POST",
            &format!("/v2/variables/search?{bad}"),
            &json!({}),
        );
        assert_eq!(res.status, 400, "{bad}: {}", res.body);
        assert_eq!(json_body(&res)["title"], json!("Bad Request"), "{bad}");
    }
}

/// Review #1997 (operator): activation without a `worker` attributes the jobs
/// to `"default"`, as the native `activate_jobs_impl` does — never `""`.
#[test]
fn activation_without_worker_attributes_jobs_to_default() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    create(&mut eng);
    let res = call(
        &mut eng,
        "POST",
        "/v2/jobs/activation",
        &json!({ "type": "charge", "maxJobsToActivate": 5, "timeout": 60000 }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    assert_eq!(json_body(&res)["jobs"][0]["worker"], json!("default"));
}

/// Review #1997 (operator): the shared multipart fixtures
/// (`server/conformance/multipart-deploy.json`, also run against the native
/// gateway by `server/src/wasm_conformance_tests.rs`) produce the expected
/// status and deployed resource names through `handle()`.
#[test]
fn multipart_deploy_fixtures_match_the_native_gateway_expectations() {
    for f in multipart_fixtures() {
        let mut eng = TestEngine::new();
        let headers = json!({ "Content-Type": f.content_type });
        let res = eng.handle_request("POST", "/v2/deployments", &headers.to_string(), &f.body);
        assert_eq!(res.status, f.status, "{}: {}", f.name, res.body);
        if res.status == 200 {
            assert_eq!(resource_names(&json_body(&res)), f.resources, "{}", f.name);
        }
    }
}

struct MultipartFixture {
    name: String,
    content_type: String,
    body: String,
    status: u16,
    resources: Vec<String>,
}

fn multipart_fixtures() -> Vec<MultipartFixture> {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../server/conformance");
    let bpmn = std::fs::read_to_string(format!("{dir}/conformance-service.bpmn")).unwrap();
    let raw: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(format!("{dir}/multipart-deploy.json")).unwrap(),
    )
    .unwrap();
    raw["fixtures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| MultipartFixture {
            name: f["name"].as_str().unwrap().to_string(),
            content_type: f["contentType"].as_str().unwrap().to_string(),
            body: f["body"].as_str().unwrap().replace("{{BPMN}}", &bpmn),
            status: u16::try_from(f["status"].as_u64().unwrap()).unwrap(),
            resources: f["resources"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r.as_str().unwrap().to_string())
                .collect(),
        })
        .collect()
}

/// Every `resourceName` in a `DeploymentResult`, in response order.
fn resource_names(v: &serde_json::Value) -> Vec<String> {
    v["deployments"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|d| d.as_object().unwrap().values())
        .filter_map(|m| m.get("resourceName").and_then(|n| n.as_str()))
        .map(str::to_string)
        .collect()
}

/// #996: `activateJobs` long-poll over the ABI returns immediately — the
/// `requestTimeout` is accepted but never blocks, an empty activation is 200
/// with an empty list, and after the virtual clock advances past a lock the
/// next poll returns the now-activatable job.
#[test]
fn activation_long_poll_returns_immediately_and_repolls_on_virtual_clock() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    let poll = |eng: &mut TestEngine| {
        let started = std::time::Instant::now();
        let res = call(
            eng,
            "POST",
            "/v2/jobs/activation",
            &json!({ "type": "charge", "maxJobsToActivate": 5, "timeout": 1000,
                     "worker": "w", "requestTimeout": 600_000 }),
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        assert_eq!(res.status, 200, "{}", res.body);
        json_body(&res)["jobs"].as_array().map(Vec::len)
    };
    // Nothing activatable yet: 200 + empty list, promptly.
    assert_eq!(poll(&mut eng), Some(0));
    create(&mut eng);
    assert_eq!(poll(&mut eng), Some(1));
    // Locked to the first worker: the re-poll is empty, not blocking.
    assert_eq!(poll(&mut eng), Some(0));
    // Advance the virtual clock past the 1s lock; the next poll returns it.
    let res = call(
        &mut eng,
        "PUT",
        "/v2/clock",
        &json!({ "timestamp": 10_000_000_000_000i64 }),
    );
    assert!(res.status < 300, "{}", res.body);
    assert_eq!(poll(&mut eng), Some(1));
}

/// #2102: a non-numeric `LongKey` path parameter is the native gateway's
/// conversion 400 on the WASM surface too, checked BEFORE query decoding, the
/// body, routing to the handler, and for `HEAD` as `GET`. On `POST` Camunda
/// checks the media type first, so `text/plain` there is a 415 (#2237,
/// observed on Camunda 8.10.6). Same wire shape as `error_parity_tests` on
/// the server.
#[test]
fn malformed_long_key_is_a_conversion_400_before_media_type() {
    let mut eng = TestEngine::new();
    let text = json!({ "Content-Type": "text/plain" }).to_string();
    let jsonct = json!({ "Content-Type": "application/json" }).to_string();
    for (method, target, headers, name) in [
        ("POST", "/v2/jobs/not-a-key/completion", &jsonct, "jobKey"),
        (
            "GET",
            "/v2/process-instances/not-a-key",
            &jsonct,
            "processInstanceKey",
        ),
        (
            "HEAD",
            "/v2/process-instances/not-a-key",
            &jsonct,
            "processInstanceKey",
        ),
        // A malformed query string must not bypass the path guard: native
        // checks the URI path before any query extraction.
        (
            "POST",
            "/v2/jobs/not-a-key/completion?x=%ZZ",
            &jsonct,
            "jobKey",
        ),
        (
            "GET",
            "/v2/process-instances/not-a-key?a=%ZZ",
            &jsonct,
            "processInstanceKey",
        ),
    ] {
        let res = eng.handle_request(method, target, headers, "{}");
        assert_eq!(res.status, 400, "{method} {target}: {}", res.body);
        let p = json_body(&res);
        assert_eq!(p["title"], json!("Bad Request"));
        assert_eq!(
            p["detail"],
            json!(format!(
                "Failed to convert '{name}' with value: 'not-a-key'"
            ))
        );
    }
    // On `POST` the media type is checked before the key: a 415 for a
    // malformed and a numeric key alike.
    for target in ["/v2/jobs/not-a-key/completion", "/v2/jobs/1/completion"] {
        let res = eng.handle_request("POST", target, &text, "{}");
        assert_eq!(res.status, 415, "{target}: {}", res.body);
    }
}

/// #2020: a JSON-bodied operation with an unsupported `Content-Type` is a 415
/// BEFORE any mutation — the instance is not created — exactly as the native
/// gateway's `Json` / `OptionalJson` extractors answer.
#[test]
fn unsupported_media_type_is_rejected_before_any_mutation() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    let body = json!({ "processDefinitionId": "order" }).to_string();
    for ct in [
        None,
        Some("text/plain"),
        Some("application/xml"),
        Some("json"),
    ] {
        let headers = match ct {
            Some(ct) => json!({ "Content-Type": ct }).to_string(),
            None => String::new(),
        };
        let res = eng.handle_request("POST", "/v2/process-instances", &headers, &body);
        assert_eq!(res.status, 415, "{ct:?}: {}", res.body);
        assert_eq!(
            res.headers.get("content-type").map(String::as_str),
            Some("application/problem+json")
        );
        let p = json_body(&res);
        assert_eq!(p["status"], json!(415));
        // Camunda names the offending type (`null` when absent), #2237.
        assert_eq!(
            p["detail"],
            json!(format!(
                "Content-Type '{}' is not supported.",
                ct.unwrap_or("null")
            ))
        );
    }
    let search = call(&mut eng, "POST", "/v2/process-instances/search", &json!({}));
    assert_eq!(
        json_body(&search)["page"]["totalItems"],
        json!(0),
        "nothing ran"
    );

    // Parameters are accepted; only the operation's own media types are
    // (Camunda rejects `application/*+json` aliases with a 415, #2237).
    let headers = json!({ "content-type": "application/vnd.nano+json" }).to_string();
    let res = eng.handle_request("POST", "/v2/process-instances", &headers, &body);
    assert_eq!(res.status, 415, "{}", res.body);
    let headers = json!({ "content-type": "application/json; charset=utf-8" }).to_string();
    let res = eng.handle_request("POST", "/v2/process-instances", &headers, &body);
    assert_eq!(res.status, 200, "{}", res.body);
}

/// #2020: an OPTIONAL body that is empty needs no `Content-Type`; a non-empty
/// one does. A body-less operation never inspects it.
#[test]
fn optional_and_absent_bodies_follow_the_native_media_type_rule() {
    let mut eng = TestEngine::new();
    let res = eng.handle_request("POST", "/v2/jobs/1/completion", "", "");
    assert_ne!(res.status, 415, "empty optional body: {}", res.body);
    let res = eng.handle_request("POST", "/v2/jobs/1/completion", "", "{}");
    assert_eq!(res.status, 415, "non-empty optional body: {}", res.body);
    let res = eng.handle_request("POST", "/v2/user-tasks/search", "", "{}");
    assert_eq!(res.status, 415, "search body: {}", res.body);
    let res = eng.handle_request("DELETE", "/v2/user-tasks/1/assignee", "", "");
    assert_ne!(res.status, 415, "no body: {}", res.body);
    // A required body is checked even when empty.
    let res = eng.handle_request("PUT", "/v2/clock", "", "");
    assert_eq!(res.status, 415, "required body: {}", res.body);
}

/// #2020: the multipart `tenantId` part is echoed in the deployment result,
/// as the native gateway does (a blank one falls back to `<default>`).
#[test]
fn deployment_echoes_the_multipart_tenant_id() {
    for (part, want) in [("<default>", "<default>"), ("  ", "<default>")] {
        let mut eng = TestEngine::new();
        let body = format!(
            "--b\r\nContent-Disposition: form-data; name=\"tenantId\"\r\n\r\n{part}\r\n--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"order.bpmn\"\r\n\r\n{BPMN}\r\n--b--\r\n"
        );
        let headers = json!({ "Content-Type": "multipart/form-data; boundary=b" });
        let res = eng.handle_request("POST", "/v2/deployments", &headers.to_string(), &body);
        assert_eq!(res.status, 200, "{}", res.body);
        let v = json_body(&res);
        assert_eq!(v["tenantId"], json!(want));
        assert_eq!(
            v["deployments"][0]["processDefinition"]["tenantId"],
            json!(want)
        );
    }
}

/// #2020: the shared REST parity fixtures (`server/conformance/rest-parity.json`,
/// also run against the native gateway by
/// `server/src/wasm_conformance_tests.rs`, which compares the two answers)
/// produce the expected status, media type, `expect`ed body values and
/// process-instance count through `handle()` (the `/v2/documents` fixtures
/// included, #3200).
#[test]
fn rest_parity_fixtures_match_the_native_gateway_expectations() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../server/conformance");
    let bpmn = std::fs::read_to_string(format!("{dir}/conformance-service.bpmn")).unwrap();
    let raw: J =
        serde_json::from_str(&std::fs::read_to_string(format!("{dir}/rest-parity.json")).unwrap())
            .unwrap();
    let deploy_headers = json!({ "content-type": "multipart/form-data; boundary=b" }).to_string();
    let deploy_body = format!(
        "--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"svc.bpmn\"\r\n\r\n{bpmn}\r\n--b--\r\n"
    );
    for f in raw["fixtures"].as_array().unwrap() {
        let name = f["name"].as_str().unwrap();
        let mut eng = TestEngine::new();
        let d = eng.handle_request("POST", "/v2/deployments", &deploy_headers, &deploy_body);
        assert_eq!(d.status, 200, "{name}: setup {}", d.body);
        for (i, st) in f["setup"].as_array().into_iter().flatten().enumerate() {
            let h = st["contentType"].as_str().map_or(String::new(), |ct| {
                json!({ "content-type": ct }).to_string()
            });
            let r = eng.handle_request(
                st["method"].as_str().unwrap(),
                st["path"].as_str().unwrap(),
                &h,
                st["body"].as_str().unwrap(),
            );
            assert_eq!(
                Some(u64::from(r.status)),
                Some(st["status"].as_u64().unwrap_or(200)),
                "{name}: setup step {i}: {}",
                r.body
            );
        }
        let headers = f["contentType"].as_str().map_or(String::new(), |ct| {
            json!({ "content-type": ct }).to_string()
        });
        let body = f["body"].as_str().unwrap().replace("{{BPMN}}", &bpmn);
        let res = eng.handle_request(
            f["method"].as_str().unwrap(),
            f["path"].as_str().unwrap(),
            &headers,
            &body,
        );
        assert_eq!(
            Some(u64::from(res.status)),
            f["status"].as_u64(),
            "{name}: {}",
            res.body
        );
        if let Some(want) = f.get("responseContentType") {
            assert_eq!(
                res.headers.get("content-type").map(String::as_str),
                want.as_str(),
                "{name}: content type"
            );
        }
        for (pointer, value) in f["expect"].as_object().into_iter().flatten() {
            let v: J = serde_json::from_str(&res.body).unwrap();
            assert_eq!(v.pointer(pointer), Some(value), "{name}: {pointer}");
        }
        let count = call(&mut eng, "POST", "/v2/process-instances/search", &json!({}));
        assert_eq!(
            json_body(&count)["page"]["totalItems"],
            f["instancesAfter"],
            "{name}: instances after"
        );
    }
}

/// Review on https://github.com/nanobpm/nano-bpm/pull/2153: native
/// `OptionalJson` treats only a zero-byte body as absent, so a
/// whitespace-only JSON body is a syntax rejection (400) before any mutation
/// — never an absent body that lets the command through.
#[test]
fn whitespace_only_optional_body_is_rejected_before_mutation() {
    let mut eng = TestEngine::new();
    deploy(&mut eng);
    let key = create(&mut eng).process_instance_key.0;
    let headers = json!({ "Content-Type": "application/json" }).to_string();
    let path = format!("/v2/process-instances/{key}/cancellation");
    for ws in [" ", "\n", " \t\r\n "] {
        let res = eng.handle_request("POST", &path, &headers, ws);
        assert_eq!(res.status, 400, "{ws:?}: {}", res.body);
        // The axum `Json` rejection text, formatted by the shared public
        // formatter exactly as the gateway's error-parity layer does (#2173).
        let syntax = serde_json::from_str::<J>(ws).expect_err("whitespace is not JSON");
        assert_eq!(
            json_body(&res)["detail"],
            nanobpmn_request_diagnostics::public_detail(&format!(
                "Failed to parse the request body as JSON: {syntax}"
            )),
            "{ws:?}: {}",
            res.body
        );
    }
    // The instance was not cancelled: a zero-byte body cancels it now.
    let res = eng.handle_request("POST", &path, &headers, "");
    assert_eq!(res.status, 204, "{}", res.body);
}

/// A two-rule UNIQUE table: `"en"` → `"hello"`, `"xx"` matches both rules and
/// so fails the hit policy.
const PICK_DMN: &str = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="pick-drg" name="drg">
  <decision id="pick" name="Pick">
    <decisionTable hitPolicy="UNIQUE">
      <input id="i" label="Lang"><inputExpression id="e" typeRef="string"><text>lang</text></inputExpression></input>
      <output id="o" name="result" typeRef="string" />
      <rule id="r0"><inputEntry id="a0"><text>"en"</text></inputEntry><outputEntry id="b0"><text>"hello"</text></outputEntry></rule>
      <rule id="r1"><inputEntry id="a"><text>"xx"</text></inputEntry><outputEntry id="b"><text>"a"</text></outputEntry></rule>
      <rule id="r2"><inputEntry id="c"><text>"xx"</text></inputEntry><outputEntry id="d"><text>"b"</text></outputEntry></rule>
    </decisionTable>
  </decision>
</definitions>"##;

/// #2163: `POST /decision-definitions/evaluation` serves the spec
/// `EvaluateDecisionResult` (by id and by key), with `output` JSON-encoded.
#[test]
fn evaluate_decision_returns_the_rest_result() {
    let mut eng = TestEngine::new();
    let res = deploy_raw(&mut eng, "pick.dmn", PICK_DMN);
    assert_eq!(res.status, 200, "{}", res.body);
    let res = call(
        &mut eng,
        "POST",
        "/v2/decision-definitions/evaluation",
        &json!({ "decisionDefinitionId": "pick", "variables": { "lang": "en" } }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    let r: models::EvaluateDecisionResult = decode(&res);
    assert_eq!(r.decision_definition_id, "pick");
    assert_eq!(r.decision_definition_name, "Pick");
    assert_eq!(r.decision_definition_version, 1);
    assert_eq!(r.decision_requirements_id, "pick-drg");
    assert_eq!(r.output, "\"hello\"");
    assert_eq!(r.tenant_id, "<default>");
    assert_eq!(r.decision_instance_key.0, r.decision_evaluation_key.0);
    assert_eq!(r.evaluated_decisions.len(), 1);
    assert_eq!(r.evaluated_decisions[0].matched_rules[0].rule_id, "r0");
    let body = json_body(&res);
    assert!(body["failureMessage"].is_null(), "{body}");

    let by_key = call(
        &mut eng,
        "POST",
        "/v2/decision-definitions/evaluation",
        &json!({ "decisionDefinitionKey": r.decision_definition_key.0, "variables": { "lang": "en" } }),
    );
    assert_eq!(by_key.status, 200, "{}", by_key.body);
    let k: models::EvaluateDecisionResult = decode(&by_key);
    assert_ne!(k.decision_evaluation_key.0, r.decision_evaluation_key.0);

    // The positional facade returns the same REST body.
    let out: J =
        serde_json::from_str(&eng.evaluate_decision("pick", r#"{"lang":"en"}"#).unwrap()).unwrap();
    assert_eq!(out["decisionDefinitionId"], "pick");
    assert_eq!(out["output"], "\"hello\"");
}

/// A failed evaluation is a 200 carrying the failure (Zeebe parity), recorded
/// as a FAILED decision instance; an unknown decision is a 404 ProblemDetail.
#[test]
fn evaluate_decision_failure_and_unknown_decision() {
    let mut eng = TestEngine::new();
    assert_eq!(deploy_raw(&mut eng, "pick.dmn", PICK_DMN).status, 200);
    let res = call(
        &mut eng,
        "POST",
        "/v2/decision-definitions/evaluation",
        &json!({ "decisionDefinitionId": "pick", "variables": { "lang": "xx" } }),
    );
    assert_eq!(res.status, 200, "{}", res.body);
    let body = json_body(&res);
    assert_eq!(body["failedDecisionDefinitionId"], "pick", "{body}");
    assert!(body["failureMessage"].as_str().is_some(), "{body}");
    let snap: J = serde_json::from_str(&eng.snapshot().unwrap()).unwrap();
    assert_eq!(snap["decisionInstances"][0]["state"], "FAILED");

    let res = call(
        &mut eng,
        "POST",
        "/v2/decision-definitions/evaluation",
        &json!({ "decisionDefinitionId": "nope" }),
    );
    assert_eq!(res.status, 404, "{}", res.body);
}

/// REST/WASM decode-error parity (#2173): the driver's request-decoding
/// rejections carry the detail of the ONE shared formatter
/// (`nanobpmn_request_diagnostics::public_detail`) the gateway's error-parity
/// layer answers with, never a surface-local prefix or raw serde wording.
#[test]
fn request_decoding_errors_use_the_shared_public_formatter() {
    use nanobpmn_request_diagnostics::{leaks, public_detail};

    let mut eng = TestEngine::new();
    deploy(&mut eng);
    let headers = json!({ "Content-Type": "application/json" }).to_string();
    for (case, body) in [
        ("missing property", json!({ "variables": {} })),
        (
            "unknown property",
            json!({ "processDefinitionId": "p", "bogus": 1 }),
        ),
        ("wrong type", json!({ "processDefinitionId": true })),
        // A non-selector field of the wrong type: the custom decoder's own
        // error, never the missing-selector rewrite (#2102).
        (
            "non-selector wrong type",
            json!({ "processDefinitionVersionTag": 42 }),
        ),
    ] {
        let raw = body.to_string();
        let res = eng.handle_request("POST", "/v2/process-instances", &headers, &raw);
        assert_eq!(res.status, 400, "{case}: {}", res.body);
        let detail = json_body(&res)["detail"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        assert!(!leaks(&detail), "{case}: {detail}");
        assert!(
            !detail.starts_with("invalid request body"),
            "{case}: {detail}"
        );
        if let Err(e) = nanobpmn_search::strict::decode_strict::<
            models::ProcessInstanceCreationInstruction,
        >(raw.as_bytes())
        {
            // Only a `oneOf` no-variant-matched failure with no selecting
            // field gets Camunda's "at least one of" wording, as on the
            // native middleware (#2102); every other decode error keeps its
            // own detail.
            let expected = nanobpmn_request_diagnostics::is_untagged_mismatch(&e)
                .then(|| {
                    nanobpmn_request_diagnostics::one_of_required_detail(
                        "POST",
                        "/v2/process-instances",
                        |f| body.get(f).is_some_and(|v| !v.is_null()),
                    )
                })
                .flatten()
                .unwrap_or_else(|| public_detail(&e));
            assert_eq!(detail, expected, "{case}");
        }
    }
}

/// #2702 review: path captures are percent-decoded once, as the server's
/// router decodes them, so an id with reserved characters round-trips; a
/// literal `+` stays a `+`.
#[test]
fn path_captures_are_percent_decoded() {
    let mut eng = TestEngine::new();
    for username in ["alice@example.com", "a+b"] {
        let res = call(
            &mut eng,
            "POST",
            "/v2/users",
            &json!({"username": username, "password": "pw"}),
        );
        assert_eq!(res.status, 201, "{username}: {}", res.body);
    }
    for (path, username) in [
        ("/v2/users/alice%40example.com", "alice@example.com"),
        ("/v2/users/alice@example.com", "alice@example.com"),
        ("/v2/users/a+b", "a+b"),
        ("/v2/users/a%2Bb", "a+b"),
        ("/v2/users/%61lice%40example.com", "alice@example.com"),
    ] {
        let res = call(&mut eng, "GET", path, &json!(null));
        assert_eq!(res.status, 200, "{path}: {}", res.body);
        assert_eq!(json_body(&res)["username"], json!(username), "{path}");
    }
}

/// #3207: with multi-tenancy disabled, a non-default tenant is rejected with
/// the shared wording — on a deployment, a signal broadcast and a decision evaluation.
#[test]
fn non_default_tenant_is_rejected_when_multi_tenancy_is_disabled() {
    let mut eng = TestEngine::new();
    let body = format!(
        "--b\r\nContent-Disposition: form-data; name=\"tenantId\"\r\n\r\nacme\r\n--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"order.bpmn\"\r\n\r\n{BPMN}\r\n--b--\r\n"
    );
    let headers = json!({ "Content-Type": "multipart/form-data; boundary=b" });
    let res = eng.handle_request("POST", "/v2/deployments", &headers.to_string(), &body);
    assert_eq!(res.status, 400, "{}", res.body);
    assert!(
        res.body.contains("multi-tenancy is disabled"),
        "{}",
        res.body
    );
    let headers = json!({ "Content-Type": "application/json" });
    let res = eng.handle_request(
        "POST",
        "/v2/signals/broadcast",
        &headers.to_string(),
        r#"{"signalName":"go","tenantId":"acme"}"#,
    );
    assert_eq!(res.status, 400, "{}", res.body);
    assert!(
        res.body.contains("multi-tenancy is disabled"),
        "{}",
        res.body
    );
    let res = eng.handle_request(
        "POST",
        "/v2/decision-definitions/evaluation",
        &headers.to_string(),
        r#"{"decisionDefinitionId":"d","tenantId":"acme"}"#,
    );
    assert_eq!(res.status, 400, "{}", res.body);
    assert!(
        res.body.contains("multi-tenancy is disabled"),
        "{}",
        res.body
    );
}

/// #3200: the documents API round-trips through `handle()`: a generated id,
/// download, a signed link that resolves (and a tampered one that does not),
/// a partial batch (207), delete, and `reset` emptying the store.
#[test]
fn documents_round_trip_through_handle() {
    let mut eng = TestEngine::new();
    let mp = json!({ "content-type": "multipart/form-data; boundary=b" }).to_string();
    let file = |name: &str, content: &str| {
        format!(
            "--b\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\n{content}\r\n"
        )
    };
    let up = eng.handle_request(
        "POST",
        "/v2/documents",
        &mp,
        &format!("{}--b--\r\n", file("file", "hello")),
    );
    assert_eq!(up.status, 201, "{}", up.body);
    let r: J = serde_json::from_str(&up.body).unwrap();
    let id = r["documentId"].as_str().unwrap().to_string();
    assert_eq!(id, "document-1");

    let get = eng.handle_request("GET", &format!("/v2/documents/{id}"), "", "");
    assert_eq!((get.status, get.body.as_str()), (200, "hello"));

    let link = eng.handle_request(
        "POST",
        &format!("/v2/documents/{id}/links"),
        &json!({ "content-type": "application/json" }).to_string(),
        "{}",
    );
    assert_eq!(link.status, 201, "{}", link.body);
    let url = json_body(&link)["url"].as_str().unwrap().to_string();
    let target = url.strip_prefix("http://localhost").unwrap();
    let served = eng.handle_request("GET", target, "", "");
    assert_eq!((served.status, served.body.as_str()), (200, "hello"));
    assert_eq!(
        served.headers.get("content-type").map(String::as_str),
        Some("text/plain")
    );
    let forged = eng.handle_request("GET", &format!("{target}x"), "", "");
    assert_eq!(forged.status, 404);

    // A file with invalid metadata fails alone.
    let batch = format!(
        "{}--b\r\nContent-Disposition: form-data; name=\"files\"; filename=\"b.txt\"\r\n\r\nx\r\n--b\r\nContent-Disposition: form-data; name=\"metadataList\"\r\n\r\n[{{}},{{\"processInstanceKey\":\"not-a-key\"}}]\r\n--b--\r\n",
        file("files", "one")
    );
    let b = eng.handle_request("POST", "/v2/documents/batch", &mp, &batch);
    assert_eq!(b.status, 207, "{}", b.body);
    let v: J = serde_json::from_str(&b.body).unwrap();
    assert_eq!(v["createdDocuments"].as_array().unwrap().len(), 1);
    assert_eq!(v["failedDocuments"][0]["fileName"], "b.txt");

    let del = eng.handle_request("DELETE", &format!("/v2/documents/{id}"), "", "");
    assert_eq!(del.status, 204);
    assert_eq!(
        eng.handle_request("GET", &format!("/v2/documents/{id}"), "", "")
            .status,
        404
    );
    assert_eq!(eng.handle_request("GET", target, "", "").status, 404);

    eng.reset();
    assert_eq!(
        eng.handle_request("GET", "/v2/documents/document-2", "", "")
            .status,
        404
    );
}

/// #3358 review: a generated id skips an id a caller supplied explicitly,
/// in a single upload and in a batch.
#[test]
fn generated_document_ids_skip_explicit_ids() {
    let mut eng = TestEngine::new();
    let mp = json!({ "content-type": "multipart/form-data; boundary=b" }).to_string();
    let part = |name: &str| {
        format!("--b\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"a.txt\"\r\n\r\nx\r\n")
    };
    let one = format!("{}--b--\r\n", part("file"));
    let explicit = eng.handle_request("POST", "/v2/documents?documentId=document-1", &mp, &one);
    assert_eq!(explicit.status, 201, "{}", explicit.body);
    let explicit = eng.handle_request("POST", "/v2/documents?documentId=document-3", &mp, &one);
    assert_eq!(explicit.status, 201, "{}", explicit.body);
    let auto = eng.handle_request("POST", "/v2/documents", &mp, &one);
    assert_eq!(auto.status, 201, "{}", auto.body);
    assert_eq!(json_body(&auto)["documentId"], "document-2");
    let batch = format!("{}{}--b--\r\n", part("files"), part("files"));
    let b = eng.handle_request("POST", "/v2/documents/batch", &mp, &batch);
    assert_eq!(b.status, 201, "{}", b.body);
    let ids: Vec<_> = json_body(&b)["createdDocuments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["documentId"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids, ["document-4", "document-5"]);
}

/// #3358 review: downloads carry the native `Content-Disposition` (the
/// sanitized stored file name), through `getDocument` and a signed link.
#[test]
fn document_downloads_carry_content_disposition() {
    let mut eng = TestEngine::new();
    let mp = json!({ "content-type": "multipart/form-data; boundary=b" }).to_string();
    let body = "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"r\\\"e.txt\"\r\n\r\nhi\r\n--b--\r\n";
    let up = eng.handle_request("POST", "/v2/documents", &mp, body);
    assert_eq!(up.status, 201, "{}", up.body);
    let id = json_body(&up)["documentId"].as_str().unwrap().to_string();
    let name = json_body(&up)["metadata"]["fileName"]
        .as_str()
        .unwrap()
        .to_string();
    let want = nanobpmn_document_store::content_disposition(&name);
    let get = eng.handle_request("GET", &format!("/v2/documents/{id}"), "", "");
    assert_eq!(get.headers.get("content-disposition"), Some(&want));
    let link = eng.handle_request(
        "POST",
        &format!("/v2/documents/{id}/links"),
        &json!({ "content-type": "application/json" }).to_string(),
        "{}",
    );
    let url = json_body(&link)["url"].as_str().unwrap().to_string();
    let served = eng.handle_request("GET", url.strip_prefix("http://localhost").unwrap(), "", "");
    assert_eq!(served.status, 200);
    assert_eq!(served.headers.get("content-disposition"), Some(&want));
}

/// #3358 review: the whole upload body is held to the shared upload limit
/// before it is buffered, and an ignored part is never kept.
#[test]
fn document_uploads_enforce_the_body_limit() {
    let mut eng = TestEngine::new();
    let mp = json!({ "content-type": "multipart/form-data; boundary=b" }).to_string();
    let limit = nanobpmn_document_store::upload_body_limit(
        nanobpmn_document_store::DEFAULT_MAX_SIZE_BYTES,
        false,
    ) as usize;
    let big = "y".repeat(limit);
    let body = format!(
        "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\nx\r\n--b\r\nContent-Disposition: form-data; name=\"junk\"\r\n\r\n{big}\r\n--b--\r\n"
    );
    let r = eng.handle_request("POST", "/v2/documents", &mp, &body);
    assert_eq!(r.status, 400, "{}", r.body);
    assert!(r.body.contains("length limit exceeded"), "{}", r.body);
    // Within the limit, an ignored part is accepted (and dropped).
    let small = format!(
        "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\nx\r\n--b\r\nContent-Disposition: form-data; name=\"junk\"\r\n\r\n{}\r\n--b--\r\n",
        "y".repeat(1024)
    );
    assert_eq!(
        eng.handle_request("POST", "/v2/documents", &mp, &small)
            .status,
        201
    );
}

/// #3358 review: expired payloads are dropped when the virtual clock moves
/// and before an upload, not held until `reset`.
#[test]
fn expired_documents_are_swept() {
    let mut eng = TestEngine::new();
    let mp = json!({ "content-type": "multipart/form-data; boundary=b" }).to_string();
    let expiring = |at: &str| {
        format!(
            "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\nx\r\n--b\r\nContent-Disposition: form-data; name=\"metadata\"\r\nContent-Type: application/json\r\n\r\n{{\"expiresAt\":\"{at}\"}}\r\n--b--\r\n"
        )
    };
    let at = |ms: i64| {
        nanobpmn_document_store::chrono::DateTime::from_timestamp_millis(ms)
            .unwrap()
            .to_rfc3339()
    };
    let now = eng.now as i64;
    let up = eng.handle_request("POST", "/v2/documents", &mp, &expiring(&at(now + 1_000)));
    assert_eq!(up.status, 201, "{}", up.body);
    assert_eq!(eng.documents.len(), 1);
    eng.advance_time(2_000.0).unwrap();
    assert_eq!(eng.documents.len(), 0, "advancing the clock sweeps");

    let now = eng.now as i64;
    let up = eng.handle_request("POST", "/v2/documents", &mp, &expiring(&at(now + 1_000)));
    assert_eq!(up.status, 201, "{}", up.body);
    eng.now += 2_000;
    let up = eng.handle_request("POST", "/v2/documents", &mp, &expiring(&at(now + 10_000)));
    assert_eq!(up.status, 201, "{}", up.body);
    assert_eq!(eng.documents.len(), 1, "an upload sweeps");
}

/// #3358 adversarial review: the batch route takes the batch body limit, so
/// a batch larger than one document's upload limit is accepted.
#[test]
fn document_batch_uses_the_batch_body_limit() {
    let mut eng = TestEngine::new();
    let mp = json!({ "content-type": "multipart/form-data; boundary=b" }).to_string();
    let single = nanobpmn_document_store::upload_body_limit(
        nanobpmn_document_store::DEFAULT_MAX_SIZE_BYTES,
        false,
    ) as usize;
    let half = "y".repeat(single / 2 + 1024);
    let part = |n: &str| {
        format!(
            "--b\r\nContent-Disposition: form-data; name=\"files\"; filename=\"{n}\"\r\n\r\n{half}\r\n"
        )
    };
    let body = format!("{}{}--b--\r\n", part("a.txt"), part("b.txt"));
    assert!(body.len() > single);
    let r = eng.handle_request("POST", "/v2/documents/batch", &mp, &body);
    assert_eq!(r.status, 201, "{}", r.body);
}

/// #3358 review: a link whose token separator is percent-encoded (`%2E`)
/// resolves, as the native `Path<String>` capture decodes it.
#[test]
fn document_link_token_is_percent_decoded() {
    let mut eng = TestEngine::new();
    let mp = json!({ "content-type": "multipart/form-data; boundary=b" }).to_string();
    let body = "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\nhi\r\n--b--\r\n";
    let up = eng.handle_request("POST", "/v2/documents", &mp, body);
    let id = json_body(&up)["documentId"].as_str().unwrap().to_string();
    let link = eng.handle_request(
        "POST",
        &format!("/v2/documents/{id}/links"),
        &json!({ "content-type": "application/json" }).to_string(),
        "{}",
    );
    let url = json_body(&link)["url"].as_str().unwrap().to_string();
    let target = url.strip_prefix("http://localhost").unwrap();
    let encoded = target.replacen('.', "%2E", 1);
    assert_ne!(encoded, target);
    let served = eng.handle_request("GET", &encoded, "", "");
    assert_eq!((served.status, served.body.as_str()), (200, "hi"));
}

/// #3358 review: parts are checked in body order, as the native handlers
/// stream them, so an early bad part wins over a later malformed tail.
#[test]
fn document_upload_errors_follow_native_part_order() {
    let mut eng = TestEngine::new();
    let mp = json!({ "content-type": "multipart/form-data; boundary=b" }).to_string();
    let tail = "--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n\r\nunterminated";
    let cases = [
        (
            "/v2/documents",
            format!("--b\r\nContent-Disposition: form-data; name=\"metadata\"\r\n\r\n{{not json\r\n{tail}"),
            "--b\r\nContent-Disposition: form-data; name=\"metadata\"\r\n\r\n{not json\r\n--b--\r\n".to_string(),
        ),
        (
            "/v2/documents",
            format!("--b\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\nx\r\n--b\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\ny\r\n{tail}"),
            "--b\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\nx\r\n--b\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\ny\r\n--b--\r\n".to_string(),
        ),
        (
            "/v2/documents/batch",
            format!("--b\r\nContent-Disposition: form-data; name=\"metadataList\"\r\n\r\n{{not json\r\n{tail}"),
            "--b\r\nContent-Disposition: form-data; name=\"metadataList\"\r\n\r\n{not json\r\n--b--\r\n".to_string(),
        ),
    ];
    for (path, malformed, wellformed) in cases {
        let early = eng.handle_request("POST", path, &mp, &wellformed);
        assert_eq!(early.status, 400, "{}", early.body);
        let r = eng.handle_request("POST", path, &mp, &malformed);
        assert_eq!((r.status, &r.body), (400, &early.body), "{path}");
    }
}
