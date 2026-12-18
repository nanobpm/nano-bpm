//! #3440: an engine authorization rejection (`403 FORBIDDEN`) keeps its
//! status and problem kind through every REST adapter family — jobs, user
//! tasks, decisions, cluster variables, deployments and messages — instead of
//! being re-derived as `500` / `400` / `503`. One denial test per family runs
//! the real handler under an unauthorized caller with enforcement on; the
//! forwarded (peer) shapes are pinned by the shared mapping tests below.

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::CallerClaims;
use nanobpmn_engine_core::identity::IdentityCommand;
use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;

use super::*;

const BPMN: &str = r#"
  <bpmn:definitions
      xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
      xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
    <bpmn:process id="denied" isExecutable="true">
      <bpmn:startEvent id="s" />
      <bpmn:parallelGateway id="fork" />
      <bpmn:serviceTask id="work">
        <bpmn:extensionElements><zeebe:taskDefinition type="denied-work" /></bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:userTask id="review">
        <bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements>
      </bpmn:userTask>
      <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="fork" />
      <bpmn:sequenceFlow id="f1" sourceRef="fork" targetRef="work" />
      <bpmn:sequenceFlow id="f2" sourceRef="fork" targetRef="review" />
    </bpmn:process>
  </bpmn:definitions>"#;

const DMN: &str = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="denied-drg" name="denied-drg">
      <decision id="denied-decision" name="denied-decision">
        <decisionTable hitPolicy="UNIQUE">
          <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
          <output id="o1" name="result" typeRef="string" />
          <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
            <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
        </decisionTable>
      </decision>
    </definitions>"##;

fn alice() -> Option<CallerClaims> {
    Some(CallerClaims::user("alice"))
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

/// The response carries the engine's `FORBIDDEN` problem, which the HTTP
/// layer (`engine_forbidden::layer`) answers with `403`, whatever variant
/// holds it.
fn assert_forbidden(what: &str, resp: &impl std::fmt::Debug) {
    let shown = format!("{resp:?}");
    assert!(
        shown.contains("status: 403") && shown.contains("title: \"FORBIDDEN\""),
        "{what}: the authorization denial must keep 403 FORBIDDEN, got {shown}"
    );
}

async fn eventually<T>(what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(v) = probe() {
            return v;
        }
        assert!(std::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// A server with `BPMN` deployed and one instance created (as internal,
/// claim-less commands), returning the instance's job and user-task keys.
async fn server_with_instance() -> (ServerImpl, u64, u64) {
    let server = enforcing_server().await;
    server
        .deploy_centralized(
            vec![("denied.bpmn".into(), BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        models::ProcessInstanceCreationInstructionById::new("denied".to_string()),
    );
    let created = server
        .create_process_instance_impl(&body)
        .await
        .expect("create");
    assert!(
        matches!(
            created,
            apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(_)
        ),
        "instance created: {created:?}"
    );
    let job = eventually("job projects", || {
        server.store.jobs().into_iter().next().map(|j| j.key)
    })
    .await;
    let task = eventually("user task projects", || {
        server.store.user_tasks().into_iter().next().map(|t| t.key)
    })
    .await;
    (server, job, task)
}

#[tokio::test]
async fn a_denied_job_completion_is_forbidden() {
    let (server, job, _) = server_with_instance().await;
    let resp = caller_scope::scope(
        alice(),
        server.complete_job_impl(
            &models::CompleteJobPathParams {
                job_key: job.to_string(),
            },
            &None,
        ),
    )
    .await
    .expect("complete");
    assert_forbidden("complete job", &resp);
}

#[tokio::test]
async fn a_denied_job_failure_and_error_are_forbidden() {
    let (server, job, _) = server_with_instance().await;
    let fail: models::JobFailRequest =
        serde_json::from_value(serde_json::json!({"retries": 0})).expect("fail body");
    let resp = caller_scope::scope(
        alice(),
        server.fail_job_impl(
            &models::FailJobPathParams {
                job_key: job.to_string(),
            },
            &Some(fail),
        ),
    )
    .await
    .expect("fail");
    assert_forbidden("fail job", &resp);
    let error: models::JobErrorRequest =
        serde_json::from_value(serde_json::json!({"errorCode": "denied"})).expect("error body");
    let resp = caller_scope::scope(
        alice(),
        server.throw_job_error_impl(
            &models::ThrowJobErrorPathParams {
                job_key: job.to_string(),
            },
            &error,
        ),
    )
    .await
    .expect("throw error");
    assert_forbidden("throw job error", &resp);
}

#[tokio::test]
async fn a_denied_user_task_assignment_is_forbidden() {
    let (server, _, task) = server_with_instance().await;
    let body: models::UserTaskAssignmentRequest =
        serde_json::from_value(serde_json::json!({"assignee": "bob"})).expect("assign body");
    let resp = caller_scope::scope(
        alice(),
        server.assign_user_task_impl(
            &models::AssignUserTaskPathParams {
                user_task_key: task.to_string(),
            },
            &body,
        ),
    )
    .await
    .expect("assign");
    assert_forbidden("assign user task", &resp);
}

#[tokio::test]
async fn a_denied_decision_evaluation_is_forbidden() {
    let server = enforcing_server().await;
    let drg = nanobpmn_engine_core::dmn::parse_dmn(DMN).expect("valid DMN");
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "denied-drg.dmn".to_string());
    server
        .deploy_resources_locally(
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![drg],
            &drg_names,
            "<default>",
        )
        .await
        .expect("dmn deploy succeeds");
    let body = models::DecisionEvaluationInstruction::DecisionEvaluationById(
        models::DecisionEvaluationById::new("denied-decision".to_string()),
    );
    let resp = caller_scope::scope(alice(), server.evaluate_decision_impl(&body))
        .await
        .expect("evaluate");
    assert_forbidden("evaluate decision", &resp);
}

#[tokio::test]
async fn a_denied_cluster_variable_write_is_forbidden() {
    let server = enforcing_server().await;
    let body: models::CreateClusterVariableRequest =
        serde_json::from_value(serde_json::json!({"name": "denied", "value": 1}))
            .expect("create body");
    let resp = caller_scope::scope(alice(), server.create_global_cluster_variable_impl(&body))
        .await
        .expect("create");
    assert_forbidden("create cluster variable", &resp);
}

#[tokio::test]
async fn a_denied_deployment_is_forbidden() {
    let server = enforcing_server().await;
    let refused = caller_scope::scope(
        alice(),
        server.deploy_centralized(
            vec![("denied.bpmn".into(), BPMN.into())],
            "<default>".into(),
        ),
    )
    .await;
    let Err((status, detail)) = refused else {
        panic!("an unauthorized deploy is refused: {refused:?}");
    };
    assert_eq!(status, 403, "the deploy keeps 403: {detail}");
    assert_forbidden(
        "deploy response",
        &forward_deploy_response(Err((status, detail))),
    );
}

/// End to end: a denied `POST /v2/deployments` through the generated router,
/// the response-contract guard and `engine_forbidden::layer` is HTTP 403 with
/// the `FORBIDDEN` problem — not the 400 variant that carries it.
#[tokio::test]
async fn a_denied_deployment_over_rest_is_http_403() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;
    const BOUNDARY: &str = "XyZdeniedDeploy";
    let app = engine_forbidden::layer(
        nanobpm_gateway_rest::server::new::<ServerImpl, ServerImpl, (), crate::RestCaller>(
            enforcing_server().await,
        )
        .layer(axum::middleware::from_fn(crate::response_contract::guard)),
    );
    let body = format!(
        "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"resources\"; \
         filename=\"denied.bpmn\"\r\nContent-Type: application/xml\r\n\r\n{BPMN}\r\n--{BOUNDARY}--\r\n"
    );
    let req = Request::builder()
        .method("POST")
        .uri("/v2/deployments")
        .header("host", "localhost:8080")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={BOUNDARY}"),
        )
        .body(Body::from(body))
        .expect("request");
    let resp = caller_scope::scope(alice(), app.oneshot(req))
        .await
        .expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body");
    let problem: serde_json::Value = serde_json::from_slice(&bytes).expect("problem json");
    assert_eq!(status.as_u16(), 403, "HTTP status: {problem}");
    assert_eq!(problem["status"], 403, "{problem}");
    assert_eq!(problem["title"], "FORBIDDEN", "{problem}");
}

/// End to end: a denied `PATCH /v2/jobs/{jobKey}` (nonempty changeset)
/// through the generated router, the response-contract guard and
/// `engine_forbidden::layer` is HTTP 403 with the `FORBIDDEN` problem.
#[tokio::test]
async fn a_denied_job_update_over_rest_is_http_403() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;
    let (server, job, _) = server_with_instance().await;
    let app = engine_forbidden::layer(
        nanobpm_gateway_rest::server::new::<ServerImpl, ServerImpl, (), crate::RestCaller>(server)
            .layer(axum::middleware::from_fn(crate::response_contract::guard)),
    );
    let req = Request::builder()
        .method("PATCH")
        .uri(format!("/v2/jobs/{job}"))
        .header("host", "localhost:8080")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"changeset":{"retries":1}}"#))
        .expect("request");
    let resp = caller_scope::scope(alice(), app.oneshot(req))
        .await
        .expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body");
    let problem: serde_json::Value = serde_json::from_slice(&bytes).expect("problem json");
    assert_eq!(status.as_u16(), 403, "HTTP status: {problem}");
    assert_eq!(problem["status"], 403, "{problem}");
    assert_eq!(problem["title"], "FORBIDDEN", "{problem}");
}

#[tokio::test]
async fn a_denied_message_publication_and_correlation_are_forbidden() {
    let server = enforcing_server().await;
    let publish: models::MessagePublicationRequest =
        serde_json::from_value(serde_json::json!({"name": "m", "correlationKey": "k"}))
            .expect("publish body");
    let resp = caller_scope::scope(alice(), server.publish_message_impl(&publish))
        .await
        .expect("publish");
    assert_forbidden("publish message", &resp);
    let correlate: models::MessageCorrelationRequest =
        serde_json::from_value(serde_json::json!({"name": "m", "correlationKey": "k"}))
            .expect("correlate body");
    let resp = caller_scope::scope(alice(), server.correlate_message_impl(&correlate))
        .await
        .expect("correlate");
    assert_forbidden("correlate message", &resp);
}

/// The forwarded (peer) shapes: a `403` outcome from a peer or a replicated
/// rejection keeps the `FORBIDDEN` problem in every shared mapping, while
/// other statuses keep their own.
#[test]
fn forwarded_forbidden_outcomes_keep_the_problem() {
    assert_forbidden(
        "or_forbidden",
        &engine_forbidden::or_forbidden(403, "no".into(), |d| problem("Peer error", 500, d)),
    );
    let other = engine_forbidden::or_forbidden(502, "x".into(), |d| problem("Peer error", 500, d));
    assert_eq!((other.status, other.title.as_str()), (500, "Peer error"));
    assert_forbidden(
        "cluster variable",
        &cluster_variable_internal((403, "no".into())),
    );
    assert_eq!(cluster_variable_internal((502, "x".into())).status, 500);
    assert_forbidden("correlate", &correlate_rejection(403, "no".into()));
    assert_eq!(
        correlate_rejection(400, "x".into()).title,
        "INVALID_ARGUMENT"
    );
    assert_eq!(deploy_error_status(deploy_error_title(403)), 403);
    assert_eq!(deploy_error_status(deploy_error_title(400)), 400);
    assert_eq!(deploy_error_status(deploy_error_title(502)), 503);
    let denied = EngineError::AuthorizationRejected {
        kind: nanobpmn_engine_core::identity::authz::AuthorizationRejectionType::Forbidden,
        message: "no".into(),
    };
    assert_eq!(publish_rejection_status(&denied), 403);
    assert_forbidden("engine_problem", &engine_problem(&denied, "Internal error"));
}

/// The peer adapter for forwarded user-task mutations reports the owner's
/// denial as `403`, not the `500` of the typed variant that carries it.
#[tokio::test]
async fn a_denied_forwarded_user_task_operation_is_403() {
    use crate::falcon::UserTaskOp;
    let (server, _, task) = server_with_instance().await;
    let key = task.to_string();
    for (op, payload) in [
        (
            UserTaskOp::Assign,
            Some(serde_json::json!({"assignee": "bob"})),
        ),
        (UserTaskOp::Complete, None),
        (UserTaskOp::Unassign, None),
        (
            UserTaskOp::Update,
            Some(serde_json::json!({"changeset": {"priority": 10}})),
        ),
    ] {
        let (status, _) =
            caller_scope::scope(alice(), server.apply_user_task_forwarded(op, &key, payload)).await;
        assert_eq!(status, 403, "forwarded {op:?}");
    }
}

/// The non-Raft retry grant keeps a denial's `403` (the console's operator
/// resolve maps it to `Forbidden`, not `NotResolvable`).
#[tokio::test]
async fn a_denied_local_job_retries_update_is_403() {
    let (server, job, _) = server_with_instance().await;
    let res = caller_scope::scope(alice(), server.update_job_retries_local(job, 1, None)).await;
    assert!(matches!(res, Err((403, _))), "got {res:?}");
}

/// #3440 review: a BUFFERED publication entering through a gateway whose hash
/// partition lives on a peer is applied there first (the dedup pre-flight).
/// The owner's authorization denial (`403`) applied nothing, so the gateway
/// answers it as `403 FORBIDDEN` — never the retryable `503` of an unknown
/// outcome — and sends the publication nowhere else: the same `messageId`
/// published afterwards by an authorized (internal) caller is fresh, not a
/// duplicate.
#[tokio::test]
async fn a_denied_buffered_publication_preflight_is_forbidden() {
    let (n0, n1) = super::subscription_placement_tests::two_node_cluster().await;
    for node in [&n0, &n1] {
        node.apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    }
    // A correlation key whose hash partition the PEER (node 0) writes, so the
    // gateway (node 1) runs the pre-flight against it.
    let key = (0..1000)
        .map(|i| format!("k{i}"))
        .find(|k| {
            let p = nanobpmn_engine_core::subscription_partition(k, 4);
            p != 0 && n1.partition_write_node(p) == 0
        })
        .expect("a key hashed to a peer-written partition");
    let body = serde_json::json!({
        "name": "m",
        "correlationKey": key,
        "timeToLive": 60_000,
        "messageId": "denied-buffered",
    });
    let publish: models::MessagePublicationRequest =
        serde_json::from_value(body).expect("publish body");
    let resp = caller_scope::scope(alice(), n1.publish_message_impl(&publish))
        .await
        .expect("publish");
    assert_forbidden("buffered publish pre-flight", &resp);
    // Check the stores directly before any retry: a retry alone cannot prove
    // it, because `resume_or_reject` would resume an already-buffered
    // publication and answer 200 too. No partition on either node buffered
    // the message, and no buffered delivery record was started.
    for (name, node) in [("owner", &n0), ("gateway", &n1)] {
        let mut buffered = 0;
        for handle in node.engine.all() {
            buffered += handle
                .with(|j| j.engine().state().buffered_messages.len())
                .await;
        }
        assert_eq!(
            buffered, 0,
            "{name}: the denied publication buffered nothing"
        );
        assert!(
            node.in_flight_buffered_deliveries().await.is_empty(),
            "{name}: the denied publication recorded no delivery"
        );
    }
    // Nothing was buffered anywhere: the same id is not a duplicate.
    let resp = n1.publish_message_impl(&publish).await.expect("publish");
    assert!(
        matches!(
            resp,
            apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_)
        ),
        "the denied publication was sent nowhere, got {resp:?}"
    );
}

/// #3440 review: a job completion FORWARDED to the real enforcing owner (no
/// scripted 403) reaches the gateway's client as `403 FORBIDDEN`: the owner's
/// falcon job handler must answer an authorization denial with 403, not 500.
#[tokio::test]
async fn a_denied_forwarded_job_completion_is_forbidden_end_to_end() {
    let (n0, n1) = super::subscription_placement_tests::two_node_cluster().await;
    for node in [&n0, &n1] {
        node.apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    }
    n0.deploy_centralized(
        vec![("denied.bpmn".into(), BPMN.into())],
        "<default>".into(),
    )
    .await
    .expect("deploy");
    // Create instances on the owner until one job lives on a partition the
    // gateway (node 1) must forward to node 0.
    let mut forwarded = None;
    for _ in 0..32 {
        let body =
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
                models::ProcessInstanceCreationInstructionById::new("denied".to_string()),
            );
        let _created = n0
            .create_process_instance_impl(&body)
            .await
            .expect("create");
        let jobs: Vec<u64> = n0.store.jobs().into_iter().map(|j| j.key).collect();
        forwarded = jobs.into_iter().find(|k| n1.remote_owner_of(*k) == Some(0));
        if forwarded.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let job = forwarded.expect("a job owned by node 0");
    let resp = caller_scope::scope(
        alice(),
        n1.complete_job_impl(
            &models::CompleteJobPathParams {
                job_key: job.to_string(),
            },
            &None,
        ),
    )
    .await
    .expect("complete");
    assert_forbidden("forwarded complete job", &resp);
}
