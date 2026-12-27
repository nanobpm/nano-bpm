//! #4083: the engine enforcement setting reconciled on a three-node Raft
//! cluster, then enforced after a partition 0 leader change.

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::CallerClaims;
use nanobpmn_engine_core::identity::{
    AuthorizationResourceType, AuthorizationSpec, IdentityCommand, OwnerType, PermissionType,
    ResourceMatcher,
};

use super::rf3_harness::{applied_barrier, await_agreed_leaders, leader_view, shutdown};
use super::*;
use crate::engine_enforcement::Step;

fn spec(
    owner: &str,
    resource_type: AuthorizationResourceType,
    perms: &[PermissionType],
) -> IdentityCommand {
    IdentityCommand::CreateAuthorization(AuthorizationSpec {
        owner_type: OwnerType::User,
        owner_id: owner.into(),
        resource_type,
        resource: ResourceMatcher::Any,
        permissions: perms.iter().copied().collect(),
    })
}

async fn write_as(gateway: &ServerImpl, user: &str, n: usize) -> Result<Arc<Vec<Event>>, Refusal> {
    Box::pin(caller_scope::scope(
        Some(CallerClaims::user(user)),
        gateway.apply_identity_command(spec(
            &format!("granted-{user}-{n}"),
            AuthorizationResourceType::Message,
            &[PermissionType::Create],
        )),
    ))
    .await
}

/// Deploys `demo` (none start -> end) through `gateway`.
async fn deploy_demo(gateway: &ServerImpl) {
    use apis::resource::CreateDeploymentResponse as Resp;
    use axum::extract::FromRequest as _;
    let bpmn = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" id="defs-demo" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="demo" isExecutable="true">
    <bpmn:startEvent id="s"><bpmn:outgoing>f</bpmn:outgoing></bpmn:startEvent>
    <bpmn:endEvent id="e"><bpmn:incoming>f</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="e" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d"><bpmndi:BPMNPlane id="pl" bpmnElement="demo">
    <bpmndi:BPMNShape id="s_di" bpmnElement="s"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="e_di" bpmnElement="e"><dc:Bounds x="200" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="f_di" bpmnElement="f"><di:waypoint x="136" y="118" /><di:waypoint x="200" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>"#;
    let boundary = "nano3954";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"demo.bpmn\"\r\n\
         Content-Type: application/xml\r\n\r\n{bpmn}\r\n--{boundary}--\r\n"
    );
    let req = axum::http::Request::builder()
        .method("POST")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(axum::body::Body::from(body))
        .expect("request builds");
    let multipart = axum::extract::Multipart::from_request(req, &())
        .await
        .expect("multipart parses");
    match Box::pin(gateway.create_deployment_impl(multipart)).await {
        Ok(Resp::Status200_TheResourcesAreDeployed(_)) => {}
        other => panic!("demo deploys: {other:?}"),
    }
}

async fn reconcile(node: &ServerImpl, desired: bool) -> Result<Step, (bool, String)> {
    Box::pin(node.reconcile_engine_enforcement_once(desired)).await
}

/// #3954: an ungranted create through `gateway` answers the engine's
/// `FORBIDDEN` problem (the HTTP layer answers it with 403), on every create
/// path: applied on a local Raft leader, forwarded to a peer leader, or
/// re-forwarded after a stale leadership. Several creates, so placement covers
/// local and forwarded partitions.
async fn assert_create_forbidden(gateway: &ServerImpl) {
    use apis::process_instance::CreateProcessInstanceResponse as Resp;
    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        models::ProcessInstanceCreationInstructionById::new("demo".to_string()),
    );
    for _ in 0..6 {
        let resp = Box::pin(caller_scope::scope(
            Some(CallerClaims::user("bob")),
            gateway.create_process_instance_impl(&body),
        ))
        .await
        .expect("create returns a response");
        match resp {
            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)
                if crate::engine_forbidden::problem_status(500, p.status, &p.title) == 403 =>
            {
                assert!(p.detail.contains("Insufficient permissions"), "{p:?}");
            }
            other => panic!("an ungranted create is not answered FORBIDDEN: {other:?}"),
        }
    }
}

/// #3954: an ungranted non-await create forwarded through
/// `forward_create_bounded` (the path `forward_create_to_leader` takes, which
/// always targets a peer leader, never `gateway` itself) answers `FORBIDDEN` at
/// once: a peer 403 is deterministic, never retried until the budget yields 503.
async fn assert_bounded_forward_forbidden(gateway: &ServerImpl) {
    use apis::process_instance::CreateProcessInstanceResponse as Resp;
    let started = std::time::Instant::now();
    let resp = Box::pin(caller_scope::scope(
        Some(CallerClaims::user("bob")),
        gateway.forward_create_bounded(
            Some("demo".to_string()),
            None,
            None,
            Vec::new(),
            None,
            None,
            None,
            None,
            "stream",
        ),
    ))
    .await;
    match resp {
        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)
            if crate::engine_forbidden::problem_status(500, p.status, &p.title) == 403 =>
        {
            assert!(p.detail.contains("Insufficient permissions"), "{p:?}");
        }
        other => panic!("a bounded-forward ungranted create is not FORBIDDEN: {other:?}"),
    }
    assert!(
        started.elapsed() < crate::write_forward_retry_budget(),
        "a peer 403 is not retried across the forward budget"
    );
}

async fn assert_enforced(nodes: [&ServerImpl; 3], gateway: &ServerImpl, n: usize) {
    applied_barrier(&nodes).await;
    assert_create_forbidden(gateway).await;
    assert_bounded_forward_forbidden(gateway).await;
    let ok = write_as(gateway, "root", n).await;
    assert!(ok.is_ok(), "an authorized write commits: {ok:?}");
    match write_as(gateway, "bob", n).await {
        Err((403, detail, _)) => assert!(detail.contains("Insufficient permissions"), "{detail}"),
        other => panic!("an unauthorized write is rejected: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_engine_enforcement_setting_enables_and_survives_a_leader_change() {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        Vec::new(),
        None,
        Node2Binary::Current,
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    assert_eq!(leader_view(&n1, 0), Some(0), "node 0 leads partition 0");

    deploy_demo(&n0).await;
    assert_eq!(reconcile(&n0, true).await, Ok(Step::NoAdministrator));
    Box::pin(n1.apply_identity_command(spec(
        "root",
        AuthorizationResourceType::Authorization,
        AuthorizationResourceType::Authorization.supported(),
    )))
    .await
    .expect("administrator grant applies");
    applied_barrier(&nodes).await;
    assert!(matches!(reconcile(&n0, true).await, Ok(Step::Enable(_))));
    assert_enforced(nodes, &n1, 0).await;

    // A new partition 0 leader sees the committed policy: nothing to do, and
    // switching it off is reported, never applied.
    rf3_transfer_leadership(nodes, 0, 1).await;
    applied_barrier(&nodes).await;
    assert_eq!(reconcile(&n1, true).await, Ok(Step::Satisfied));
    assert_eq!(reconcile(&n1, false).await, Ok(Step::CannotDisable));
    assert_enforced(nodes, &n2, 1).await;

    shutdown(nodes, handles).await;
}

/// Polls until `node` sees enforcement in force on every partition it hosts
/// (the policy reaches partitions other than 0 through the identity copies).
async fn await_effective(node: &ServerImpl) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !node.refresh_engine_enforcement_effective().await {
        assert!(
            std::time::Instant::now() < deadline,
            "enforcement never took effect on every hosted partition"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// #4092: strict mode on every node of a three-node cluster started with no
/// administrator holds ordinary client writes (REST and Falcon) everywhere,
/// still admits identity set-up, and resumes once an administrator exists
/// and the policy is in force on each node's partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_strict_mode_holds_writes_until_enforcement_is_in_force() {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        Vec::new(),
        None,
        Node2Binary::Current,
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    // `assert_enforced` creates `demo` instances; deploy it before strict
    // mode holds writes.
    deploy_demo(&n0).await;
    applied_barrier(&nodes).await;
    for node in nodes {
        node.engine_enforcement
            .configure(crate::engine_enforcement::Setting {
                desired: Some(true),
                strict: true,
            });
    }
    let publish: nano_falcon_protocol::ClientFrame = serde_json::from_value(serde_json::json!({
        "type": "publishMessage", "corr": 1, "name": "go", "correlationKey": "k"
    }))
    .expect("a publish frame");

    let leader = nodes
        .into_iter()
        .find(|n| n.writes_partition0())
        .expect("a partition 0 writer");
    assert_eq!(reconcile(leader, true).await, Ok(Step::NoAdministrator));
    for node in nodes {
        assert!(!node.refresh_engine_enforcement_effective().await);
        assert!(!crate::falcon::strict_admits(node, &publish));
    }

    // Identity set-up is not held back: an administrator is created through
    // a follower, then the writer enables the policy.
    Box::pin(n1.apply_identity_command(spec(
        "root",
        AuthorizationResourceType::Authorization,
        AuthorizationResourceType::Authorization.supported(),
    )))
    .await
    .expect("administrator grant applies");
    applied_barrier(&nodes).await;
    assert!(matches!(reconcile(leader, true).await, Ok(Step::Enable(_))));
    applied_barrier(&nodes).await;
    for node in nodes {
        await_effective(node).await;
        assert!(crate::falcon::strict_admits(node, &publish));
    }
    assert_enforced(nodes, &n2, 0).await;

    shutdown(nodes, handles).await;
}

/// Sends one console operator action through `gateway`'s generated console
/// router, behind the strict-mode middleware as in production.
#[cfg(feature = "console")]
async fn console_action(
    gateway: &ServerImpl,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (u16, String) {
    use tower::ServiceExt;
    let router = nanobpm_console_api::server::new::<ServerImpl, ServerImpl, ()>(gateway.clone())
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&gateway.engine_enforcement),
            crate::security_gate::strict_engine_enforcement,
        ))
        .layer(axum::middleware::from_fn(
            crate::security_gate::scope_rest_caller,
        ));
    let req = http::Request::builder()
        .method(method)
        .uri(format!("/console/api{path}"))
        .header("host", "localhost")
        .header("content-type", "application/json")
        .body(body.map_or_else(axum::body::Body::empty, |b| {
            axum::body::Body::from(b.to_string())
        }))
        .expect("request");
    let resp = router.oneshot(req).await.expect("infallible");
    let status = resp.status().as_u16();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// Parks an `intake` instance on an incident through `leader`, which owns its
/// partition, and returns the instance, job and incident keys. Only the owner
/// projects the partition, so the incident is read there.
#[cfg(feature = "console")]
async fn instance_with_incident(leader: &ServerImpl) -> (u64, u64, u64) {
    let (instance, _) = leader
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("create commits");
    let jobs = leader
        .activate_for_stream("do-work", "w", 10, 60_000, None)
        .await;
    let job: u64 = jobs
        .iter()
        .find(|j| j.process_instance_key.0 == instance.to_string())
        .expect("the instance's job is activated")
        .job_key
        .0
        .parse()
        .expect("numeric job key");
    leader
        .fail_job_for_stream(job, 0, "boom".to_string())
        .await
        .expect("fail the job")
        .wait()
        .await;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        let incidents = leader.store.incidents();
        if let Some(i) = incidents.iter().find(|i| i.instance_key == instance) {
            return (instance, job, i.key);
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the incident never reached the owner's read model");
}

/// #4100: what a console change gets when it must be forwarded to the node
/// leading the instance's partition while strict mode is waiting there. The
/// owner holds a forwarded client cancellation (503), but every console
/// change succeeds, exactly as on a node that leads the partition itself.
#[cfg(feature = "console")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_forwarded_console_changes_while_strict_mode_is_waiting() {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        Vec::new(),
        None,
        Node2Binary::Current,
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;

    // Node 0 creates on a partition it leads; node 1 must forward to it.
    let (instance, job, incident) = instance_with_incident(&n0).await;
    assert_eq!(n0.route_by_leader(instance), None, "node 0 leads it");
    assert_eq!(n1.route_by_leader(instance), Some(0), "node 1 forwards");

    // The job has a retry again, so the incident can be resolved.
    n0.update_job_retries_local(job, 1, None)
        .await
        .expect("retries update commits");

    for node in nodes {
        node.engine_enforcement
            .configure(crate::engine_enforcement::Setting {
                desired: Some(true),
                strict: true,
            });
        assert!(!node.refresh_engine_enforcement_effective().await);
    }

    // Control: the owner really is holding forwarded client writes. Run as the
    // REST ingress runs it: outside a client's scope the forward would be the
    // cluster's own internal work (#4575), which strict mode does not hold.
    let cancel = n1.cancel_instance_core(instance, None);
    match nano_server_raft::caller::ingress(None, cancel).await {
        CancelInstanceOutcome::Unavailable(detail) => assert!(
            detail.contains(crate::engine_enforcement::STRICT_REFUSAL),
            "{detail}"
        ),
        _ => panic!("a forwarded client cancellation is held with a 503"),
    }

    let at = |action: &str| format!("/instances/{instance}/{action}");
    let variables = serde_json::json!({
        "scopeKey": instance.to_string(), "variables": { "fixed": true }
    });
    for (method, path, body) in [
        ("PUT", at("variables"), Some(variables)),
        (
            "POST",
            at(&format!("incidents/{incident}/resolution")),
            None,
        ),
        ("POST", at("suspension"), None),
        ("POST", at("resumption"), None),
        ("POST", at("cancellation"), None),
    ] {
        let answer = console_action(&n1, method, &path, body).await;
        assert_eq!(answer, (204, String::new()), "{method} {path}");
    }
    for node in nodes {
        assert!(!node.engine_enforcement.effective(), "still waiting");
    }

    shutdown(nodes, handles).await;
}
