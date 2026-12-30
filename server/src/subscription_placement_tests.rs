use super::*;

/// A single node owning ALL 4 partitions (num_nodes = 1), so every partition
/// is local and the host pump can route subscription open/correlate across
/// them without a peer hop. This exercises the cross-partition placement
/// machinery end-to-end inside one process.
pub(super) fn single_node_multi_partition() -> ServerImpl {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    build_server_in_memory(journals, topology)
}

/// A process whose only wait state is a message intermediate catch keyed on
/// `orderId` — the canonical subscription lives on `hash(orderId) % P`, which
/// is generally a different partition than the instance.
pub(super) const MESSAGE_CATCH_BPMN: &str = r#"
      <bpmn:definitions
          xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
          xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="await-payment">
          <bpmn:startEvent id="s" />
          <bpmn:intermediateCatchEvent id="await">
            <bpmn:messageEventDefinition messageRef="Message_1" />
          </bpmn:intermediateCatchEvent>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="await" />
          <bpmn:sequenceFlow id="f1" sourceRef="await" targetRef="e" />
        </bpmn:process>
        <bpmn:message id="Message_1" name="payment-received">
          <bpmn:extensionElements>
            <zeebe:subscription correlationKey="=orderId" />
          </bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;

/// #1855 review: a deploy caller cancelled after its first poll (the
/// command is already queued on the deploy actor) must still fan the
/// definition out to every local partition. Before the detached owner, the
/// actor applied the deploy on partition 0 but nobody ran the replication,
/// and an identical retry emits no definition events, so it never repaired.
#[tokio::test]
async fn cancelled_deploy_still_replicates_to_every_partition() {
    let server = single_node_multi_partition();
    let proc = ProcessBuilder::new("cancel-deploy")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert(
        "cancel-deploy".to_string(),
        "cancel-deploy.bpmn".to_string(),
    );
    let empty = std::collections::HashMap::new();
    // Block a sibling partition's install (a rebuild's exclusive hold), so
    // the fan-out cannot finish before the caller is dropped.
    let handles = server.engine.all();
    let exclusive = handles[1].lifecycle_exclusive().await;
    {
        let mut deploy = Box::pin(server.deploy_resources_locally(
            vec![proc.clone()],
            &names,
            Vec::new(),
            &empty,
            "<default>",
        ));
        // Drive the deploy until partition 0 has applied it.
        loop {
            use std::future::Future;
            let done = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(deploy.as_mut().poll(cx).is_ready())
            })
            .await;
            assert!(!done, "the blocked sibling install must hold the deploy");
            if handles[0]
                .with(|j| j.state().processes.contains_key("cancel-deploy"))
                .await
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        // Explicitly drop the caller mid-fan-out.
        drop(deploy);
    }
    drop(exclusive);
    // An identical retry must leave every partition able to instantiate it.
    // Deploy owners are serialized (`deploy_pipeline`), so the retry
    // returns only after the cancelled owner's fan-out (if it applied
    // first) has completed — the assertions below are race-free.
    server
        .deploy_resources_locally(vec![proc], &names, Vec::new(), &empty, "<default>")
        .await
        .expect("retry deploy");
    // Bounded poll per partition: no dependence on owner scheduling.
    for handle in server.engine.all().iter() {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !handle
                .with(|j| j.state().processes.contains_key("cancel-deploy"))
                .await
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("definition missing on a partition after cancel + retry");
    }
}

#[test]
fn deploy_owner_cap_parses_with_default() {
    assert_eq!(parse_deploy_owner_cap(None), DEFAULT_DEPLOY_OWNER_CAP);
    assert_eq!(parse_deploy_owner_cap(Some("0")), DEFAULT_DEPLOY_OWNER_CAP);
    assert_eq!(parse_deploy_owner_cap(Some("x")), DEFAULT_DEPLOY_OWNER_CAP);
    assert_eq!(parse_deploy_owner_cap(Some(" 8 ")), 8);
    let max = tokio::sync::Semaphore::MAX_PERMITS;
    assert_eq!(parse_deploy_owner_cap(Some(&max.to_string())), max);
    assert_eq!(
        parse_deploy_owner_cap(Some(&(max + 1).to_string())),
        DEFAULT_DEPLOY_OWNER_CAP
    );
    // Must not panic: the parsed cap always constructs a semaphore.
    let _ = tokio::sync::Semaphore::new(parse_deploy_owner_cap(Some(&usize::MAX.to_string())));
    assert_eq!(deploy_error_status(DEPLOY_OWNERS_SATURATED), 503);
    assert_eq!(deploy_error_status("Invalid deployment"), 400);
}

/// #1932: while the fan-out is stalled, deploy owners are bounded by the
/// cap; excess deploys are shed with 503 without spawning, and every
/// admitted owner drains once the stall clears.
#[tokio::test(start_paused = true)]
async fn deploy_owner_queue_is_bounded_and_sheds_with_503() {
    const CAP: usize = 3;
    const EXTRA: usize = 2;
    let mut server = single_node_multi_partition();
    server.deploy_owners = Arc::new(tokio::sync::Semaphore::new(CAP));
    let proc = |id: &str| {
        ProcessBuilder::new(id)
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .expect("valid process")
    };
    // Stall the fan-out: a sibling partition's install blocks behind an
    // exclusive lifecycle hold (the stalled "peer").
    let handles = server.engine.all();
    let exclusive = handles[1].lifecycle_exclusive().await;
    let mut admitted = Vec::new();
    for i in 0..CAP {
        let srv = server.clone();
        let p = proc(&format!("bounded-{i}"));
        admitted.push(tokio::spawn(async move {
            let empty = std::collections::HashMap::new();
            srv.deploy_resources_locally(vec![p], &empty, Vec::new(), &empty, "<default>")
                .await
        }));
    }
    while server.deploy_owners.available_permits() > 0 {
        tokio::task::yield_now().await;
    }
    let empty = std::collections::HashMap::new();
    for i in 0..EXTRA {
        let err = server
            .deploy_resources_locally(
                vec![proc(&format!("shed-{i}"))],
                &empty,
                Vec::new(),
                &empty,
                "<default>",
            )
            .await
            .expect_err("over-cap deploy must be shed");
        assert_eq!(deploy_error_status(err.0), 503);
        assert_eq!(server.deploy_owners.available_permits(), 0);
    }
    // Shed deploys spawned nothing and applied nothing.
    assert!(
        !handles[0]
            .with(|j| j.state().processes.contains_key("shed-0"))
            .await
    );
    drop(exclusive);
    for task in admitted {
        task.await.expect("join").expect("admitted deploy succeeds");
    }
    assert_eq!(server.deploy_owners.available_permits(), CAP);
    // The queue admits again after draining.
    server
        .deploy_resources_locally(vec![proc("after")], &empty, Vec::new(), &empty, "<default>")
        .await
        .expect("deploy after drain");
}

/// #2177: definition suspension runs in a detached owner task like a
/// deploy, so it takes the same `deploy_owners` permit: when the owner
/// slots are saturated it is shed with 503 without spawning anything,
/// and the permit is returned once it completes.
#[tokio::test]
async fn definition_suspension_is_bounded_by_deploy_owner_permits() {
    let mut server = single_node_multi_partition();
    server.deploy_owners = Arc::new(tokio::sync::Semaphore::new(1));
    let held = server
        .deploy_owners
        .clone()
        .try_acquire_owned()
        .expect("one permit");
    let err = server
        .apply_definition_suspension(
            DefinitionSelection::Key {
                process_definition_key: 1,
            },
            true,
        )
        .await
        .expect_err("saturated owners must shed");
    assert_eq!(err.0, 503);
    assert_eq!(server.deploy_owners.available_permits(), 0);
    drop(held);
    // Unsaturated: admitted (404 for an unknown key), permit returned.
    let err = server
        .apply_definition_suspension(
            DefinitionSelection::Key {
                process_definition_key: 1,
            },
            true,
        )
        .await
        .expect_err("unknown key");
    assert_eq!(err.0, 404);
    assert_eq!(server.deploy_owners.available_permits(), 1);
}

/// Signed timeout updates use canonical job lookup and validation; zero is
/// a valid duration, not a transport-specific error masking an unknown job.
#[tokio::test]
async fn update_job_timeout_local_checks_job_existence_for_zero_timeout() {
    let server = single_node_multi_partition();
    let err = server
        .update_job_timeout_local(0xdead_beef, 0, None)
        .await
        .expect_err("unknown job must be rejected");
    assert_eq!(err.0, 404);
}

/// #150 (adhoc-e2e): an agentic ad-hoc process with an `outputCollection`,
/// a downstream service task `after` (so the instance parks after the
/// container completes and the collected output is observable through the
/// ordinary job-worker REST surface), and `cancelRemainingInstances`
/// and an optional `<completionCondition>` spliced in by the caller
/// (`{CANCEL}` / `{COND}`).
const ADHOC_E2E_BPMN: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="agent-e2e" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent"{CANCEL}>
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="e2e-agent" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="e2e-toolA" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:serviceTask id="toolB">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="e2e-toolB" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            {COND}
          </bpmn:adHocSubProcess>
          <bpmn:serviceTask id="after">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="e2e-after" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="after" />
          <bpmn:sequenceFlow id="f3" sourceRef="after" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

/// Activate up to 10 jobs of `job_type` through the REST job-worker path.
async fn e2e_activate(server: &ServerImpl, job_type: &str) -> Vec<models::ActivatedJobResult> {
    use apis::job::ActivateJobsResponse as JobResp;
    let mut req = models::JobActivationRequest::new(job_type.into(), 60_000, 10);
    req.request_timeout = Some(-1);
    match server
        .activate_jobs_impl(&req)
        .await
        .expect("activate jobs")
    {
        JobResp::Status200_TheListOfActivatedJobs(r) => r.jobs,
        other => panic!("expected a job list for {job_type}, got {other:?}"),
    }
}

/// Complete a job through the REST `completeJob` path, asserting 204.
async fn e2e_complete(
    server: &ServerImpl,
    job: &models::ActivatedJobResult,
    variables: serde_json::Value,
    result: Option<models::JobResultAdHocSubProcess>,
) {
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: Some(types::Nullable::Present(
            serde_json::from_value(variables).expect("variables object"),
        )),
        result: result.map(models::JobResult::JobResultAdHocSubProcess),
    };
    let path = models::CompleteJobPathParams {
        job_key: job.job_key.0.clone(),
    };
    let resp = server
        .complete_job_impl(&path, &Some(body))
        .await
        .expect("complete_job_impl returns Ok");
    assert!(
        matches!(
            resp,
            apis::job::CompleteJobResponse::Status204_TheJobWasCompletedSuccessfully
        ),
        "completing {} is 204, got {resp:?}",
        job.element_id
    );
}

/// An `adHocSubProcess` job result activating `ids`, with the given flags.
fn e2e_adhoc_result(
    ids: &[&str],
    completion_condition_fulfilled: bool,
    cancel_remaining_instances: bool,
) -> models::JobResultAdHocSubProcess {
    models::JobResultAdHocSubProcess {
        activate_elements: Some(
            ids.iter()
                .map(|id| models::JobResultActivateElement {
                    element_id: Some((*id).to_string()),
                    variables: None,
                })
                .collect(),
        ),
        is_completion_condition_fulfilled: Some(completion_condition_fulfilled),
        is_cancel_remaining_instances: Some(cancel_remaining_instances),
        r_type: Some("adHocSubProcess".to_string()),
    }
}

fn e2e_var(job: &models::ActivatedJobResult, name: &str) -> Option<serde_json::Value> {
    job.variables
        .get(name)
        .map(|v| serde_json::to_value(v).expect("variable serializes"))
}

async fn e2e_deploy_and_start(server: &ServerImpl, cancel_attr: &str, cond: &str) {
    let xml = ADHOC_E2E_BPMN
        .replace("{CANCEL}", cancel_attr)
        .replace("{COND}", cond);
    server
        .deploy_centralized(vec![("agent-e2e.bpmn".into(), xml)], "<default>".into())
        .await
        .expect("the ad-hoc e2e process deploys");
    server
        .create_for_stream(Some("agent-e2e".into()), None, Default::default())
        .await
        .expect("the instance is created and parks on the agent container");
}

/// #150: the full agentic loop through the REST job-worker surface — the
/// agent's `activateElements` result activates tools, the tools drain, the
/// agent job is re-emitted per turn carrying the collected output, and the
/// final turn completes the container, writing `outputCollection` to the
/// parent scope where the downstream task sees it.
#[tokio::test]
async fn adhoc_e2e_agent_loop_activates_drains_reemits_and_completes_with_output() {
    let server = single_node_multi_partition();
    e2e_deploy_and_start(&server, "", "").await;

    // Turn 1: the agent asks for both tools.
    let agents = e2e_activate(&server, "e2e-agent").await;
    assert_eq!(agents.len(), 1, "one agent job for the container");
    assert_eq!(
        e2e_var(&agents[0], "results"),
        Some(serde_json::json!([])),
        "the outputCollection is seeded empty"
    );
    e2e_complete(
        &server,
        &agents[0],
        serde_json::json!({}),
        Some(e2e_adhoc_result(&["toolA", "toolB"], false, false)),
    )
    .await;
    assert!(
        e2e_activate(&server, "e2e-agent").await.is_empty(),
        "no agent job while tools are in flight"
    );

    // Both tools activated as real jobs; drain them.
    let a = e2e_activate(&server, "e2e-toolA").await;
    let b = e2e_activate(&server, "e2e-toolB").await;
    assert_eq!((a.len(), b.len()), (1, 1), "both tools minted a job");
    e2e_complete(&server, &a[0], serde_json::json!({"result": "A"}), None).await;
    assert!(
        e2e_activate(&server, "e2e-agent").await.is_empty(),
        "the agent waits until every activated tool has drained"
    );
    e2e_complete(&server, &b[0], serde_json::json!({"result": "B"}), None).await;

    // Turn 2: the agent job is re-emitted with both tool outputs collected.
    let agents = e2e_activate(&server, "e2e-agent").await;
    assert_eq!(
        agents.len(),
        1,
        "the agent job re-emits after the tools drain"
    );
    let mut collected: Vec<String> = e2e_var(&agents[0], "results")
        .and_then(|v| serde_json::from_value(v).ok())
        .expect("results is a list of strings");
    collected.sort();
    assert_eq!(collected, vec!["A".to_string(), "B".to_string()]);

    // Turn 2 activates toolA once more, turn 3 then finishes the loop.
    e2e_complete(
        &server,
        &agents[0],
        serde_json::json!({}),
        Some(e2e_adhoc_result(&["toolA"], false, false)),
    )
    .await;
    let a = e2e_activate(&server, "e2e-toolA").await;
    assert_eq!(a.len(), 1);
    e2e_complete(&server, &a[0], serde_json::json!({"result": "A2"}), None).await;
    let agents = e2e_activate(&server, "e2e-agent").await;
    assert_eq!(agents.len(), 1, "a third agent turn is emitted");
    // Flag-sensitive: fulfilment plus an activation is rejected, which only
    // happens if REST forwards `isCompletionConditionFulfilled`.
    let body = models::JobCompletionRequest {
        business_id: None,
        job_lease_token: None,
        lease_token: None,
        variables: None,
        result: Some(models::JobResult::JobResultAdHocSubProcess(
            e2e_adhoc_result(&["toolA"], true, false),
        )),
    };
    let path = models::CompleteJobPathParams {
        job_key: agents[0].job_key.0.clone(),
    };
    let resp = server
        .complete_job_impl(&path, &Some(body))
        .await
        .expect("complete_job_impl returns Ok");
    assert!(
        matches!(
            resp,
            apis::job::CompleteJobResponse::Status400_TheProvidedDataIsNotValid(_)
        ),
        "fulfilled + activation must be 400, got {resp:?}"
    );
    e2e_complete(
        &server,
        &agents[0],
        serde_json::json!({}),
        Some(e2e_adhoc_result(&[], true, false)),
    )
    .await;

    // The container completed: the flow moved on to `after`, which sees the
    // outputCollection written to the process scope.
    assert!(e2e_activate(&server, "e2e-agent").await.is_empty());
    let after = e2e_activate(&server, "e2e-after").await;
    assert_eq!(
        after.len(),
        1,
        "the container completed and the flow continued"
    );
    let mut collected: Vec<String> = e2e_var(&after[0], "results")
        .and_then(|v| serde_json::from_value(v).ok())
        .expect("the outputCollection is visible downstream");
    collected.sort();
    assert_eq!(collected, vec!["A", "A2", "B"]);
}

/// Complete a job through REST and return the raw response.
async fn e2e_try_complete(
    server: &ServerImpl,
    job: &models::ActivatedJobResult,
) -> apis::job::CompleteJobResponse {
    let path = models::CompleteJobPathParams {
        job_key: job.job_key.0.clone(),
    };
    server
        .complete_job_impl(&path, &None)
        .await
        .expect("complete_job_impl returns Ok")
}

/// #150: an agent result with `isCancelRemainingInstances` completes the
/// container at the turn boundary through the REST path, and the flow moves
/// on downstream carrying the (already collected) outputCollection.
#[tokio::test]
async fn adhoc_e2e_agent_cancel_remaining_instances_completes_the_container() {
    let server = single_node_multi_partition();
    e2e_deploy_and_start(&server, "", "").await;

    let agents = e2e_activate(&server, "e2e-agent").await;
    e2e_complete(
        &server,
        &agents[0],
        serde_json::json!({}),
        Some(e2e_adhoc_result(&["toolA"], false, false)),
    )
    .await;
    let a = e2e_activate(&server, "e2e-toolA").await;
    e2e_complete(&server, &a[0], serde_json::json!({"result": "A"}), None).await;

    let agents = e2e_activate(&server, "e2e-agent").await;
    assert_eq!(agents.len(), 1, "the agent turn re-emits");
    e2e_complete(
        &server,
        &agents[0],
        serde_json::json!({}),
        Some(e2e_adhoc_result(&["toolB"], false, true)),
    )
    .await;

    // toolB was requested in the cancelling turn: if the flag were dropped,
    // toolB would activate and the container would not complete.
    assert!(
        e2e_activate(&server, "e2e-toolB").await.is_empty(),
        "isCancelRemainingInstances suppresses the turn's requested activations"
    );
    assert!(e2e_activate(&server, "e2e-agent").await.is_empty());
    let after = e2e_activate(&server, "e2e-after").await;
    assert_eq!(
        after.len(),
        1,
        "cancelRemainingInstances completed the container"
    );
    assert_eq!(
        e2e_var(&after[0], "results"),
        Some(serde_json::json!(["A"]))
    );
}

const E2E_DONE_CONDITION: &str =
    "<bpmn:completionCondition>=done = true</bpmn:completionCondition>";

/// #150: a declared `<completionCondition>` with the default
/// `cancelRemainingInstances` (true) cancels the still-running tool at the
/// integration boundary: its job can no longer be completed, and the
/// container completes without another agent turn.
#[tokio::test]
async fn adhoc_e2e_completion_condition_cancels_remaining_in_flight_tools() {
    let server = single_node_multi_partition();
    e2e_deploy_and_start(&server, "", E2E_DONE_CONDITION).await;

    let agents = e2e_activate(&server, "e2e-agent").await;
    e2e_complete(
        &server,
        &agents[0],
        serde_json::json!({}),
        Some(e2e_adhoc_result(&["toolA", "toolB"], false, false)),
    )
    .await;
    let a = e2e_activate(&server, "e2e-toolA").await;
    let b = e2e_activate(&server, "e2e-toolB").await;
    assert_eq!((a.len(), b.len()), (1, 1));
    e2e_complete(
        &server,
        &a[0],
        serde_json::json!({"result": "A", "done": true}),
        None,
    )
    .await;

    let resp = e2e_try_complete(&server, &b[0]).await;
    assert!(
        matches!(
            resp,
            apis::job::CompleteJobResponse::Status404_TheJobWithTheGivenKeyWasNotFound(_)
        ),
        "the in-flight toolB job was cancelled with the container (expected 404), got {resp:?}"
    );
    assert!(
        e2e_activate(&server, "e2e-agent").await.is_empty(),
        "no further agent turn after the condition is fulfilled"
    );
    let after = e2e_activate(&server, "e2e-after").await;
    assert_eq!(
        after.len(),
        1,
        "the container completed and the flow continued"
    );
    assert_eq!(
        e2e_var(&after[0], "results"),
        Some(serde_json::json!(["A"]))
    );
}

/// #150: with `cancelRemainingInstances="false"` the fulfilled condition is
/// latched and the container defers: the in-flight tool still completes,
/// and both outputs are collected once it drains.
#[tokio::test]
async fn adhoc_e2e_completion_condition_defers_when_cancel_remaining_is_false() {
    let server = single_node_multi_partition();
    e2e_deploy_and_start(
        &server,
        r#" cancelRemainingInstances="false""#,
        E2E_DONE_CONDITION,
    )
    .await;

    let agents = e2e_activate(&server, "e2e-agent").await;
    e2e_complete(
        &server,
        &agents[0],
        serde_json::json!({}),
        Some(e2e_adhoc_result(&["toolA", "toolB"], false, false)),
    )
    .await;
    let a = e2e_activate(&server, "e2e-toolA").await;
    let b = e2e_activate(&server, "e2e-toolB").await;
    assert_eq!((a.len(), b.len()), (1, 1));
    e2e_complete(
        &server,
        &a[0],
        serde_json::json!({"result": "A", "done": true}),
        None,
    )
    .await;
    assert!(
        e2e_activate(&server, "e2e-after").await.is_empty(),
        "the container defers while toolB is still running"
    );
    // toolB reports `done: false`: the earlier fulfillment stays latched.
    e2e_complete(
        &server,
        &b[0],
        serde_json::json!({"result": "B", "done": false}),
        None,
    )
    .await;

    assert!(e2e_activate(&server, "e2e-agent").await.is_empty());
    let after = e2e_activate(&server, "e2e-after").await;
    assert_eq!(
        after.len(),
        1,
        "the deferred container completed once toolB drained"
    );
    assert_eq!(
        e2e_var(&after[0], "results"),
        Some(serde_json::json!(["A", "B"]))
    );
}

/// Minimal agentic ad-hoc process for the gap-#3 server tests: an `agent`
/// container (JOB_WORKER variant, job type `agent-worker`) holding two
/// service-task tools `toolA`/`toolB`. Mirrors engine-core's
/// `adhoc_agent_process()` fixture in XML so the server can deploy it via the
/// ordinary REST deployment path.
const ADHOC_AGENT_BPMN: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="agent-proc" isExecutable="true">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="toolA" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:serviceTask id="toolB">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="toolB" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

#[tokio::test]
async fn rest_activate_ad_hoc_activities_mints_a_tool_job_without_the_agent_job() {
    // gap #3 (Magikcraft/nano-bpm#614): the external
    // `activateAdHocSubProcessActivities` REST endpoint must activate a named
    // tool on a running ad-hoc container independently of the agent job. This
    // exercises the full stub -> impl -> engine -> 204 wiring, not just the
    // engine seam (which the engine-core test covers).
    use apis::ad_hoc_sub_process::ActivateAdHocSubProcessActivitiesResponse as Resp;
    use apis::job::ActivateJobsResponse as JobResp;

    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("agent.bpmn".into(), ADHOC_AGENT_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("the ad-hoc agent process deploys onto every partition");

    let (_instance, _) = server
        .create_for_stream(Some("agent-proc".into()), None, Default::default())
        .await
        .expect("the instance is created and parks on the agent container");

    // Discover the container's element-instance key via its agent job, but do
    // NOT complete it — the external command must activate independently.
    let mut agent_req = models::JobActivationRequest::new("agent-worker".into(), 60_000, 10);
    agent_req.request_timeout = Some(-1);
    let container_key = match server
        .activate_jobs_impl(&agent_req)
        .await
        .expect("activate the agent job")
    {
        JobResp::Status200_TheListOfActivatedJobs(r) => {
            let job = r
                .jobs
                .into_iter()
                .next()
                .expect("an agent job is emitted for the ad-hoc container");
            job.element_instance_key.0
        }
        other => panic!("expected the agent job list, got {other:?}"),
    };

    // Happy path: activating a real tool returns 204 and mints the tool's job,
    // without consuming the still-parked agent job.
    let path = models::ActivateAdHocSubProcessActivitiesPathParams {
        ad_hoc_sub_process_instance_key: container_key,
    };
    let body = models::AdHocSubProcessActivateActivitiesInstruction::new(vec![
        models::AdHocSubProcessActivateActivityReference::new("toolA".into()),
    ]);
    let resp = server
        .activate_ad_hoc_sub_process_activities_impl(&path, &body)
        .await
        .expect("the endpoint returns a response");
    assert!(
        matches!(resp, Resp::Status204_TheAd),
        "activating a real tool is 204 No Content, got {resp:?}"
    );

    // The tool's own job now exists — proof the external activation happened.
    let mut tool_req = models::JobActivationRequest::new("toolA".into(), 60_000, 10);
    tool_req.request_timeout = Some(-1);
    let tool_jobs = match server
        .activate_jobs_impl(&tool_req)
        .await
        .expect("activate the tool job")
    {
        JobResp::Status200_TheListOfActivatedJobs(r) => r.jobs,
        other => panic!("expected the tool job list, got {other:?}"),
    };
    assert_eq!(
        tool_jobs.len(),
        1,
        "the external activation minted toolA's own job"
    );
}

#[tokio::test]
async fn rest_activate_ad_hoc_activities_maps_unknown_container_to_404() {
    // The HTTP status mapping for the two NOT_FOUND branches: a key that is
    // not a valid number, and a well-formed key naming no live container.
    // Both are 404 (Zeebe NOT_FOUND parity), routed through the engine on a
    // single node (no deployed container required).
    use apis::ad_hoc_sub_process::ActivateAdHocSubProcessActivitiesResponse as Resp;
    let server = single_node_multi_partition();
    let body = models::AdHocSubProcessActivateActivitiesInstruction::new(vec![
        models::AdHocSubProcessActivateActivityReference::new("toolA".into()),
    ]);

    for bad in ["not-a-key", "999999999"] {
        let path = models::ActivateAdHocSubProcessActivitiesPathParams {
            ad_hoc_sub_process_instance_key: bad.to_string(),
        };
        let resp = server
            .activate_ad_hoc_sub_process_activities_impl(&path, &body)
            .await
            .expect("the endpoint returns a response");
        assert!(
            matches!(resp, Resp::Status404_TheAd(_)),
            "unknown container key {bad:?} maps to 404, got {resp:?}"
        );
    }
}

#[tokio::test]
async fn rest_activate_ad_hoc_activities_maps_empty_activation_to_400() {
    // gap #3 (Magikcraft/nano-bpm#614): the REST schema permits an empty
    // `elements` array, but an empty activation with no `cancelRemaining`
    // must NOT implicitly complete the parked container — it is rejected as
    // INVALID_ARGUMENT (HTTP 400), and the agent job stays parked.
    use apis::ad_hoc_sub_process::ActivateAdHocSubProcessActivitiesResponse as Resp;
    use apis::job::ActivateJobsResponse as JobResp;

    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("agent.bpmn".into(), ADHOC_AGENT_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("the ad-hoc agent process deploys onto every partition");

    server
        .create_for_stream(Some("agent-proc".into()), None, Default::default())
        .await
        .expect("the instance is created and parks on the agent container");

    let mut agent_req = models::JobActivationRequest::new("agent-worker".into(), 60_000, 10);
    agent_req.request_timeout = Some(-1);
    let container_key = match server
        .activate_jobs_impl(&agent_req)
        .await
        .expect("activate the agent job")
    {
        JobResp::Status200_TheListOfActivatedJobs(r) => {
            r.jobs
                .into_iter()
                .next()
                .expect("an agent job is emitted for the ad-hoc container")
                .element_instance_key
                .0
        }
        other => panic!("expected the agent job list, got {other:?}"),
    };

    // Empty elements + no cancel: rejected 400, not silently 204-completed.
    let path = models::ActivateAdHocSubProcessActivitiesPathParams {
        ad_hoc_sub_process_instance_key: container_key,
    };
    let body = models::AdHocSubProcessActivateActivitiesInstruction::new(Vec::new());
    let resp = server
        .activate_ad_hoc_sub_process_activities_impl(&path, &body)
        .await
        .expect("the endpoint returns a response");
    assert!(
        matches!(resp, Resp::Status400_TheProvidedDataIsNotValid(_)),
        "an empty activation with no cancel maps to 400, got {resp:?}"
    );

    // The container is still alive — a subsequent real activation succeeds,
    // proving the rejected empty request did not complete it.
    let real = models::AdHocSubProcessActivateActivitiesInstruction::new(vec![
        models::AdHocSubProcessActivateActivityReference::new("toolA".into()),
    ]);
    let resp2 = server
        .activate_ad_hoc_sub_process_activities_impl(&path, &real)
        .await
        .expect("the endpoint returns a response");
    assert!(
        matches!(resp2, Resp::Status204_TheAd),
        "activating a real tool after the rejected empty request is 204, got {resp2:?}"
    );
}

#[tokio::test]
async fn rest_activate_ad_hoc_activities_maps_unknown_activity_id_to_404() {
    // A well-formed, live ad-hoc container but an element id that the
    // container does not contain: the engine's AdHocUnknownElement branch
    // must surface as 404 (NOT_FOUND parity), and the container stays parked.
    use apis::ad_hoc_sub_process::ActivateAdHocSubProcessActivitiesResponse as Resp;
    use apis::job::ActivateJobsResponse as JobResp;

    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("agent.bpmn".into(), ADHOC_AGENT_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("the ad-hoc agent process deploys onto every partition");

    server
        .create_for_stream(Some("agent-proc".into()), None, Default::default())
        .await
        .expect("the instance is created and parks on the agent container");

    let mut agent_req = models::JobActivationRequest::new("agent-worker".into(), 60_000, 10);
    agent_req.request_timeout = Some(-1);
    let container_key = match server
        .activate_jobs_impl(&agent_req)
        .await
        .expect("activate the agent job")
    {
        JobResp::Status200_TheListOfActivatedJobs(r) => {
            r.jobs
                .into_iter()
                .next()
                .expect("an agent job is emitted for the ad-hoc container")
                .element_instance_key
                .0
        }
        other => panic!("expected the agent job list, got {other:?}"),
    };

    // Unknown activity id in a live container: 404, not 500.
    let path = models::ActivateAdHocSubProcessActivitiesPathParams {
        ad_hoc_sub_process_instance_key: container_key,
    };
    let body = models::AdHocSubProcessActivateActivitiesInstruction::new(vec![
        models::AdHocSubProcessActivateActivityReference::new("no-such-tool".into()),
    ]);
    let resp = server
        .activate_ad_hoc_sub_process_activities_impl(&path, &body)
        .await
        .expect("the endpoint returns a response");
    assert!(
        matches!(resp, Resp::Status404_TheAd(_)),
        "an unknown activity id maps to 404, got {resp:?}"
    );

    // The container is untouched — a subsequent real activation still succeeds.
    let real = models::AdHocSubProcessActivateActivitiesInstruction::new(vec![
        models::AdHocSubProcessActivateActivityReference::new("toolA".into()),
    ]);
    let resp2 = server
        .activate_ad_hoc_sub_process_activities_impl(&path, &real)
        .await
        .expect("the endpoint returns a response");
    assert!(
        matches!(resp2, Resp::Status204_TheAd),
        "activating a real tool after the unknown-id rejection is 204, got {resp2:?}"
    );
}

#[tokio::test]
async fn deploy_rejects_linked_resource_missing_resource_type_with_400() {
    // Magikcraft/nano-bpm#767: a `zeebe:linkedResource` omitting the
    // Zeebe-required `resourceType` was silently dropped (deploy 200, empty
    // `linkedResources` header at activation). Real Zeebe rejects the
    // deployment with INVALID_ARGUMENT -> HTTP 400; Nano must match. The
    // deploy path turns the parser's validation error into a 400 with an
    // actionable problem detail, not a 200 that discards the link.
    const BPMN_MISSING_RESOURCE_TYPE: &str = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="agent-proc">
              <bpmn:startEvent id="s" />
              <bpmn:serviceTask id="run-agent">
                <bpmn:extensionElements>
                  <zeebe:taskDefinition type="run-agent" />
                  <zeebe:linkedResources>
                    <zeebe:linkedResource resourceId="x.md" bindingType="latest" linkName="prompt" />
                  </zeebe:linkedResources>
                </bpmn:extensionElements>
              </bpmn:serviceTask>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="run-agent" />
              <bpmn:sequenceFlow id="b" sourceRef="run-agent" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;

    let server = single_node_multi_partition();
    let (status, detail) = server
        .deploy_centralized(
            vec![("agent.bpmn".into(), BPMN_MISSING_RESOURCE_TYPE.into())],
            "<default>".into(),
        )
        .await
        .expect_err("a linkedResource missing resourceType must be rejected, not silently dropped");
    assert_eq!(status, 400, "Zeebe maps INVALID_ARGUMENT to HTTP 400");
    assert!(
        detail.contains("run-agent") && detail.contains("resourceType"),
        "the problem detail names the offending task and attribute, got: {detail}"
    );
}

#[test]
fn deploy_rejection_problem_detail_matches_zeebe_invalid_argument_shape() {
    // Magikcraft/nano-bpm#793: deploying invalid BPMN must surface a
    // structured rejection whose `ProblemDetail.title` is Zeebe/C8's
    // `INVALID_ARGUMENT` (with the actionable message in `detail`). Clients
    // such as `c8ctl watch` key on that title to render the deployment error;
    // a non-parity title (the old "Invalid BPMN") is unrecognised, so the
    // rejection is swallowed and the watch hangs to its timeout. A
    // client-side rejection is HTTP 400 → `INVALID_ARGUMENT`; an
    // infrastructure failure (e.g. 502 owner-unreachable) is not a bad
    // argument and keeps a generic title.
    let bad = deploy_problem(400, "Failed to parse 'bad.bpmn': no process.".to_string());
    assert_eq!(
        bad.title, "INVALID_ARGUMENT",
        "a 400 deploy rejection uses Zeebe's INVALID_ARGUMENT title"
    );
    assert_eq!(bad.status, 400, "Zeebe maps INVALID_ARGUMENT to HTTP 400");
    assert!(
        bad.detail.contains("bad.bpmn"),
        "the actionable message is preserved in `detail`, got: {}",
        bad.detail
    );
    assert_eq!(
        bad.instance, "/v2/deployments",
        "the C8 REST ProblemDetail shape sets `instance` to the deployments endpoint path"
    );

    let unreachable = deploy_problem(502, "deploy-partition owner unreachable".to_string());
    assert_ne!(
        unreachable.title, "INVALID_ARGUMENT",
        "an infrastructure failure is not a client INVALID_ARGUMENT"
    );
    assert_eq!(unreachable.status, 502);
}

#[test]
fn forward_deploy_response_keeps_http_status_consistent_with_body() {
    // Magikcraft/nano-bpm#793 (forward path): a forwarded deploy can fail
    // either as a client-side rejection (400 → INVALID_ARGUMENT) or as an
    // infrastructure failure (e.g. 502 partition-0 owner unreachable). The
    // handler must not mislabel an infra failure as HTTP 400 — the HTTP
    // status must match `ProblemDetail.status`, or clients that key off the
    // HTTP status break. The `/v2/deployments` endpoint models only 400 and
    // 503 errors, so any non-400 forward failure surfaces as a 503.
    use apis::resource::CreateDeploymentResponse as Resp;

    let rejected = forward_deploy_response(Err((
        400,
        "Failed to parse 'bad.bpmn': no process.".to_string(),
    )));
    match rejected {
        Resp::Status400_TheProvidedDataIsNotValid(pd) => {
            assert_eq!(pd.status, 400, "HTTP 400 body carries status 400");
            assert_eq!(
                pd.title, "INVALID_ARGUMENT",
                "a forwarded client rejection keeps the INVALID_ARGUMENT title"
            );
            assert!(pd.detail.contains("bad.bpmn"));
        }
        other => panic!("a 400 forward rejection must map to the 400 response, got: {other:?}"),
    }

    let unreachable =
        forward_deploy_response(Err((502, "deploy-partition owner unreachable".to_string())));
    match unreachable {
        Resp::Status503_TheServiceIsCurrentlyUnavailable(pd) => {
            assert_eq!(
                pd.status, 503,
                "an infra failure surfaces as HTTP 503 with a matching body status, not a 400/502 mismatch"
            );
            assert!(
                pd.detail.contains("owner unreachable"),
                "the actionable message is preserved, got: {}",
                pd.detail
            );
        }
        other => {
            panic!("a non-400 forward failure must map to the 503 response, got: {other:?}")
        }
    }
}

#[tokio::test]
async fn deploy_rejects_invalid_bpmn_with_invalid_argument_parity() {
    // Magikcraft/nano-bpm#793 (end-to-end over the centralized deploy path):
    // genuinely invalid BPMN is rejected as HTTP 400 with an actionable
    // detail, and the REST handler surfaces that rejection with Zeebe's
    // `INVALID_ARGUMENT` title so a watching client can render it.
    const NOT_BPMN: &str = "<not-bpmn>this is not a BPMN document</not-bpmn>";

    let server = single_node_multi_partition();
    let (status, detail) = server
        .deploy_centralized(
            vec![("bad.bpmn".into(), NOT_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect_err("a resource that is not a BPMN process must be rejected");
    assert_eq!(status, 400, "Zeebe maps INVALID_ARGUMENT to HTTP 400");

    // The REST handler wraps the `(status, detail)` from the deploy path into
    // the client-facing ProblemDetail via `deploy_problem` — assert that same
    // mapping here so the parity title is guaranteed on the wire.
    let pd = deploy_problem(status, detail);
    assert_eq!(
        pd.title, "INVALID_ARGUMENT",
        "invalid BPMN surfaces as INVALID_ARGUMENT for c8ctl-watch parity"
    );
    assert!(
        pd.detail.contains("bad.bpmn"),
        "the rejection names the offending resource, got: {}",
        pd.detail
    );
}

/// A REST publication request carrying the Zeebe buffering options.
fn buffered_publication(
    name: &str,
    correlation_key: &str,
    time_to_live: Option<i64>,
    message_id: Option<&str>,
) -> models::MessagePublicationRequest {
    models::MessagePublicationRequest {
        name: name.to_string(),
        correlation_key: Some(correlation_key.to_string()),
        time_to_live,
        message_id: message_id.map(Into::into),
        variables: None,
        tenant_id: None,
        business_id: None,
    }
}

/// #1943 (red-first): `timeToLive` on `POST /v2/messages/publication` is
/// threaded through the cluster publish into the engine, so a message
/// published BEFORE its instance exists is buffered on the hash partition
/// and correlates to the instance created afterwards (cross-partition).
#[tokio::test]
async fn rest_publish_with_time_to_live_buffers_for_a_later_instance() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let order = "order-buffered-1943".to_string();
    let resp = server
        .publish_message_impl(&buffered_publication(
            "payment-received",
            &order,
            Some(60_000),
            None,
        ))
        .await
        .expect("handler returns response");
    assert!(
        matches!(
            resp,
            apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_)
        ),
        "got {resp:?}"
    );
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.clone()));
    let (instance_key, _) = server
        .create_for_stream(Some("await-payment".into()), None, variables)
        .await
        .expect("create succeeds");
    let (_vars, completed) = server
        .await_completion_for_stream(instance_key, None, Some(2000), Default::default())
        .await;
    assert!(
        completed,
        "the buffered message correlates to the instance created after it"
    );
}

/// #2147: a cross-partition correlation stays searchable, with its
/// definition attribution, after a below-floor reseed of the message
/// shard (reset, engine-state seed, archive replay) while its owning
/// instance lives on the other shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_shard_correlation_is_searchable_after_a_message_shard_reseed() {
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Search;
    let dir = std::env::temp_dir().join(format!(
        "nano-2147-cross-shard-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let shards: Vec<(u64, Arc<nano_server_storage::readstore::ReadStore>)> = journals
        .iter()
        .map(|j| {
            let pid = j.partition_id();
            let path = dir.join(format!("read-model-{pid}.sqlite"));
            let shard = nano_server_storage::readstore::ReadStore::open(Some(&path)).unwrap();
            (pid, Arc::new(shard))
        })
        .collect();
    let store = Arc::new(ReadModel::from_shards(shards.clone()));
    let server = build_server(journals, store, topology);
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");

    // Correlate instances until one lands its history row on a shard that
    // does not host the owning instance (the subscription partition is
    // the correlation key's hash, the instance partition is steered).
    let search = |server: ServerImpl| async move {
        let Search::Status200_TheCorrelatedMessageSubscriptionsSearchResult(r) = server
            .search_correlated_message_subscriptions_impl(&None)
            .await
            .expect("search returns")
        else {
            panic!("expected a search result");
        };
        r.items
    };
    let mut target = None;
    for i in 0..16 {
        let order = format!("order-2147-{i}");
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(order.clone()));
        let (instance_key, _) = server
            .create_for_stream(Some("await-payment".into()), None, variables)
            .await
            .expect("create succeeds");
        let mut completed = false;
        for _ in 0..50 {
            let published = server
                .publish_message_impl(&buffered_publication(
                    "payment-received",
                    &order,
                    None,
                    None,
                ))
                .await
                .expect("publish returns");
            assert!(matches!(
                published,
                apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_)
            ));
            let (_vars, done) = server
                .await_completion_for_stream(instance_key, None, Some(100), Default::default())
                .await;
            if done {
                completed = true;
                break;
            }
        }
        assert!(completed, "the instance consumes the message");
        let ik = instance_key;
        let mut found = None;
        for _ in 0..200 {
            found = shards.iter().find_map(|(pid, shard)| {
                let row = shard
                    .correlated_message_subscriptions()
                    .into_iter()
                    .find(|r| r.instance_key == ik)?;
                let hosts = shard.process_instances().iter().any(|p| p.key == ik);
                (!hosts).then_some((*pid, row.message_key, row.subscription_key))
            });
            let visible = search(server.clone())
                .await
                .iter()
                .any(|r| r.process_instance_key.0 == ik.to_string());
            if found.is_some() && visible {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        if let Some(f) = found {
            target = Some((ik, f));
            break;
        }
    }
    let (ik, (pid, message_key, subscription_key)) =
        target.expect("some correlation lands on a shard without its instance");
    let definition_key = server
        .store
        .process_definitions()
        .into_iter()
        .find(|d| d.process_id == "await-payment")
        .expect("deployed")
        .key
        .to_string();

    // Below-floor reseed of the message shard. Its live engine state holds
    // nothing for the completed instance, so an empty state seeds it.
    let (_, shard) = shards.iter().find(|(p, _)| *p == pid).unwrap();
    shard.reset_for_reseed().unwrap();
    assert!(shard.correlated_message_subscriptions().is_empty());
    shard
        .seed_from_engine_state(&nanobpmn_engine_core::State::default())
        .unwrap();
    shard.replay_terminal_archive().unwrap();

    let items = search(server.clone()).await;
    let item = items
        .iter()
        .find(|r| r.process_instance_key.0 == ik.to_string())
        .expect("the correlation is searchable after the reseed");
    assert_eq!(item.message_key.0, message_key.to_string());
    assert_eq!(item.subscription_key.0, subscription_key.to_string());
    assert_eq!(item.process_definition_id, "await-payment");
    assert_eq!(
        item.process_definition_key,
        types::Nullable::Present(models::ProcessDefinitionKey(definition_key))
    );
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1943: without `timeToLive` (REST default 0) a publish is still
/// correlate-and-drop — a later instance stays parked.
#[tokio::test]
async fn rest_publish_without_time_to_live_is_not_buffered() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let order = "order-unbuffered-1943".to_string();
    for ttl in [None, Some(0)] {
        let resp = server
            .publish_message_impl(&buffered_publication("payment-received", &order, ttl, None))
            .await
            .expect("handler returns response");
        assert!(matches!(
            resp,
            apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_)
        ));
    }
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order));
    let (instance_key, _) = server
        .create_for_stream(Some("await-payment".into()), None, variables)
        .await
        .expect("create succeeds");
    let (_vars, completed) = server
        .await_completion_for_stream(instance_key, None, Some(300), Default::default())
        .await;
    assert!(!completed, "an unbuffered publish was dropped");
}

/// #1943: a `messageId` still buffered for the same name + correlation
/// key is 409 ALREADY_EXISTS (Zeebe parity); a different id, or a TTL-0
/// (never buffered) republish, is accepted; a negative TTL is 400; and
/// once the clock tick expires the buffered message the id is free again.
#[tokio::test]
async fn rest_publish_duplicate_message_id_is_409_until_expiry() {
    use apis::message::PublishMessageResponse as Resp;
    let server = single_node_multi_partition();
    let publish = |ttl: Option<i64>, id: Option<&'static str>| {
        let server = server.clone();
        async move {
            server
                .publish_message_impl(&buffered_publication("m-1943", "k-1943", ttl, id))
                .await
                .expect("handler returns response")
        }
    };
    assert!(matches!(
        publish(Some(60_000), Some("id-1")).await,
        Resp::Status200_TheMessageWasPublished(_)
    ));
    let duplicate = publish(Some(60_000), Some("id-1")).await;
    let Resp::Status409_AMessageWithTheSameMessageIdIsStillBuffered(problem) = &duplicate else {
        panic!("a still-buffered messageId must be 409, got {duplicate:?}");
    };
    assert_eq!(problem.status, 409);
    assert!(matches!(
        publish(Some(60_000), Some("id-2")).await,
        Resp::Status200_TheMessageWasPublished(_)
    ));
    // TTL 0 never buffers, so its id never conflicts.
    for _ in 0..2 {
        assert!(matches!(
            publish(None, Some("id-unbuffered")).await,
            Resp::Status200_TheMessageWasPublished(_)
        ));
    }
    assert!(matches!(
        publish(Some(-1), None).await,
        Resp::Status400_TheProvidedDataIsNotValid(_)
    ));

    // The existing timer tick expires the buffered message (#1874 sweep),
    // freeing its id.
    let later = now_millis() + 120_000;
    server.clock_tick(TickPath::Local, later, true).await;
    let expired = server
        .engine
        .all()
        .iter()
        .map(|h| h.with(|j| j.engine().state().buffered_messages.len()));
    let mut remaining = 0;
    for count in expired {
        remaining += count.await;
    }
    assert_eq!(remaining, 0, "the tick expired every buffered message");
    assert!(matches!(
        publish(Some(60_000), Some("id-1")).await,
        Resp::Status200_TheMessageWasPublished(_)
    ));
}

#[tokio::test]
async fn cross_partition_message_catch_completes_via_the_pump() {
    let server = single_node_multi_partition();
    assert_eq!(server.engine.all().len(), 4, "node owns all 4 partitions");
    assert!(!server.engine.is_single());

    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("the message-catch process deploys onto every partition");

    // Create instances with unique correlation keys until one lands on a
    // partition DIFFERENT from where its subscription is canonically placed —
    // the cross-partition case the host pump must stitch together. Each
    // instance carries a unique key, so a later publish matches exactly one.
    let mut chosen: Option<(String, nanobpmn_engine_core::Key)> = None;
    for i in 0..64u32 {
        let order = format!("order-{i}");
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(order.clone()));
        let (key, completed) = server
            .create_for_stream(Some("await-payment".into()), None, variables)
            .await
            .expect("create succeeds");
        assert!(!completed, "the instance parks at the message catch");
        let p_inst = nanobpmn_engine_core::partition_of(key);
        let p_sub = nanobpmn_engine_core::subscription_partition(&order, 4);
        if p_sub != p_inst {
            chosen = Some((order, key));
            break;
        }
    }
    let (order, instance_key) =
        chosen.expect("a cross-partition placement appears within 64 creates");

    // Publishing the message must (a) reach the subscription partition where
    // the pump routed the Open, match the canonical sub, and (b) route the
    // resulting correlation back to the instance partition to advance and
    // complete the parked token.
    let (_message_key, correlated) = server
        .correlate_message_local(
            "payment-received".into(),
            order.clone(),
            std::collections::BTreeMap::new(),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("correlation with a valid business id");
    assert_eq!(
        correlated,
        Some(instance_key),
        "the publish correlates the cross-partition parked instance"
    );

    let (_vars, completed) = server
        .await_completion_for_stream(instance_key, None, Some(2000), Default::default())
        .await;
    assert!(
        completed,
        "the instance completes after the cross-partition correlation is routed back"
    );
}

/// #1602 (red-first): a REST `createProcessInstance` carrying an
/// `operationReference` on the instruction stamps it on EVERY record the
/// create produces — the `ProcessInstanceCreated` and the whole element
/// cascade — journaled as record envelopes, exactly like Zeebe's generic
/// propagation (#1556). The create's cross-partition subscription routing
/// inherits the same reference.
///
/// Disk-backed (segmented shared writer): the assertion reads the journaled
/// record envelopes, not just the in-memory engine output, so it proves the
/// reference survives persistence.
#[tokio::test]
async fn rest_create_stamps_operation_reference_on_every_record() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-1602-create-ref-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 4, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);

    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("the message-catch process deploys onto every partition");

    const REF: i64 = 0x1602;
    let mut instruction =
        models::ProcessInstanceCreationInstructionById::new("await-payment".to_string());
    instruction.operation_reference = Some(REF);
    instruction.variables = Some(std::collections::HashMap::from([(
        "orderId".to_string(),
        types::Object(serde_json::Value::String("order-1602".to_string())),
    )]));
    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        instruction,
    );
    let resp = server
        .create_process_instance_impl(&body)
        .await
        .expect("create returns a response");
    let apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(result) =
            resp
        else {
            panic!("create must succeed: {resp:?}");
        };
    let instance_key: u64 = result
        .process_instance_key
        .0
        .parse()
        .expect("numeric instance key");

    // Every journaled record of the create cascade carries REF. The deploy
    // records (unreferenced) prove the stamp is the create's, not a blanket
    // partition-wide tag.
    drop(server);
    let records: Vec<nanobpmn_engine_core::Record> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
        })
        .flat_map(|p| seglog::read_segment_records(&p).unwrap())
        .collect();

    let create_records: Vec<_> = records
        .iter()
        .filter(|r| r.event.instance_key() == Some(instance_key))
        .collect();
    assert!(
        create_records
            .iter()
            .any(|r| matches!(r.event, Event::ProcessInstanceCreated { .. })),
        "the create produced the instance: {create_records:?}"
    );
    for record in &create_records {
        assert_eq!(
            record.operation_reference,
            Some(REF),
            "every record of the create cascade carries the reference: {record:?}"
        );
    }
    assert!(
        records.iter().any(|r| r.operation_reference.is_none()),
        "the unreferenced deploy records prove the stamp is the create's own"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// #1863 (red-first): the cancel, resolve-incident and job-update batch
/// endpoints must EXECUTE their per-item engine command — before #1863 each
/// only minted a tracking record and returned 200, leaving every instance
/// running, every incident open and every job untouched — and every record
/// a per-item command journals carries the batch request's
/// `operationReference`. Disk-backed: asserts the persisted envelopes.
#[tokio::test]
async fn batch_operations_execute_and_stamp_operation_reference() {
    use apis::batch_operation::GetBatchOperationResponse as GetResp;
    use nanobpmn_engine_core::{IncidentState, ProcessInstanceState};

    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-1863-batch-exec-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 4, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);
    server
        .deploy_centralized(
            vec![("work-then-wait.bpmn".into(), SERVICE_THEN_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("the service-task process deploys");

    let mut instances = Vec::new();
    for i in 0..2 {
        let mut instruction =
            models::ProcessInstanceCreationInstructionById::new("work-then-wait".to_string());
        instruction.variables = Some(std::collections::HashMap::from([(
            "orderId".to_string(),
            types::Object(serde_json::Value::String(format!("order-1863-{i}"))),
        )]));
        let body =
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
                instruction,
            );
        let apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(result) =
                server.create_process_instance_impl(&body).await.expect("create")
            else {
                panic!("create must succeed");
            };
        instances.push(result.process_instance_key.0.parse::<u64>().expect("key"));
    }

    // Poll a read-model predicate (projection is asynchronous).
    async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
        for _ in 0..500 {
            if ok() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for: {what}");
    }
    let settle = |key: String| {
        let server = server.clone();
        async move {
            let path = models::GetBatchOperationPathParams {
                batch_operation_key: key,
            };
            for _ in 0..500 {
                let GetResp::Status200_TheBatchOperationWasFound(r) =
                    server.get_batch_operation_impl(&path).await.unwrap()
                else {
                    panic!("batch must be found");
                };
                if r.state != models::BatchOperationStateEnum::Active {
                    return r.state;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("batch never settled");
        }
    };
    eventually("both jobs project", || {
        server
            .store
            .jobs()
            .iter()
            .filter(|j| instances.contains(&j.instance_key))
            .count()
            == 2
    })
    .await;

    // Raise an incident on the first instance: activate its job and fail it
    // with no retries left.
    let activated = server
        .activate_for_stream("work", "w", 10, 60_000, None)
        .await;
    let failing = activated
        .iter()
        .find(|j| j.process_instance_key.0 == instances[0].to_string())
        .expect("first instance's job activates")
        .job_key
        .0
        .clone();
    let mut fail = models::JobFailRequest::new();
    fail.retries = Some(0);
    let resp = server
        .fail_job_impl(&models::FailJobPathParams { job_key: failing }, &Some(fail))
        .await
        .expect("fail");
    assert!(
        matches!(resp, apis::job::FailJobResponse::Status204_TheJobIsFailed),
        "fail must succeed: {resp:?}"
    );
    eventually("the incident projects", || {
        server
            .store
            .incidents()
            .iter()
            .any(|i| i.instance_key == instances[0] && i.state == IncidentState::Active)
    })
    .await;

    // --- Job update batch: every matched job gets the new retries. ---
    const JOB_REF: i64 = 0x0018_6301;
    let mut changeset = models::JobChangeset::new();
    changeset.retries = Some(types::Nullable::Present(7));
    let mut job_req = models::JobBatchUpdateRequest::new(
        crate::clustered_startup_tests::work_job_filter(),
        changeset,
    );
    job_req.operation_reference = Some(JOB_REF);
    let apis::job::UpdateJobsBatchOperationResponse::Status200_TheBatchOperationWasCreated(created) =
        server
            .update_jobs_batch_operation_impl(&job_req)
            .await
            .expect("job batch")
    else {
        panic!("job batch must be created");
    };
    assert_eq!(
        settle(created.batch_operation_key).await,
        models::BatchOperationStateEnum::Completed
    );
    eventually("every job carries the batch's retries", || {
        server
            .store
            .jobs()
            .iter()
            .filter(|j| instances.contains(&j.instance_key))
            .all(|j| j.retries == 7)
    })
    .await;

    // --- Priority batch (#4663): applied to every job, and to nothing else.
    // Any 32-bit integer is valid, so one outside 0..=100 is used. ---
    let mut changeset = models::JobChangeset::new();
    changeset.priority = Some(types::Nullable::Present(-250));
    let apis::job::UpdateJobsBatchOperationResponse::Status200_TheBatchOperationWasCreated(created) =
        server
            .update_jobs_batch_operation_impl(&models::JobBatchUpdateRequest::new(
                crate::clustered_startup_tests::work_job_filter(),
                changeset,
            ))
            .await
            .expect("priority batch")
    else {
        panic!("priority batch must be created");
    };
    let priority_key = created.batch_operation_key;
    assert_eq!(
        settle(priority_key.clone()).await,
        models::BatchOperationStateEnum::Completed
    );
    let GetResp::Status200_TheBatchOperationWasFound(priority_batch) = server
        .get_batch_operation_impl(&models::GetBatchOperationPathParams {
            batch_operation_key: priority_key,
        })
        .await
        .unwrap()
    else {
        panic!("priority batch must be found");
    };
    assert_eq!(priority_batch.operations_total_count, 2);
    assert_eq!(priority_batch.operations_failed_count, 0);
    assert_eq!(priority_batch.operations_completed_count, 2);
    eventually("every job carries the batch's priority", || {
        server
            .store
            .jobs()
            .iter()
            .filter(|j| instances.contains(&j.instance_key))
            .all(|j| j.priority == Some(-250) && j.retries == 7)
    })
    .await;

    // --- Resolve-incident batch: the open incident is resolved. ---
    const RESOLVE_REF: i64 = 0x0018_6302;
    let mut resolve_req = models::ProcessInstanceIncidentResolutionBatchOperationRequest::new(
        models::ProcessInstanceFilter::new(),
    );
    resolve_req.operation_reference = Some(RESOLVE_REF);
    let apis::process_instance::ResolveIncidentsBatchOperationResponse::Status200_TheBatchOperationRequestWasCreated(created) =
            server
                .resolve_incidents_batch_operation_impl(&resolve_req)
                .await
                .expect("resolve batch")
        else {
            panic!("resolve batch must be created");
        };
    assert_eq!(
        settle(created.batch_operation_key).await,
        models::BatchOperationStateEnum::Completed
    );
    eventually("the incident is resolved", || {
        server
            .store
            .incidents()
            .iter()
            .filter(|i| i.instance_key == instances[0])
            .all(|i| i.state == IncidentState::Resolved)
    })
    .await;

    // --- Job timeout batch: every matched job's deadline is moved. ---
    // A timeout only applies to an ACTIVATED job: the second job is still
    // activated from above; re-activate the failed one (its incident is
    // resolved and the batch gave it retries).
    const TIMEOUT_REF: i64 = 0x0018_6304;
    let mut activated_count = 0;
    for _ in 0..200 {
        activated_count += server
            .activate_for_stream("work", "w", 10, 60_000, None)
            .await
            .len();
        if activated_count >= 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(activated_count, 1, "the failed job re-activates");
    let mut changeset = models::JobChangeset::new();
    changeset.timeout = Some(types::Nullable::Present(3_600_000));
    let mut timeout_req = models::JobBatchUpdateRequest::new(
        crate::clustered_startup_tests::work_job_filter(),
        changeset,
    );
    timeout_req.operation_reference = Some(TIMEOUT_REF);
    let apis::job::UpdateJobsBatchOperationResponse::Status200_TheBatchOperationWasCreated(created) =
        server
            .update_jobs_batch_operation_impl(&timeout_req)
            .await
            .expect("timeout batch")
    else {
        panic!("timeout batch must be created");
    };
    let timeout_key = created.batch_operation_key;
    let timeout_state = settle(timeout_key.clone()).await;
    let GetResp::Status200_TheBatchOperationWasFound(timeout_batch) = server
        .get_batch_operation_impl(&models::GetBatchOperationPathParams {
            batch_operation_key: timeout_key,
        })
        .await
        .unwrap()
    else {
        panic!("timeout batch must be found");
    };
    assert_eq!(timeout_state, models::BatchOperationStateEnum::Completed);
    assert_eq!(timeout_batch.operations_total_count, 2);

    // --- Priority-only batch: each item runs the single-job update's
    // eligibility check per item, so a terminal (COMPLETED) job FAILS
    // with the same reason as `PATCH /v2/jobs/{key}` while an eligible job
    // completes — never a blanket success over every matched job. ---
    let first_job = server
        .store
        .jobs()
        .iter()
        .find(|j| j.instance_key == instances[0])
        .expect("first instance's job")
        .key;
    let resp = server
        .complete_job_impl(
            &models::CompleteJobPathParams {
                job_key: first_job.to_string(),
            },
            &None,
        )
        .await
        .expect("complete");
    assert!(
        matches!(
            resp,
            apis::job::CompleteJobResponse::Status204_TheJobWasCompletedSuccessfully
        ),
        "complete must succeed: {resp:?}"
    );
    eventually("the first job projects COMPLETED", || {
        server
            .store
            .jobs()
            .iter()
            .any(|j| j.key == first_job && j.state == nanobpmn_engine_core::JobState::Completed)
    })
    .await;
    let single = server
        .update_job_impl(
            &models::UpdateJobPathParams {
                job_key: first_job.to_string(),
            },
            &serde_json::from_value(serde_json::json!({ "changeset": { "priority": 0 } }))
                .expect("update body"),
        )
        .await
        .expect("single update");
    let single_detail = match single {
        apis::job::UpdateJobResponse::Status404_TheJobWithTheJobKeyIsNotFound(p) => p.detail,
        other => panic!("PATCH priority 0 on a completed job must 404: {other:?}"),
    };
    let mut changeset = models::JobChangeset::new();
    changeset.priority = Some(types::Nullable::Present(0));
    let apis::job::UpdateJobsBatchOperationResponse::Status200_TheBatchOperationWasCreated(created) =
        server
            .update_jobs_batch_operation_impl(&models::JobBatchUpdateRequest::new(
                crate::clustered_startup_tests::work_job_filter(),
                changeset,
            ))
            .await
            .expect("priority-0 batch")
    else {
        panic!("priority-0 batch must be created");
    };
    let zero_key = created.batch_operation_key;
    settle(zero_key.clone()).await;
    let GetResp::Status200_TheBatchOperationWasFound(zero_batch) = server
        .get_batch_operation_impl(&models::GetBatchOperationPathParams {
            batch_operation_key: zero_key.clone(),
        })
        .await
        .unwrap()
    else {
        panic!("priority-0 batch must be found");
    };
    assert_eq!(zero_batch.operations_total_count, 2);
    assert_eq!(zero_batch.operations_completed_count, 1);
    assert_eq!(zero_batch.operations_failed_count, 1);
    let zero_key: u64 = zero_key.parse().expect("batch key");
    let failed: Vec<(u64, String)> = {
        let inner = server
            .batch_operations
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        inner.ops[&zero_key]
            .items
            .iter()
            .filter_map(|i| i.error_message.clone().map(|e| (i.item_key, e)))
            .collect()
    };
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].0, first_job);
    assert_eq!(
        failed[0].1, single_detail,
        "batch reason == single PATCH reason"
    );

    // --- Cancel batch: every ACTIVE *and SUSPENDED* root instance is
    // cancelled (`spec/process-instances.yaml`: "only ACTIVE and SUSPENDED
    // root instances can be cancelled"). Suspend one first so a selected
    // suspended root is proven to be cancelled, not silently skipped. ---
    assert!(matches!(
        server.suspend_instance_core(instances[1], None).await,
        TransitionInstanceOutcome::Ok
    ));
    eventually("the second instance is suspended", || {
        server
            .store
            .process_instance(instances[1])
            .is_some_and(|i| i.state == ProcessInstanceState::Suspended)
    })
    .await;
    const CANCEL_REF: i64 = 0x0018_6303;
    let mut cancel_req = models::ProcessInstanceCancellationBatchOperationRequest::new(
        models::ProcessInstanceFilter::new(),
    );
    cancel_req.operation_reference = Some(CANCEL_REF);
    let apis::process_instance::CancelProcessInstancesBatchOperationResponse::Status200_TheBatchOperationRequestWasCreated(created) =
            server
                .cancel_process_instances_batch_operation_impl(&cancel_req)
                .await
                .expect("cancel batch")
        else {
            panic!("cancel batch must be created");
        };
    assert_eq!(
        settle(created.batch_operation_key).await,
        models::BatchOperationStateEnum::Completed
    );
    eventually("every instance is terminated", || {
        instances.iter().all(|k| {
            server
                .store
                .process_instance(*k)
                .is_some_and(|i| i.state == ProcessInstanceState::Terminated)
        })
    })
    .await;

    drop(server);
    let records: Vec<nanobpmn_engine_core::Record> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
        })
        .flat_map(|p| seglog::read_segment_records(&p).unwrap())
        .collect();
    let refs_of = |pred: &dyn Fn(&Event) -> bool| -> Vec<Option<i64>> {
        records
            .iter()
            .filter(|r| pred(&r.event))
            .map(|r| r.operation_reference)
            .collect()
    };
    let retries = refs_of(&|e| matches!(e, Event::JobRetriesUpdated { .. }));
    assert_eq!(retries, vec![Some(JOB_REF); 2], "job-update records");
    let timeouts = refs_of(&|e| matches!(e, Event::JobTimeoutUpdated { .. }));
    assert_eq!(timeouts, vec![Some(TIMEOUT_REF); 2], "job-timeout records");
    let resolved = refs_of(&|e| matches!(e, Event::IncidentResolved { .. }));
    assert_eq!(
        resolved,
        vec![Some(RESOLVE_REF)],
        "incident-resolution records"
    );
    let terminated = refs_of(&|e| matches!(e, Event::ProcessInstanceTerminated { .. }));
    assert_eq!(
        terminated,
        vec![Some(CANCEL_REF); 2],
        "cancellation records"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// #1606 (red-first): the by-key instance mutations — set-variables,
/// suspend, resume and cancellation — forward their request's
/// `operationReference` through the codegen override, the `*_core` and the
/// `_ref` funnel, so every record each one journals carries ITS reference.
/// Before #1606 the overrides passed only `path_params` and the reference
/// was silently dropped. Disk-backed: asserts the persisted envelopes.
#[tokio::test]
async fn rest_instance_mutations_stamp_operation_reference_on_every_record() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-1606-mutation-ref-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 4, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);

    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("the message-catch process deploys onto every partition");

    let mut instruction =
        models::ProcessInstanceCreationInstructionById::new("await-payment".to_string());
    instruction.variables = Some(std::collections::HashMap::from([(
        "orderId".to_string(),
        types::Object(serde_json::Value::String("order-1606".to_string())),
    )]));
    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        instruction,
    );
    let resp = server
        .create_process_instance_impl(&body)
        .await
        .expect("create returns a response");
    let apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(result) =
            resp
        else {
            panic!("create must succeed: {resp:?}");
        };
    let key_str = result.process_instance_key.0.clone();
    let instance_key: u64 = key_str.parse().expect("numeric instance key");

    const SET_REF: i64 = 0x0016_0601;
    const SUSPEND_REF: i64 = 0x0016_0602;
    const RESUME_REF: i64 = 0x0016_0603;
    const CANCEL_REF: i64 = 0x0016_0604;

    let mut set = models::SetVariableRequest::new(std::collections::HashMap::from([(
        "fixed".to_string(),
        types::Object(serde_json::Value::Bool(true)),
    )]));
    set.operation_reference = Some(SET_REF);
    let resp = server
        .create_element_instance_variables_impl(
            &models::CreateElementInstanceVariablesPathParams {
                element_instance_key: key_str.clone(),
            },
            &set,
        )
        .await
        .expect("set-variables returns a response");
    assert!(
            matches!(
                resp,
                apis::element_instance::CreateElementInstanceVariablesResponse::Status204_TheVariablesWereUpdated
            ),
            "set-variables must succeed: {resp:?}"
        );

    let resp = server
        .suspend_process_instance_impl(
            &models::SuspendProcessInstancePathParams {
                process_instance_key: key_str.clone(),
            },
            &Some(models::SuspendProcessInstanceRequest {
                operation_reference: Some(SUSPEND_REF),
            }),
        )
        .await
        .expect("suspend returns a response");
    assert!(
            matches!(
                resp,
                apis::process_instance::SuspendProcessInstanceResponse::Status204_TheProcessInstanceIsSuspended
            ),
            "suspend must succeed: {resp:?}"
        );

    let resp = server
        .resume_process_instance_impl(
            &models::ResumeProcessInstancePathParams {
                process_instance_key: key_str.clone(),
            },
            &Some(models::ResumeProcessInstanceRequest {
                operation_reference: Some(RESUME_REF),
            }),
        )
        .await
        .expect("resume returns a response");
    assert!(
            matches!(
                resp,
                apis::process_instance::ResumeProcessInstanceResponse::Status204_TheProcessInstanceIsResumed
            ),
            "resume must succeed: {resp:?}"
        );

    // Journal contents per segment file, in file order. Captured before the
    // cancel so the cancellation's records are identified independently of
    // their stamp: they are exactly the per-file suffix appended after it.
    let read_journal =
        || -> std::collections::BTreeMap<std::path::PathBuf, Vec<nanobpmn_engine_core::Record>> {
            std::fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().path())
                .filter(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
                })
                .map(|p| {
                    let recs = seglog::read_segment_records(&p).unwrap();
                    (p, recs)
                })
                .collect()
        };
    // The create is answered before its subscription open is routed
    // (`answer_and_route_create`), so wait on the publication gate for the
    // open to land first; otherwise its routed records could fall into the
    // post-cancel suffix and be misattributed to the cancellation.
    assert_ne!(
        server
            .publication_gate
            .wait(
                "payment-received",
                "order-1606",
                std::time::Duration::from_secs(10),
            )
            .await,
        crate::publication_gate::GateWait::TimedOut,
        "the create's subscription open must be routed before the baseline"
    );
    // Likewise the resume's handshake (#1949) is routed to the message
    // partition asynchronously; wait for its confirmation record so it
    // cannot fall into the post-cancel suffix either.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !read_journal().values().flatten().any(|r| {
        matches!(
            &r.event,
            Event::MessageSubscriptionResumed { instance_key: k, .. } if *k == instance_key
        )
    }) {
        assert!(
            std::time::Instant::now() < deadline,
            "the resume handshake was never confirmed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let before_cancel: std::collections::BTreeMap<_, usize> = read_journal()
        .into_iter()
        .map(|(p, recs)| (p, recs.len()))
        .collect();

    let resp = server
        .cancel_process_instance_impl(
            &models::CancelProcessInstancePathParams {
                process_instance_key: key_str.clone(),
            },
            &Some(models::CancelProcessInstanceRequest {
                operation_reference: Some(CANCEL_REF),
            }),
        )
        .await
        .expect("cancel returns a response");
    assert!(
            matches!(
                resp,
                apis::process_instance::CancelProcessInstanceResponse::Status204_TheProcessInstanceIsCanceled
            ),
            "cancel must succeed: {resp:?}"
        );

    // The cancel funnel routes the subscription teardown (the
    // `CloseMessageSubscription` to the canonical message partition) on a
    // spawned task that holds its own server clone, so neither the 204 nor
    // dropping `server` means the routed records are journaled. Wait for
    // the routed close's durable tombstone (`RoutedDeliveryRecorded` with
    // `close_tombstone` for the closed subscription) before snapshotting,
    // so the suffix assertion below provably covers the routed records too.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let recs: Vec<nanobpmn_engine_core::Record> =
            read_journal().into_values().flatten().collect();
        let closing: Vec<u64> = recs
            .iter()
            .filter_map(|r| match &r.event {
                Event::MessageSubscriptionClosing {
                    subscription_key,
                    instance_key: k,
                    ..
                } if *k == instance_key => Some(*subscription_key),
                _ => None,
            })
            .collect();
        let routed = !closing.is_empty()
            && closing.iter().all(|sk| {
                recs.iter().any(|r| {
                    matches!(
                        &r.event,
                        Event::RoutedDeliveryRecorded {
                            subscription_key: Some(s),
                            close_tombstone: true,
                            ..
                        } if s == sk
                    )
                })
            });
        if routed {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the cancel's routed subscription teardown was never journaled: {recs:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    drop(server);
    let journal = read_journal();
    let records: Vec<nanobpmn_engine_core::Record> = journal.values().flatten().cloned().collect();
    let refs_of = |pred: &dyn Fn(&Event) -> bool| -> Vec<Option<i64>> {
        records
            .iter()
            .filter(|r| r.event.instance_key() == Some(instance_key) && pred(&r.event))
            .map(|r| r.operation_reference)
            .collect()
    };

    for (what, refs, want) in [
        (
            "set-variables",
            refs_of(&|e| {
                matches!(e, Event::VariablesUpdated { .. }) && format!("{e:?}").contains("fixed")
            }),
            SET_REF,
        ),
        (
            "suspend",
            refs_of(&|e| matches!(e, Event::ProcessInstanceSuspended { .. })),
            SUSPEND_REF,
        ),
        (
            "resume",
            refs_of(&|e| matches!(e, Event::ProcessInstanceResumed { .. })),
            RESUME_REF,
        ),
        (
            "cancel",
            refs_of(&|e| matches!(e, Event::ProcessInstanceTerminated { .. })),
            CANCEL_REF,
        ),
    ] {
        assert!(!refs.is_empty(), "{what} journaled no record: {records:?}");
        assert!(
            refs.iter().all(|r| *r == Some(want)),
            "every {what} record carries its request's reference: {refs:?}"
        );
    }
    // Every record the cancel cascade journaled carries CANCEL_REF (the
    // terminations of tokens, subscriptions, … not just the terminal event).
    // The cascade is selected by journal position (everything appended
    // after the pre-cancel snapshot), not by its stamp, so a record with a
    // missing or wrong reference cannot hide from the assertion.
    let cancel_cascade: Vec<&nanobpmn_engine_core::Record> = journal
        .iter()
        .flat_map(|(p, recs)| recs.iter().skip(before_cancel.get(p).copied().unwrap_or(0)))
        .collect();
    assert!(
        cancel_cascade.len() > 1,
        "the cancel cascade journals more than the terminal event: {cancel_cascade:?}"
    );
    assert!(
        cancel_cascade
            .iter()
            .all(|r| r.operation_reference == Some(CANCEL_REF)),
        "every record the cancel appended carries CANCEL_REF: {cancel_cascade:?}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// #1600 (#1556 step 4, red-first): a publish carrying an
/// `operationReference` stamps it on EVERY record the publish produces —
/// including the records produced on OTHER partitions by the routed
/// follow-up commands (the canonical subscription open on the hash
/// partition, the routed correlation back on the instance partition).
/// Upstream Zeebe leaves those cross-partition records unreferenced
/// (camunda/camunda#67542); Nano carries the reference end to end.
///
/// Disk-backed (segmented shared writer): the assertion reads the journaled
/// record envelopes, not just the in-memory engine output, so it proves the
/// reference survives persistence on every partition the cascade touched.
#[tokio::test]
async fn cross_partition_publish_stamps_operation_reference_on_every_partition() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-1600-routed-ref-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 4, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);

    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("the message-catch process deploys onto every partition");

    // Park an instance whose canonical subscription lives on a DIFFERENT
    // partition: the Opening is routed there (a cross-partition follow-up).
    let mut chosen: Option<(String, nanobpmn_engine_core::Key)> = None;
    for i in 0..64u32 {
        let order = format!("order-{i}");
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(order.clone()));
        let (key, completed) = server
            .create_for_stream(Some("await-payment".into()), None, variables)
            .await
            .expect("create succeeds");
        assert!(!completed, "the instance parks at the message catch");
        let p_inst = nanobpmn_engine_core::partition_of(key);
        let p_sub = nanobpmn_engine_core::subscription_partition(&order, 4);
        if p_sub != p_inst {
            chosen = Some((order, key));
            break;
        }
    }
    let (order, instance_key) =
        chosen.expect("a cross-partition placement appears within 64 creates");
    let p_inst = nanobpmn_engine_core::partition_of(instance_key);
    let p_sub = nanobpmn_engine_core::subscription_partition(&order, 4);

    // Publish WITH an operationReference: the local apply on the
    // subscription partition, the routed correlation back on the instance
    // partition — every record, everywhere — must carry it.
    const REF: i64 = 0x1600;
    let (_message_key, correlated) = server
        .correlate_message_local(
            "payment-received".into(),
            order.clone(),
            std::collections::BTreeMap::new(),
            None,
            None,
            Some(REF),
            None,
        )
        .await
        .expect("correlation with a valid business id");
    assert_eq!(correlated, Some(instance_key));
    let (_vars, completed) = server
        .await_completion_for_stream(instance_key, None, Some(2000), Default::default())
        .await;
    assert!(completed, "the routed correlation completes the instance");

    // Every journaled record of the publish cascade carries REF. The
    // publish's own records (`MessagePublished` + the match record on the
    // subscription partition) and the routed `CorrelateMessageSubscription`
    // records on the instance partition are disjoint from the deploy and
    // create records, which carry NO reference.
    drop(server);
    let records: Vec<nanobpmn_engine_core::Record> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
        })
        .flat_map(|p| seglog::read_segment_records(&p).unwrap())
        .collect();

    let publish_records: Vec<_> = records
        .iter()
        .filter(|r| matches!(r.event, Event::MessagePublished { .. }))
        .collect();
    assert!(
        !publish_records.is_empty(),
        "the publish mints a MessagePublished record"
    );
    for record in &publish_records {
        assert_eq!(
            record.operation_reference,
            Some(REF),
            "MessagePublished on the publishing partition carries the reference: {record:?}"
        );
    }

    // The routed correlation's records on the INSTANCE partition: the
    // token advance + completion produced by the routed
    // `CorrelateMessageSubscription` follow-up.
    let instance_partition_records: Vec<_> = records
        .iter()
        .filter(|r| r.event.instance_key() == Some(instance_key))
        .collect();
    let completion = instance_partition_records
        .iter()
        .find(|r| matches!(r.event, Event::ProcessInstanceCompleted { .. }))
        .expect("the routed correlation completes the instance");
    assert_eq!(
        completion.operation_reference,
        Some(REF),
        "the completion produced by the ROUTED follow-up carries the reference: {completion:?}"
    );
    // The create's own records (parked at the catch) predate the publish:
    // they carry NO reference — proving the stamp is the publish's, not a
    // blanket partition-wide tag.
    let created = instance_partition_records
        .iter()
        .find(|r| matches!(r.event, Event::ProcessInstanceCreated { .. }))
        .expect("the create produced the instance");
    assert_eq!(
        created.operation_reference, None,
        "the create's records are unreferenced: {created:?}"
    );
    assert!(
        instance_partition_records
            .iter()
            .any(|r| r.operation_reference == Some(REF)),
        "partition {p_inst} journaled referenced records from the routed follow-up"
    );
    // And the subscription partition journaled the publish's own records
    // with the reference too.
    assert!(
        records.iter().any(|r| r.operation_reference == Some(REF)
            && matches!(
                r.event,
                Event::MessageCorrelated { .. } | Event::RemoteMessageCorrelation { .. }
            )),
        "partition {p_sub} journaled the referenced match record"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cross_partition_cancel_disarms_the_canonical_subscription() {
    // Cancelling an instance whose catch subscription is canonically placed
    // on another partition must disarm that remote record (routing a
    // CloseMessageSubscription), so a later publish on the key correlates
    // nothing — no token is advanced on the terminated instance.
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");

    let mut chosen: Option<(String, nanobpmn_engine_core::Key)> = None;
    for i in 0..64u32 {
        let order = format!("cancel-{i}");
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(order.clone()));
        let (key, completed) = server
            .create_for_stream(Some("await-payment".into()), None, variables)
            .await
            .expect("create succeeds");
        assert!(!completed, "the instance parks at the message catch");
        if nanobpmn_engine_core::subscription_partition(&order, 4)
            != nanobpmn_engine_core::partition_of(key)
        {
            chosen = Some((order, key));
            break;
        }
    }
    let (order, instance_key) =
        chosen.expect("a cross-partition placement appears within 64 creates");

    // Cancel and synchronously drive the resulting routing (production
    // fire-and-forgets the Close), disarming the canonical subscription.
    let (events, commit) = server
        .engine
        .by_key(instance_key)
        .with(move |engine| {
            engine.apply_command_at(Command::cancel_instance(instance_key), now_millis())
        })
        .await
        .expect("cancel succeeds");
    commit.wait().await;
    server
        .drive_subscription_routing(events.to_vec(), None)
        .await;

    // The canonical subscription is gone, so the publish finds no match.
    let (_message_key, correlated) = server
        .correlate_message_local(
            "payment-received".into(),
            order.clone(),
            std::collections::BTreeMap::new(),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("correlation with a valid business id");
    assert_eq!(
        correlated, None,
        "the publish correlates nothing after the remote subscription is disarmed"
    );
}

/// #1582 (crash window): the pipelined non-Raft stream path acks before
/// fsync, so its cross-partition routing must wait for the SOURCE write to
/// become durable. A source that never persists (writer gone unacked — the
/// crash case) must route nothing, otherwise a peer durably records a close
/// identity the source then loses and a reused delivery key is silently
/// deduped. Once durable, the same follow-up routes.
#[tokio::test]
async fn pipelined_routing_is_gated_on_source_durability() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let mut chosen: Option<(u64, nanobpmn_engine_core::Key)> = None;
    for i in 0..64u32 {
        let order = format!("gate-{i}");
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(order.clone()));
        let (key, _) = server
            .create_for_stream(Some("await-payment".into()), None, variables)
            .await
            .expect("create succeeds");
        let sub = nanobpmn_engine_core::subscription_partition(&order, 4);
        if sub != nanobpmn_engine_core::partition_of(key) {
            chosen = Some((sub, key));
            break;
        }
    }
    let (sub_partition, instance_key) =
        chosen.expect("a cross-partition placement appears within 64 creates");
    let armed = || {
        let handle = server
            .engine_handle_for(sub_partition)
            .expect("subscription partition is local");
        async move {
            handle
                .with(move |j| {
                    j.state().message_subscriptions.values().any(|s| {
                        s.instance_key == instance_key
                            && s.state == nanobpmn_engine_core::MessageSubscriptionState::Open
                    })
                })
                .await
        }
    };
    // `create_for_stream` answers at source durability, before its detached
    // routing task opens the subscription: wait (bounded) for it to arm.
    let mut is_armed = false;
    for _ in 0..200 {
        if armed().await {
            is_armed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(is_armed, "the routed subscription is armed");

    let (events, commit) = server
        .engine
        .by_key(instance_key)
        .with(move |engine| {
            engine.apply_command_at(Command::cancel_instance(instance_key), now_millis())
        })
        .await
        .expect("cancel succeeds");
    commit.wait().await;

    // The source write never becomes durable: nothing may be routed.
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let (caller, routing) = server.route_after_durable(&events, Commit::from_ack(rx), None);
    drop(tx);
    let routed = routing.expect("cancel emits a routable close").await;
    assert!(!routed.expect("gate task"), "no routing before durability");
    assert!(
        !caller.wait_durable().await,
        "the caller sees the same outcome"
    );
    assert!(
        armed().await,
        "the close was withheld from the peer partition"
    );

    // The same follow-up routes once the source is durable.
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let (caller, routing) = server.route_after_durable(&events, Commit::from_ack(rx), None);
    tx.send(()).expect("gate listening");
    assert!(routing.expect("routable").await.expect("gate task"));
    assert!(caller.wait_durable().await);
    assert!(
        !armed().await,
        "the durable close disarmed the subscription"
    );
}

/// #1582 (cancellation window): the create's actor round-trip, commit wait,
/// and post-commit routing all run inside ONE detached owner task
/// ([`ServerImpl::submit_create_detached`]), so a caller that is cancelled
/// (drops its observation) at ANY point — even while the command is still
/// queued on the engine actor, whose dropped reply receiver does NOT stop
/// the queued apply — cannot strand a persisted create without its routing.
/// Model the cancelled caller by dropping the observation receiver before
/// the create is submitted: the instance must still be created and its
/// cross-partition subscription still routed open.
#[tokio::test]
async fn create_routing_survives_cancellation_before_submission() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");

    // Find a correlation key whose canonical subscription partition differs
    // from the partition the create will land on, so the opening follow-up
    // is genuinely routable.
    let create_partition = server.engine.for_create().stats().partition;
    let mut chosen: Option<String> = None;
    for i in 0..256u32 {
        let order = format!("orphan-{i}");
        if nanobpmn_engine_core::subscription_partition(&order, 4) != create_partition {
            chosen = Some(order);
            break;
        }
    }
    let order = chosen.expect("a cross-partition correlation key exists");

    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.clone()));
    // The caller is CANCELLED immediately: it never observes the outcome.
    let accounting = CreateAccounting::enter(&server, 0);
    let rx = server.submit_create_detached(
        accounting,
        move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some("await-payment".into()), None, None)?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    variables,
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        },
        None,
    );
    drop(rx);

    // The detached owner still applied the create, awaited durability, and
    // routed the subscription open to its canonical partition.
    let sub_partition = nanobpmn_engine_core::subscription_partition(&order, 4);
    let handle = server
        .engine_handle_for(sub_partition)
        .expect("subscription partition is local");
    let mut armed = false;
    for _ in 0..100 {
        let found = handle
            .with({
                let order = order.clone();
                move |j| {
                    j.state().message_subscriptions.values().any(|s| {
                        s.correlation_key == order
                            && s.state == nanobpmn_engine_core::MessageSubscriptionState::Open
                    })
                }
            })
            .await;
        if found {
            armed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        armed,
        "the detached owner routed the subscription open after the caller was cancelled"
    );
}

/// #1582: a detached create whose apply FAILS still answers its observer
/// with the error (nothing was written, so nothing routes) — the detached
/// owner must not swallow rejections.
#[tokio::test]
async fn detached_create_reports_apply_errors() {
    let server = single_node_multi_partition();
    let accounting = CreateAccounting::enter(&server, 0);
    let rx = server.submit_create_detached(
        accounting,
        move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some("not-deployed".into()), None, None)?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    std::collections::BTreeMap::new(),
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        },
        None,
    );
    let err = match ServerImpl::observe_create(rx).await {
        Ok(_) => panic!("an unknown process id is rejected"),
        Err(err) => err,
    };
    assert_eq!(err.0, 500, "the apply error reaches the observer");
    assert!(
        err.1.contains("not-deployed"),
        "the error names the missing process: {}",
        err.1
    );
}

/// #1582: a create whose write never becomes durable (the writer went away
/// without acking) must NOT be acknowledged — the instance would disappear
/// on restart. The detached owner answers a retryable 500 and routes
/// nothing. Model the dead writer by forcing the create's commit to
/// [`Commit::failed`].
#[tokio::test]
async fn detached_create_reports_durable_failure() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let accounting = CreateAccounting::enter(&server, 0);
    let rx = server.submit_create_detached(
        accounting,
        move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some("await-payment".into()), None, None)?;
            let mut created = apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    std::collections::BTreeMap::new(),
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))?;
            // Simulate the writer dying before it could persist the create.
            created.commit = Commit::failed();
            Ok::<_, (u16, String)>(created)
        },
        None,
    );
    let err = match ServerImpl::observe_create(rx).await {
        Ok(_) => panic!("a create that never persisted must not be acknowledged"),
        Err(err) => err,
    };
    assert_eq!(err.0, 500, "a non-durable create is a retryable 500");
    assert!(
        err.1.contains("not persisted durably"),
        "the error says the write was not durable: {}",
        err.1
    );
}

/// #1582: the admission accounting (processing slot + payload bytes) is
/// TRANSFERRED into the detached create owner and released only when the
/// actor finishes — a caller that is cancelled (drops its observation)
/// while the create is still queued must NOT release the charge early, or
/// repeated cancelled requests would undercount the watermarks.
///
/// Deterministic: a FIFO barrier job at the same (Low/create) priority is
/// queued ahead of the create and parked on a oneshot, so the create is
/// guaranteed to still be QUEUED on the engine actor when the caller is
/// cancelled. The charge must stay entered across the cancellation and only
/// drain once the barrier is released and the actor finishes the create —
/// an implementation that released accounting on cancellation would fail
/// the "still charged while queued" assertion.
#[tokio::test]
async fn cancelled_create_holds_admission_charge_until_actor_finishes() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let payload_bytes = 128u64;
    let processing_before = server.processing.load(Ordering::Relaxed);
    let bytes_before = server.pipeline_bytes.load(Ordering::Relaxed);

    // Park the create-priority queue on ONE chosen partition: a barrier job
    // at Low priority runs FIRST (FIFO within a priority) and blocks until
    // released, so the create queued behind it stays pending on the actor.
    // `for_create()` round-robins across partitions, so the create is
    // submitted through the partition-pinned `submit_create_detached_on`
    // onto the SAME actor the barrier parks — otherwise the two could land
    // on different partitions and the barrier would not order the create.
    let create_partition = server.engine.for_create().stats().partition;
    let create_engine = server
        .engine_handle_for(create_partition)
        .expect("the create partition is local");
    let barrier_engine = create_engine.clone();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
    let barrier = tokio::spawn(async move {
        barrier_engine
            .with_low(move |_journal| {
                // Signal the barrier holds the actor, then park until released.
                let _ = parked_tx.send(());
                release_rx.blocking_recv().ok();
            })
            .await;
    });
    parked_rx
        .await
        .expect("the barrier job is running on the actor");

    let accounting = CreateAccounting::enter(&server, payload_bytes);
    // The charge is visible from the moment the request arrives.
    assert_eq!(
        server.processing.load(Ordering::Relaxed),
        processing_before + 1
    );
    assert_eq!(
        server.pipeline_bytes.load(Ordering::Relaxed),
        bytes_before + payload_bytes
    );
    let rx = server.submit_create_detached_on(
        accounting,
        create_engine,
        move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some("await-payment".into()), None, None)?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    std::collections::BTreeMap::new(),
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        },
        None,
    );
    // Cancel the caller while its create is still QUEUED behind the barrier.
    drop(rx);

    // Give the detached owner every chance to (wrongly) release the charge
    // on cancellation: while the barrier holds the actor the create cannot
    // finish, so the charge MUST remain entered.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(
        server.processing.load(Ordering::Relaxed),
        processing_before + 1,
        "the processing slot stays charged while the cancelled create is still queued"
    );
    assert_eq!(
        server.pipeline_bytes.load(Ordering::Relaxed),
        bytes_before + payload_bytes,
        "the payload bytes stay charged while the cancelled create is still queued"
    );

    // Release the barrier: the create now runs to completion and the
    // detached owner releases the charge once the actor finishes.
    release_tx.send(()).expect("the barrier is parked");
    barrier.await.expect("the barrier job completes");
    let mut released = false;
    for _ in 0..100 {
        if server.processing.load(Ordering::Relaxed) == processing_before
            && server.pipeline_bytes.load(Ordering::Relaxed) == bytes_before
        {
            released = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        released,
        "the detached owner released the admission charge after the actor finished"
    );
}

/// #1582 / #1604: a client that publishes a message the moment the
/// non-Raft detached create returns must correlate — the create-then-publish
/// ordering `main` has always given. The create answers at commit and the
/// publication gate holds the immediate publish until the routed
/// subscription open has landed; without it the unmatched message would be
/// discarded and the instance would stay parked.
///
/// Deterministic: the create's `Commit` is replaced by a
/// [`Commit::from_ack`] the test holds open, so the owner provably parks in
/// `wait_durable()` (with routing not yet started) until the gate opens.
/// After the gate opens the observer must resolve only because routing
/// already ran: the publish right after the answer MUST correlate, with no
/// wait for the subscription to arm.
#[tokio::test]
async fn detached_create_publish_right_after_answer_correlates() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");

    // A correlation key whose canonical subscription partition differs from
    // the create's partition, so the opening follow-up is genuinely routed.
    let create_partition = server.engine.for_create().stats().partition;
    let mut chosen: Option<String> = None;
    for i in 0..256u32 {
        let order = format!("stall-{i}");
        if nanobpmn_engine_core::subscription_partition(&order, 4) != create_partition {
            chosen = Some(order);
            break;
        }
    }
    let order = chosen.expect("a cross-partition correlation key exists");
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.clone()));

    // The durability gate the test holds open: the create's commit is
    // replaced by this ack, so the owner blocks in `wait_durable()` until
    // the test releases it — the stand-in for a slow routing target.
    let (ack_tx, ack_rx) = tokio::sync::oneshot::channel::<()>();
    let accounting = CreateAccounting::enter(&server, 0);
    let rx = server.submit_create_detached(
        accounting,
        move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some("await-payment".into()), None, None)?;
            let mut created = apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    variables,
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))?;
            created.commit = Commit::from_ack(ack_rx);
            Ok::<_, (u16, String)>(created)
        },
        None,
    );

    // While the durability gate is shut the observer must be UNANSWERED —
    // the reply is gated on durability, and routing has not even started.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut rx = rx;
    assert!(
        rx.try_recv().is_err(),
        "no answer before the create is durable"
    );

    // Open the gate: the write is now durable. The owner answers at commit
    // and routes afterwards, with the open registered on the publication
    // gate first.
    ack_tx.send(()).expect("the durability gate is held");
    let created = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
        .await
        .expect("the create is answered once durable")
        .expect("the detached owner is alive")
        .expect("the create applied");
    assert!(created.instance_key > 0, "a real instance key");

    // The guarantee the publication gate buys: a publish issued the MOMENT
    // the create returns correlates — it waits for the subscription open on
    // its canonical partition, so the message is not discarded as unmatched.
    let (_message_key, correlated) = server
        .correlate_message_cluster(
            "payment-received".to_string(),
            order.clone(),
            None,
            None,
            None,
        )
        .await
        .expect("the publish applies");
    assert_eq!(
        correlated,
        Some(created.instance_key),
        "a publish right after the create answer correlates to the new instance"
    );
}

/// A correlation key whose canonical subscription partition differs from
/// `partition`, so its opening follow-up is genuinely routed.
fn cross_partition_order(partition: u64) -> String {
    (0..256u32)
        .map(|i| format!("gate-{i}"))
        .find(|order| nanobpmn_engine_core::subscription_partition(order, 4) != partition)
        .expect("a cross-partition correlation key exists")
}

/// #1604: the detached create owner answers at COMMIT, not after routing —
/// a stalled subscription target must not withhold the create response.
/// The subscription partition's actor is parked by a barrier, so the
/// routed open cannot be delivered; the create must still be answered,
/// with its open registered as pending on the publication gate. A publish
/// issued right after then waits and correlates once the target recovers.
#[tokio::test]
async fn detached_create_answers_at_commit_while_subscription_target_stalls() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let create_partition = server.engine.for_create().stats().partition;
    let create_engine = server
        .engine_handle_for(create_partition)
        .expect("the create partition is local");
    let order = cross_partition_order(create_partition);
    let target = nanobpmn_engine_core::subscription_partition(&order, 4);
    let target_engine = server
        .engine_handle_for(target)
        .expect("the subscription partition is local");

    // Stall the subscription target: a barrier holds its actor.
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
    let barrier = tokio::spawn(async move {
        target_engine
            .with_low(move |_journal| {
                let _ = parked_tx.send(());
                release_rx.blocking_recv().ok();
            })
            .await;
    });
    parked_rx.await.expect("the barrier holds the target actor");

    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.clone()));
    let accounting = CreateAccounting::enter(&server, 0);
    let rx = server.submit_create_detached_on(
        accounting,
        create_engine,
        move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some("await-payment".into()), None, None)?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    variables,
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        },
        None,
    );
    let created = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
        .await
        .expect("the create is answered at commit despite the stalled target")
        .expect("the detached owner is alive")
        .expect("the create applied");
    assert!(
        server
            .publication_gate
            .is_pending("payment-received", &order),
        "the in-flight open is registered on the publication gate"
    );

    let publisher = {
        let server = server.clone();
        let order = order.clone();
        tokio::spawn(async move {
            server
                .correlate_message_cluster("payment-received".to_string(), order, None, None, None)
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!publisher.is_finished(), "the publish waits for the open");

    release_tx.send(()).expect("the barrier is parked");
    barrier.await.expect("the barrier completes");
    let (_key, correlated) = tokio::time::timeout(std::time::Duration::from_secs(5), publisher)
        .await
        .expect("the publish proceeds once the open is routed")
        .expect("the publisher task")
        .expect("the publish applies");
    assert_eq!(correlated, Some(created.instance_key));
    assert!(
        !server
            .publication_gate
            .is_pending("payment-received", &order)
    );
}

/// #1604 (cluster): the publication gate is node-local, so it cannot order
/// a publish that enters, or fans out to, another node. With peers the
/// create must therefore keep route-before-answer: while the subscription
/// target is stalled the create is NOT answered and nothing is parked on
/// the gate; once the target recovers the create answers with its open
/// already routed, so an immediate publish on any node correlates.
#[tokio::test]
async fn multi_node_create_routes_before_answering() {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into(), "http://n1".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let local = topology.local_partitions();
    assert!(
        local.len() >= 2,
        "node 0 owns several partitions: {local:?}"
    );
    let journals: Vec<Journal> = local
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let server = build_server_in_memory(journals, topology);
    assert!(!server.create_answers_before_routing().await);
    let create_partition = local[0];
    let create_engine = server
        .engine_handle_for(create_partition)
        .expect("the create partition is local");
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let order = (0..256u32)
        .map(|i| format!("gate-{i}"))
        .find(|o| {
            let t = nanobpmn_engine_core::subscription_partition(o, 4);
            t != create_partition && local.contains(&t)
        })
        .expect("a key routed to another local partition");
    let target = nanobpmn_engine_core::subscription_partition(&order, 4);
    let target_engine = server
        .engine_handle_for(target)
        .expect("the subscription partition is local");

    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
    let barrier = tokio::spawn(async move {
        target_engine
            .with_low(move |_journal| {
                let _ = parked_tx.send(());
                release_rx.blocking_recv().ok();
            })
            .await;
    });
    parked_rx.await.expect("the barrier holds the target actor");

    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.clone()));
    let accounting = CreateAccounting::enter(&server, 0);
    let mut rx = server.submit_create_detached_on(
        accounting,
        create_engine,
        move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some("await-payment".into()), None, None)?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    variables,
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        },
        None,
    );
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        rx.try_recv().is_err(),
        "with peers the create is not answered before its open is routed"
    );
    assert!(
        !server
            .publication_gate
            .is_pending("payment-received", &order),
        "with peers nothing relies on the node-local gate"
    );

    release_tx.send(()).expect("the barrier is parked");
    barrier.await.expect("the barrier completes");
    let created = tokio::time::timeout(std::time::Duration::from_secs(10), rx)
        .await
        .expect("the create is answered once routed")
        .expect("the detached owner is alive")
        .expect("the create applied");
    // Publish on the subscription partition only (the node-local apply):
    // no gate is involved, so the open must already be there.
    let (_key, correlated) = server
        .correlate_message_local(
            "payment-received".to_string(),
            order.clone(),
            std::collections::BTreeMap::new(),
            None,
            Some(vec![target]),
            None,
            None,
        )
        .await
        .expect("the publish applies");
    assert_eq!(correlated, Some(created.instance_key));
}

/// #1604: a publish for a `(name, correlation key)` with a pending
/// subscription open must WAIT for the open instead of correlating against
/// nothing (and being discarded as unmatched). The create is applied
/// directly on its actor so its opening follow-up is held un-routed while
/// registered on the gate — exactly the window between a create's
/// commit-time answer and its routing owner delivering the open.
#[tokio::test]
async fn publish_waits_on_a_pending_subscription_open() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let create_partition = server.engine.for_create().stats().partition;
    let create_engine = server
        .engine_handle_for(create_partition)
        .expect("the create partition is local");
    let order = cross_partition_order(create_partition);
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.clone()));
    let created = create_engine
        .with_low(move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some("await-payment".into()), None, None)?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    variables,
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        })
        .await
        .expect("the create applied");
    let routable = created.routable.clone();
    let pending = server
        .publication_gate
        .register(&routable)
        .expect("the create carries a cross-partition opening");

    let publisher = {
        let server = server.clone();
        let order = order.clone();
        tokio::spawn(async move {
            server
                .correlate_message_cluster("payment-received".to_string(), order, None, None, None)
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        !publisher.is_finished(),
        "a publish must not overtake a pending subscription open"
    );

    // The routing owner delivers the open, then releases the gate.
    let routed = server.drive_subscription_routing(routable, None).await;
    assert!(routed, "the open is delivered");
    pending.complete();
    let (_key, correlated) = tokio::time::timeout(std::time::Duration::from_secs(5), publisher)
        .await
        .expect("the publish proceeds once the open is routed")
        .expect("the publisher task")
        .expect("the publish applies");
    assert_eq!(correlated, Some(created.instance_key));
}

/// Creates an `await-payment` instance through the detached create owner
/// (`answer_and_route_create`), whose opening routes cross-partition.
async fn create_await_payment_detached(server: &ServerImpl, order: &str) -> u64 {
    let create_partition = server.engine.for_create().stats().partition;
    let create_engine = server
        .engine_handle_for(create_partition)
        .expect("the create partition is local");
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.to_string()));
    let accounting = CreateAccounting::enter(server, 0);
    let rx = server.submit_create_detached_on(
        accounting,
        create_engine,
        move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some("await-payment".into()), None, None)?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    variables,
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        },
        None,
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), rx)
        .await
        .expect("the create is answered")
        .expect("the detached owner is alive")
        .expect("the create applied")
        .instance_key
}

/// #1866: when the create's routing pump task FAILS (here: an injected
/// panic), the gate still releases (it never wedges) and the gated publish
/// proceeds as today — published unmatched (200), not refused — while the
/// undelivered open is queued for the background re-drive.
#[tokio::test]
async fn failed_routing_pump_releases_the_gated_publish_and_queues_the_open() {
    let server = single_node_multi_partition();
    assert!(server.create_answers_before_routing().await);
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let create_partition = server.engine.for_create().stats().partition;
    let order = cross_partition_order(create_partition);

    // Hold the key pending so the publish is parked on the gate BEFORE
    // the failing pump releases it.
    let probe = server
        .publication_gate
        .register(&[Event::MessageSubscriptionOpening {
            start_message_key: None,
            subscription_key: 1,
            instance_key: 2,
            element_instance_key: 3,
            element_id: "probe".into(),
            message_name: "payment-received".into(),
            correlation_key: order.clone(),
            kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
            delivery_key: 4,
            process_id: None,
        }])
        .expect("probe registered");
    server
        .fail_routing_pump_for_test
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let publisher = {
        let server = server.clone();
        let order = order.clone();
        tokio::spawn(async move {
            server
                .publish_message_impl(&models::MessagePublicationRequest {
                    name: "payment-received".to_string(),
                    correlation_key: Some(order),
                    time_to_live: None,
                    message_id: None,
                    variables: None,
                    tenant_id: None,
                    business_id: None,
                })
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!publisher.is_finished(), "the publish waits on the gate");
    let _instance = create_await_payment_detached(&server, &order).await;
    probe.complete();
    let resp = tokio::time::timeout(std::time::Duration::from_secs(5), publisher)
        .await
        .expect("the failed pump releases the gate (it never wedges)")
        .expect("the publisher task")
        .expect("handler returns response");
    assert!(
        matches!(
            resp,
            apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_)
        ),
        "a publish gated on a failed open proceeds as today, got: {resp:?}"
    );
    assert_eq!(
        server.failed_opens.len(),
        1,
        "the undelivered open is queued for the background re-drive"
    );
}

/// #1866 (fake time): after a failed pump a correlate returns not-found;
/// the background re-drive leaves a too-young open alone, then — once it
/// has been pending past the minimum age — applies it, after which a
/// publish correlates to the waiting instance.
#[tokio::test]
async fn failed_open_is_redriven_in_the_background_then_correlates() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let create_partition = server.engine.for_create().stats().partition;
    let order = cross_partition_order(create_partition);
    server
        .fail_routing_pump_for_test
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let instance = create_await_payment_detached(&server, &order).await;
    // Wait for the detached owner's failed pump to queue the open.
    for _ in 0..100 {
        if server.failed_opens.len() == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(server.failed_opens.len(), 1, "the failed open is queued");
    // Fake time from here on: the re-drive's age / interval are driven by
    // `tokio::time::advance`, never by the wall clock.
    tokio::time::pause();
    server
        .fail_routing_pump_for_test
        .store(false, std::sync::atomic::Ordering::SeqCst);

    let resp = server
        .correlate_message_impl(&models::MessageCorrelationRequest {
            name: "payment-received".to_string(),
            correlation_key: Some(order.clone()),
            variables: None,
            tenant_id: None,
            business_id: None,
        })
        .await
        .expect("handler returns response");
    assert!(
        matches!(
            resp,
            apis::message::CorrelateMessageResponse::Status404_NotFound(_)
        ),
        "with the open undelivered a correlate is not-found, got: {resp:?}"
    );

    // A pass before the minimum age re-drives nothing.
    server.redrive_failed_opens().await;
    assert_eq!(server.failed_opens.len(), 1, "too young to re-drive");

    // The ticker's first pass (one interval in) re-drives the aged open.
    let ticker = server.spawn_failed_open_redrive();
    tokio::time::advance(
        crate::publication_gate::FAILED_OPEN_REDRIVE_INTERVAL + std::time::Duration::from_millis(1),
    )
    .await;
    let mut correlated = None;
    for _ in 0..100 {
        if server.failed_opens.is_empty() {
            let (_key, c) = server
                .correlate_message_cluster(
                    "payment-received".to_string(),
                    order.clone(),
                    None,
                    None,
                    None,
                )
                .await
                .expect("publish");
            if c.is_some() {
                correlated = c;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    ticker.abort();
    assert!(server.failed_opens.is_empty(), "the re-drive took the open");
    assert_eq!(
        correlated,
        Some(instance),
        "after the re-drive a publish correlates"
    );
}

/// Stages one ack-paced buffered delivery left in flight on the message
/// partition (its send lost), returning `(instance, message_partition)`.
async fn stage_lost_buffered_delivery(server: &ServerImpl) -> (u64, u64) {
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let create_partition = server.engine.for_create().stats().partition;
    let order = cross_partition_order(create_partition);
    let num_partitions = server.engine.topology().num_partitions;
    let message_partition = nanobpmn_engine_core::subscription_partition(&order, num_partitions);
    // A buffered message waits on the message partition (applied there
    // directly: the REST publish does not carry a TTL yet).
    let RoutedApply::Applied(buffered) = server
        .apply_routed_command(
            message_partition,
            Command::CorrelateMessage {
                synchronous_correlation: false,
                message_name: "payment-received".into(),
                correlation_key: order.clone(),
                variables: Default::default(),
                business_id: None,
                message_key: None,
                time_to_live: Some(3_600_000),
                message_id: None,
                deadline: None,
            },
            None,
        )
        .await
    else {
        panic!("the publish applies on the message partition");
    };
    assert!(
        buffered
            .iter()
            .any(|e| matches!(e, Event::MessageBuffered { .. })),
        "{buffered:?}"
    );
    // The open fails to route; deliver it by hand and DROP the buffered
    // delivery it produces — a send lost to exhausted retries.
    server
        .fail_routing_pump_for_test
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let instance = create_await_payment_detached(server, &order).await;
    for _ in 0..100 {
        if server.failed_opens.len() == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let open = server.failed_opens.queued().pop().expect("the failed open");
    server
        .fail_routing_pump_for_test
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let (target, command) = ServerImpl::route_event(&open, num_partitions).expect("a routed open");
    assert_eq!(target, message_partition);
    let RoutedApply::Applied(produced) = server.apply_routed_command(target, command, None).await
    else {
        panic!("the open applies on the message partition");
    };
    assert!(
        produced.iter().any(|e| matches!(
            e,
            Event::RemoteMessageCorrelation {
                ack_partition: Some(_),
                ..
            }
        )),
        "the open sends the buffered message: {produced:?}"
    );
    assert_eq!(server.in_flight_buffered_deliveries().await.len(), 1);
    (instance, message_partition)
}

/// A barrier that never resolves (a writer stalled in fsync) is bounded
/// and fails closed, while a durable or failed one passes through (#2404,
/// Copilot r4790466091).
#[tokio::test(start_paused = true)]
async fn durable_within_bounds_a_pending_barrier_and_fails_closed() {
    let bound = Duration::from_secs(5);
    assert!(!durable_within(std::future::pending::<bool>(), bound).await);
    assert!(durable_within(async { true }, bound).await);
    assert!(!durable_within(async { false }, bound).await);
}

/// A partition whose barrier stalls must not hold back the others: they
/// resolve concurrently, so the stalled one costs one bound, not a hang.
#[tokio::test(start_paused = true)]
async fn stalled_barrier_does_not_block_other_partitions() {
    let bound = Duration::from_secs(5);
    let start = tokio::time::Instant::now();
    let stalled: std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>> =
        Box::pin(std::future::pending::<bool>());
    let healthy: std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>> =
        Box::pin(async { true });
    let events = gate_on_durability(
        vec![(0u32, vec!["a"], stalled), (1, vec!["b"], healthy)],
        bound,
    )
    .await;
    assert_eq!(events, vec!["b"]);
    assert!(start.elapsed() <= bound + Duration::from_millis(1));
}

/// #2404 (Copilot r4789934964): the re-drive scan reads live engine
/// state, which may run ahead of its journal write. Nothing it yields may
/// be exposed before that write is durable: with the partition's writer
/// gone (the write can never persist) the scan exposes nothing.
#[tokio::test]
async fn in_flight_scan_exposes_nothing_before_its_journal_write_is_durable() {
    let dir = std::env::temp_dir().join(format!(
        "nano-2404-durable-scan-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| {
            Journal::open_partition(dir.join(format!("p{p}.log")), *p).expect("durable journal")
        })
        .collect();
    let server = build_server_in_memory(journals, topology);
    let (_instance, message_partition) = stage_lost_buffered_delivery(&server).await;
    server
        .engine_handle_for(message_partition)
        .expect("message partition")
        .with(|journal| journal.kill_writer())
        .await;
    assert!(
        server.in_flight_buffered_deliveries().await.is_empty(),
        "a scan whose journal write cannot become durable must expose nothing"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1949 (Copilot r4693719423): an ack-paced buffered delivery lost to
/// exhausted routing retries must not leave the subscription awaiting an
/// ack forever. The in-flight delivery is durable message-partition state;
/// the background re-drive re-sends it (same delivery key) once it has
/// been in flight for a full pass, and the instance completes.
#[tokio::test]
async fn lost_buffered_delivery_is_redriven_in_the_background() {
    let server = single_node_multi_partition();
    let (instance, message_partition) = stage_lost_buffered_delivery(&server).await;

    // A fresh in-flight delivery is not re-sent on the first pass…
    server.redrive_stalled_buffered_deliveries().await;
    let message_engine = server.engine_handle_for(message_partition).unwrap();
    let instance_engine = server
        .engine_handle_for(nanobpmn_engine_core::partition_of(instance))
        .unwrap();
    assert!(
        instance_engine
            .with(move |journal| journal
                .engine()
                .instance(instance)
                .is_some_and(|i| i.state == ProcessInstanceState::Active))
            .await,
        "the instance still waits after the first pass"
    );
    // …but one still unacknowledged on the next pass is, and settles.
    server.redrive_stalled_buffered_deliveries().await;
    // Observe completion through the read model, not hot engine state: once
    // the instance completes and its receipt settles, the owner evicts the
    // terminal instance from the engine, where `is_completed` then reads
    // `false` for an instance that DID complete.
    let mut completed = false;
    for _ in 0..500 {
        completed = server
            .store
            .process_instance(instance)
            .is_some_and(|r| r.state == ProcessInstanceState::Completed);
        if completed {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(completed, "the re-driven delivery completed the instance");
    assert!(server.in_flight_buffered_deliveries().await.is_empty());
    assert!(
        message_engine
            .with(|journal| journal
                .engine()
                .state()
                .message_subscriptions
                .values()
                .all(|s| s.awaiting_ack.is_none()))
            .await
    );
}

/// Two sequential message catches on the same correlation key, under the
/// `await-payment` process id so [`create_await_payment_detached`] drives it:
/// correlating the first produces the second catch's open mid-cascade.
const TWO_SEQUENTIAL_CATCH_BPMN: &str = r#"
      <bpmn:definitions
          xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
          xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="await-payment">
          <bpmn:startEvent id="s" />
          <bpmn:intermediateCatchEvent id="first">
            <bpmn:messageEventDefinition messageRef="Message_1" />
          </bpmn:intermediateCatchEvent>
          <bpmn:intermediateCatchEvent id="second">
            <bpmn:messageEventDefinition messageRef="Message_2" />
          </bpmn:intermediateCatchEvent>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="first" />
          <bpmn:sequenceFlow id="f1" sourceRef="first" targetRef="second" />
          <bpmn:sequenceFlow id="f2" sourceRef="second" targetRef="e" />
        </bpmn:process>
        <bpmn:message id="Message_1" name="payment-received">
          <bpmn:extensionElements>
            <zeebe:subscription correlationKey="=orderId" />
          </bpmn:extensionElements>
        </bpmn:message>
        <bpmn:message id="Message_2" name="goods-shipped">
          <bpmn:extensionElements>
            <zeebe:subscription correlationKey="=orderId" />
          </bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;

/// #1866: a pump panic AFTER an apply produced a new open (mid-cascade)
/// must not lose that open — the pump owns every open as it enters the
/// work list, so the supervisor queues it for the background re-drive.
#[tokio::test]
async fn mid_cascade_pump_panic_keeps_the_produced_open_for_redrive() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![(
                "await-payment.bpmn".into(),
                TWO_SEQUENTIAL_CATCH_BPMN.into(),
            )],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let create_partition = server.engine.for_create().stats().partition;
    let order = cross_partition_order(create_partition);
    let instance = create_await_payment_detached(&server, &order).await;
    // Wait until the first catch's open is routed and correlatable.
    let mut correlated = None;
    for _ in 0..100 {
        server
            .fail_routing_cascade_for_test
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let (_key, c) = server
            .correlate_message_cluster(
                "payment-received".to_string(),
                order.clone(),
                None,
                None,
                None,
            )
            .await
            .expect("publish");
        if c.is_some() {
            correlated = c;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(correlated, Some(instance), "the first catch correlates");
    let mut queued = Vec::new();
    for _ in 0..100 {
        queued = server.failed_opens.queued();
        if !queued.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        queued.iter().any(|e| matches!(
            e,
            Event::MessageSubscriptionOpening { element_id, .. } if element_id.as_str() == "second"
        )),
        "the open produced mid-cascade is queued for re-drive, got: {queued:?}"
    );
}

/// #1866: a caller that stops awaiting the routing (a dropped request
/// future) must not stop the failure from being recorded — supervision
/// runs detached, the caller only observes.
#[tokio::test]
async fn cancelled_routing_caller_still_queues_the_failed_open() {
    let server = single_node_multi_partition();
    let order = cross_partition_order(server.engine.for_create().stats().partition);
    server
        .fail_routing_pump_for_test
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let open = Event::MessageSubscriptionOpening {
        start_message_key: None,
        subscription_key: 11,
        instance_key: 12,
        element_instance_key: 13,
        element_id: "catch".into(),
        message_name: "m".into(),
        correlation_key: order,
        kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
        delivery_key: 14,
        process_id: None,
    };
    // Poll the routing exactly once (spawning its detached work), then
    // drop the caller's future before that work has run.
    use std::future::Future;
    let mut caller = Box::pin(server.drive_subscription_routing(vec![open], None));
    let first = std::future::poll_fn(|cx| std::task::Poll::Ready(caller.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "the caller has not observed completion");
    drop(caller);
    for _ in 0..100 {
        if server.failed_opens.len() == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        server.failed_opens.len(),
        1,
        "the failed open is queued despite the cancelled caller"
    );
}

/// #1866: a re-drive pass must not let a stalled partition's backlog
/// starve a healthy one — the open for the healthy target is applied
/// while the stalled target is still parked.
#[tokio::test]
async fn redrive_of_a_stalled_partition_does_not_starve_a_healthy_one() {
    let server = single_node_multi_partition();
    let keys: Vec<String> = (0..256u32).map(|i| format!("fair-{i}")).collect();
    let stalled_key = keys[0].clone();
    let stalled = nanobpmn_engine_core::subscription_partition(&stalled_key, 4);
    let healthy_key = keys
        .iter()
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 4) != stalled)
        .expect("a second partition")
        .clone();
    let healthy = nanobpmn_engine_core::subscription_partition(&healthy_key, 4);
    let open = |sk: u64, key: &str| Event::MessageSubscriptionOpening {
        start_message_key: None,
        subscription_key: sk,
        instance_key: sk + 1,
        element_instance_key: sk + 2,
        element_id: "catch".into(),
        message_name: "m".into(),
        correlation_key: key.into(),
        kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
        delivery_key: sk + 3,
        process_id: None,
    };
    // The stalled target's open is queued first, so a serial pass would
    // block on it before reaching the healthy one.
    tokio::time::pause();
    server
        .failed_opens
        .record(&[open(100, &stalled_key), open(200, &healthy_key)], None);
    tokio::time::advance(
        crate::publication_gate::FAILED_OPEN_REDRIVE_AGE + std::time::Duration::from_millis(1),
    )
    .await;
    tokio::time::resume();

    let target_engine = server.engine_handle_for(stalled).expect("local");
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
    let barrier = tokio::spawn(async move {
        target_engine
            .with_low(move |_journal| {
                let _ = parked_tx.send(());
                release_rx.blocking_recv().ok();
            })
            .await;
    });
    parked_rx
        .await
        .expect("the barrier holds the stalled actor");

    let pass = {
        let server = server.clone();
        tokio::spawn(async move { server.redrive_failed_opens().await })
    };
    let healthy_engine = server.engine_handle_for(healthy).expect("local");
    let mut applied = false;
    for _ in 0..200 {
        applied = healthy_engine
            .with_low(|journal| {
                journal
                    .engine()
                    .state()
                    .message_subscriptions
                    .contains_key(&200)
            })
            .await;
        if applied {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        applied,
        "the healthy partition's open is re-driven while the other stalls"
    );
    assert!(!pass.is_finished(), "the stalled partition is still parked");
    let _ = release_tx.send(());
    barrier.await.expect("barrier");
    tokio::time::timeout(std::time::Duration::from_secs(10), pass)
        .await
        .expect("the pass finishes once the stall clears")
        .expect("pass task");
}

/// Two parallel message catches whose correlation keys route to two
/// distinct partitions (`=keyA` and `=keyB`), used to verify that a stall
/// on the first routed target cannot cause a publish to the healthy second
/// target to overtake its still-pending subscription open and lose the
/// message (#1604).
const PARALLEL_TWO_CATCH_BPMN: &str = r#"
      <bpmn:definitions
          xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
          xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="await-two-messages">
          <bpmn:startEvent id="s" />
          <bpmn:parallelGateway id="fork" />
          <bpmn:intermediateCatchEvent id="catch_a">
            <bpmn:messageEventDefinition messageRef="Msg_A" />
          </bpmn:intermediateCatchEvent>
          <bpmn:intermediateCatchEvent id="catch_b">
            <bpmn:messageEventDefinition messageRef="Msg_B" />
          </bpmn:intermediateCatchEvent>
          <bpmn:parallelGateway id="join" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="fork" />
          <bpmn:sequenceFlow id="f1" sourceRef="fork" targetRef="catch_a" />
          <bpmn:sequenceFlow id="f2" sourceRef="fork" targetRef="catch_b" />
          <bpmn:sequenceFlow id="f3" sourceRef="catch_a" targetRef="join" />
          <bpmn:sequenceFlow id="f4" sourceRef="catch_b" targetRef="join" />
          <bpmn:sequenceFlow id="f5" sourceRef="join" targetRef="e" />
        </bpmn:process>
        <bpmn:message id="Msg_A" name="msg-a">
          <bpmn:extensionElements>
            <zeebe:subscription correlationKey="=keyA" />
          </bpmn:extensionElements>
        </bpmn:message>
        <bpmn:message id="Msg_B" name="msg-b">
          <bpmn:extensionElements>
            <zeebe:subscription correlationKey="=keyB" />
          </bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;

/// #1604: when a create opens subscriptions on two different partitions, a
/// stall on the FIRST routed target holds the serial routing pump past the
/// gate deadline, leaving the SECOND subscription unsubmitted. Publishing
/// or correlating to the healthy second target must fail retryably (503)
/// rather than proceeding unmatched and silently losing the message; once
/// the stall clears and the open lands, a retried publish/correlate
/// succeeds and correlates.
#[tokio::test]
async fn two_target_stall_past_gate_deadline_fails_retryably_instead_of_losing_message() {
    let server = single_node_multi_partition();
    *server
        .publication_gate_deadline_override
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(std::time::Duration::from_millis(80));
    server
        .deploy_centralized(
            vec![("await-two.bpmn".into(), PARALLEL_TWO_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");

    let create_partition = server.engine.for_create().stats().partition;
    let create_engine = server
        .engine_handle_for(create_partition)
        .expect("the create partition is local");

    // Pick two correlation keys that map to two DISTINCT partitions, both
    // distinct from `create_partition`. Note: `drive_subscription_routing_now`
    // routes `work` in emission order (FIFO, #1874), so `catch_a` is routed
    // first and `catch_b` second — stall whichever target is routed first.
    let key_a = cross_partition_order(create_partition);
    let target_a = nanobpmn_engine_core::subscription_partition(&key_a, 4);
    let key_b = (0..256u32)
        .map(|i| format!("gate-b-{i}"))
        .find(|k| {
            let t = nanobpmn_engine_core::subscription_partition(k, 4);
            t != create_partition && t != target_a
        })
        .expect("a second distinct cross-partition correlation key exists");
    let target_b = nanobpmn_engine_core::subscription_partition(&key_b, 4);
    assert_ne!(target_a, target_b);

    // Stall `target_a` (the first target routed), leaving `target_b`
    // completely healthy.
    let stalled_engine = server
        .engine_handle_for(target_a)
        .expect("the stalled target partition is local");
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
    let barrier = tokio::spawn(async move {
        stalled_engine
            .with_low(move |_journal| {
                let _ = parked_tx.send(());
                release_rx.blocking_recv().ok();
            })
            .await;
    });
    parked_rx.await.expect("the barrier holds target_a's actor");

    let mut variables = std::collections::BTreeMap::new();
    variables.insert("keyA".to_string(), Value::Str(key_a.clone()));
    variables.insert("keyB".to_string(), Value::Str(key_b.clone()));
    let accounting = CreateAccounting::enter(&server, 0);
    let rx = server.submit_create_detached_on(
        accounting,
        create_engine,
        move |engine| {
            let (process_id, sel_key, sel_ver) = resolve_create_selector(
                engine.state(),
                Some("await-two-messages".into()),
                None,
                None,
            )?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    variables,
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        },
        None,
    );
    let created = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
        .await
        .expect("the create answers at commit despite stalled target_a")
        .expect("the detached owner is alive")
        .expect("the create applied");
    assert!(
        server.publication_gate.is_pending("msg-b", &key_b),
        "msg-b's open is pending while target_a stalls the serial pump"
    );

    // Publish to the HEALTHY second target (`msg-b` / `key_b`) while
    // `target_a` stays stalled past the 80ms gate deadline. Must return a
    // retryable 503 — NOT 200 (unmatched, silently losing the message).
    let publish_req = models::MessagePublicationRequest {
        name: "msg-b".to_string(),
        correlation_key: Some(key_b.clone()),
        time_to_live: None,
        message_id: None,
        variables: None,
        tenant_id: None,
        business_id: None,
    };
    let pub_resp = server
        .publish_message_impl(&publish_req)
        .await
        .expect("handler returns response");
    assert!(
        matches!(
            pub_resp,
            apis::message::PublishMessageResponse::Status503_TheServiceIsCurrentlyUnavailable(_)
        ),
        "publish to healthy target_b while open is still pending must fail retryably with 503, got: {pub_resp:?}"
    );

    // Same for `correlate_message_impl`: must return retryable 503, NOT
    // 404 (which would falsely claim no subscription matched).
    let corr_req = models::MessageCorrelationRequest {
        name: "msg-b".to_string(),
        correlation_key: Some(key_b.clone()),
        variables: None,
        tenant_id: None,
        business_id: None,
    };
    let corr_resp = server
        .correlate_message_impl(&corr_req)
        .await
        .expect("handler returns response");
    assert!(
        matches!(
            corr_resp,
            apis::message::CorrelateMessageResponse::Status503_TheServiceIsCurrentlyUnavailable(_)
        ),
        "correlate to healthy target_b while open is still pending must fail retryably with 503, got: {corr_resp:?}"
    );

    // Release target_a's stall; the routing pump now delivers both opens
    // and releases the gate. Retrying correlation for msg-b must succeed
    // and correlate to the instance.
    release_tx.send(()).expect("the barrier is parked");
    barrier.await.expect("the barrier completes");
    let retry_resp = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        server.correlate_message_impl(&corr_req),
    )
    .await
    .expect("retry completes once stall clears")
    .expect("handler returns response");
    match retry_resp {
            apis::message::CorrelateMessageResponse::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(res) => {
                assert_eq!(res.process_instance_key.0, created.instance_key.to_string());
            }
            other => panic!("retried correlate after stall cleared must correlate, got: {other:?}"),
        }
}

/// A main flow parked on a service task (`work`) plus a message event
/// sub-process keyed on `orderId` whose handler parks on a `handle` job,
/// so every delivery leaves a job (keyed in arrival order on the instance
/// partition) carrying that message's variables.
fn buffered_esp_process(process_id: &str, interrupting: bool) -> ProcessDefinition {
    use nanobpmn_engine_core::EventSubProcessTrigger as Trig;
    ProcessBuilder::new(process_id)
        .start_event("s")
        .service_task("work", "work")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "e")
        .event_sub_process(
            "esp",
            "esp_start",
            Trig::Message {
                message_name: "drain".into(),
                correlation_key: "orderId".into(),
            },
            interrupting,
        )
        .start_event("esp_start")
        .service_task("handle", "handle")
        .end_event("esp_end")
        .connect("esp_start", "handle")
        .connect("handle", "esp_end")
        .contained_in("esp_start", "esp")
        .contained_in("handle", "esp")
        .contained_in("esp_end", "esp")
        // Capture THIS delivery's `seq` locally at activation: the message
        // variables also propagate to the root scope, where later
        // deliveries overwrite them.
        .with_io(
            "handle",
            nanobpmn_engine_core::IoMapping {
                inputs: vec![nanobpmn_engine_core::Mapping {
                    source: "=seq".into(),
                    target: "mySeq".into(),
                }],
                outputs: Vec::new(),
            },
        )
        .build()
        .expect("valid process")
}

/// End-to-end #1874 (multi-partition): three messages are BUFFERED on the
/// correlation key's partition, then an instance on ANOTHER partition opens
/// a message event sub-process subscription, which the buffer's partition
/// drains through ack-paced remote deliveries (#1949). Waits until
/// `expected` `handle` jobs exist, then returns the `seq` variable each
/// saw and — per buffered message, in publish order — how many instances
/// it has correlated to.
async fn drain_buffered_backlog_remotely(
    interrupting: bool,
    expected: usize,
) -> (Vec<Value>, Vec<usize>) {
    let server = single_node_multi_partition();
    let process_id = if interrupting {
        "drain-int"
    } else {
        "drain-ni"
    };
    let mut names = std::collections::HashMap::new();
    names.insert(process_id.to_string(), format!("{process_id}.bpmn"));
    server
        .deploy_resources_locally(
            vec![buffered_esp_process(process_id, interrupting)],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy");

    let create_partition = server.engine.for_create().stats().partition;
    let order = cross_partition_order(create_partition);
    let sub_partition = nanobpmn_engine_core::subscription_partition(&order, 4);
    assert_ne!(sub_partition, create_partition);

    // Publish through the engine with a TTL (REST `timeToLive` wiring is
    // the follow-up #1943), on the partition that buffers the key.
    for seq in 1..=3i64 {
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("seq".to_string(), Value::Int(seq));
        let applied = server
            .apply_routed_command(
                sub_partition,
                Command::CorrelateMessage {
                    synchronous_correlation: false,
                    message_name: "drain".into(),
                    correlation_key: order.clone(),
                    variables,
                    business_id: None,
                    message_key: None,
                    time_to_live: Some(60_000),
                    message_id: None,
                    deadline: None,
                },
                None,
            )
            .await;
        assert!(matches!(applied, RoutedApply::Applied(_)), "publish {seq}");
    }
    let sub_engine = server
        .engine_handle_for(sub_partition)
        .expect("the subscription partition is local");
    assert_eq!(
        sub_engine.with(|j| j.state().buffered_messages.len()).await,
        3,
        "all three messages are buffered on the correlation key's partition"
    );

    let create_engine = server
        .engine_handle_for(create_partition)
        .expect("the create partition is local");
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.clone()));
    let pid = process_id.to_string();
    let accounting = CreateAccounting::enter(&server, 0);
    let rx = server.submit_create_detached_on(
        accounting,
        create_engine.clone(),
        move |engine| {
            let (process_id, sel_key, sel_ver) =
                resolve_create_selector(engine.state(), Some(pid), None, None)?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    variables,
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        },
        None,
    );
    let instance_key = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
        .await
        .expect("the create is answered")
        .expect("the detached owner is alive")
        .expect("the create applied")
        .instance_key;

    let handle_jobs = || async {
        create_engine
            .with(move |j| {
                j.state()
                    .jobs
                    .values()
                    .filter(|job| job.instance_key == instance_key && job.job_type == "handle")
                    .map(|job| {
                        j.engine()
                            .element_variables(instance_key, job.element_instance_key)
                            .get("mySeq")
                            .cloned()
                            .unwrap_or(Value::Null)
                    })
                    .collect::<Vec<Value>>()
            })
            .await
    };
    // Wait for the routed subscription open to be durable on the buffer's
    // partition: that is the point at which a (wrong) remote drain would
    // be triggered.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let opened = sub_engine
                .with(move |j| {
                    j.state()
                        .message_subscriptions
                        .values()
                        .any(|s| s.instance_key == instance_key)
                })
                .await;
            if opened {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the routed subscription open reaches the buffer's partition");
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while handle_jobs().await.len() < expected {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the ack-paced remote drain delivers the backlog");
    // Let any extra (wrong) delivery land before asserting none did.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let seen = handle_jobs().await;
    let correlated = sub_engine
        .with(|j| {
            let mut messages: Vec<_> = j.state().buffered_messages.values().collect();
            messages.sort_by_key(|m| m.seq);
            messages
                .iter()
                .map(|m| m.correlated_instances.len())
                .collect::<Vec<usize>>()
        })
        .await;
    (seen, correlated)
}

/// #1949: a REMOTE non-interrupting (persistent) subscription drains the
/// whole buffered backlog, one ack-paced delivery at a time, in publish
/// order — each message consumed exactly once.
#[tokio::test]
async fn remote_persistent_subscription_drains_the_backlog_in_order() {
    let (seen, correlated) = drain_buffered_backlog_remotely(false, 3).await;
    assert_eq!(seen, vec![Value::Int(1), Value::Int(2), Value::Int(3)]);
    assert_eq!(correlated, vec![1, 1, 1]);
}

/// #1949: a REMOTE interrupting subscription takes exactly the oldest
/// buffered message; the rest stay buffered, uncorrelated.
#[tokio::test]
async fn remote_interrupting_subscription_takes_exactly_the_oldest() {
    let (seen, correlated) = drain_buffered_backlog_remotely(true, 1).await;
    assert_eq!(seen, vec![Value::Int(1)]);
    assert_eq!(correlated, vec![1, 0, 0]);
}

/// #1604 (crash recovery): if a single-node server crashes AFTER the
/// create was answered at commit but BEFORE the cross-partition
/// `OpenMessageSubscription` became durable on the target partition,
/// restarting from the durable journals must recover the pending `Opening`
/// subscription, register it on the publication gate BEFORE accepting
/// publications, and re-drive the open to the target partition so a
/// publish issued immediately after restart correlates instead of being
/// discarded as unmatched.
#[tokio::test]
async fn restart_after_create_before_subscription_open_recovers_and_gates_publish() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpm-1604-restart-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create tempdir");
    struct DirGuard(std::path::PathBuf);
    impl Drop for DirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _dir_guard = DirGuard(dir.clone());
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let owned = topology.local_partitions();

    // Boot 1: deploy the message-catch process and create an instance on a
    // partition whose canonical subscription partition is DIFFERENT, while
    // stalling the target partition's actor so the create commits and
    // answers BEFORE the target open is applied/persisted.
    let crash_image = dir.with_extension("crash-image");
    let _ = std::fs::remove_dir_all(&crash_image);
    let _crash_image_guard = DirGuard(crash_image.clone());
    fn copy_dir_recursive(from: &std::path::Path, to: &std::path::Path) -> std::io::Result<()> {
        std::fs::create_dir_all(to)?;
        for entry in std::fs::read_dir(from)? {
            let entry = entry?;
            let dest = to.join(entry.file_name());
            if entry.file_type()?.is_dir() {
                copy_dir_recursive(&entry.path(), &dest)?;
            } else {
                std::fs::copy(entry.path(), &dest)?;
            }
        }
        Ok(())
    }
    let (created_instance_key, order, target_partition, create_partition) = {
        let (shared, recovery) =
            SharedWriter::open_segmented(&dir, &owned, 4, None).expect("open segmented boot 1");
        let fresh = recovery.fresh;
        let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
            recovery.engines.into_iter().collect();
        let journals: Vec<Journal> = owned
            .iter()
            .map(|p| {
                let engine = engines
                    .remove(p)
                    .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(*p));
                Journal::from_engine_shared(*p, engine, fresh, &shared)
            })
            .collect();
        let server = build_server_in_memory(journals, topology.clone());
        server
            .deploy_centralized(
                vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
                "<default>".into(),
            )
            .await
            .expect("deploy");
        let create_partition = server.engine.for_create().stats().partition;
        let create_engine = server
            .engine_handle_for(create_partition)
            .expect("create partition is local");
        let order = cross_partition_order(create_partition);
        let target = nanobpmn_engine_core::subscription_partition(&order, 4);
        let target_engine = server
            .engine_handle_for(target)
            .expect("target partition is local");

        // Stall the target actor so the routed `OpenMessageSubscription`
        // never reaches it before the simulated crash.
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
        let _barrier = tokio::spawn(async move {
            target_engine
                .with_low(move |_journal| {
                    let _ = parked_tx.send(());
                    release_rx.blocking_recv().ok();
                })
                .await;
        });
        parked_rx.await.expect("barrier holds target actor");

        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(order.clone()));
        let accounting = CreateAccounting::enter(&server, 0);
        let rx = server.submit_create_detached_on(
            accounting,
            create_engine,
            move |engine| {
                let (process_id, sel_key, sel_ver) = resolve_create_selector(
                    engine.state(),
                    Some("await-payment".into()),
                    None,
                    None,
                )?;
                apply_create_instance_direct(
                    engine,
                    Command::create_instance_versioned(
                        process_id.clone(),
                        variables,
                        Vec::new(),
                        None,
                        sel_key,
                        sel_ver,
                    ),
                    &process_id,
                    None,
                )
                .map_err(|e| (500, e.to_string()))
            },
            None,
        );
        let created = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
            .await
            .expect("create answered at commit despite stalled target")
            .expect("detached owner alive")
            .expect("create applied");
        // Simulate the crash by taking a crash image: copy the durable
        // directory while the target actor is still stalled (the create is
        // durable, the target open is not). Boot 2 recovers from the copy,
        // so nothing Boot 1 still does after its barrier is released (its
        // routing owner applying the queued open, its writer flushing) can
        // ever write into the log Boot 2 reopens.
        copy_dir_recursive(&dir, &crash_image).expect("copy crash image");
        drop(release_tx);
        (created.instance_key, order, target, create_partition)
    };

    // #1845 review: a CLUSTERED non-Raft node answers creates early too,
    // so its boot must recover the pending open even when the target
    // partition lives on a peer (absent from this node's journals). Model
    // the create node of a two-node cluster hosting only the source.
    {
        let clustered_image = dir.with_extension("clustered-image");
        let _ = std::fs::remove_dir_all(&clustered_image);
        let _clustered_guard = DirGuard(clustered_image.clone());
        copy_dir_recursive(&crash_image, &clustered_image).expect("copy clustered image");
        let (shared, recovery) =
            SharedWriter::open_segmented(&clustered_image, &[create_partition], 4, None)
                .expect("open clustered boot");
        let fresh = recovery.fresh;
        let journals: Vec<Journal> = recovery
            .engines
            .into_iter()
            .filter(|(p, _)| *p == create_partition)
            .map(|(p, engine)| Journal::from_engine_shared(p, engine, fresh, &shared))
            .collect();
        assert_eq!(journals.len(), 1, "only the source partition is hosted");
        let pending = boot_pending_subscription_opens(&journals, 4, false);
        assert!(
                pending.iter().any(|e| matches!(
                    e,
                    Event::MessageSubscriptionOpening { correlation_key, .. } if *correlation_key == order
                )),
                "a clustered non-Raft boot must recover the remote-target pending open, got {pending:?}"
            );
        // #1845 review: a recovered open must keep retry ownership — a
        // keyed delivery gets the bounded re-drive budget AND is retained
        // by the failed-opens queue when the peer is still offline.
        for e in &pending {
            let Some((_, command)) = ServerImpl::route_event(e, 4) else {
                panic!("recovered open must be routable: {e:?}");
            };
            assert!(
                ServerImpl::routed_command_is_idempotent(&command),
                "recovered open must carry a delivery key, got {e:?}"
            );
        }
        let retained = publication_gate::FailedOpens::default();
        assert_eq!(
            retained.record(&pending, None),
            pending.len(),
            "a failed recovered open must be queued for background re-drive"
        );
        assert!(
            boot_pending_subscription_opens(&journals, 4, true).is_empty(),
            "Raft recovers partition state asynchronously in raft_bootstrap"
        );
    }

    // Boot 2: recover from the crash image, never Boot 1's live directory.
    let (shared, recovery) =
        SharedWriter::open_segmented(&crash_image, &owned, 4, None).expect("open segmented boot 2");
    let fresh = recovery.fresh;
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    // Confirm the pre-condition: the target partition did NOT durably open
    // the subscription before the crash.
    assert!(
        engines
            .get(&target_partition)
            .map(|e| e.state().message_subscriptions.is_empty())
            .unwrap_or(true),
        "pre-condition: target partition has no durable subscription before recovery"
    );
    let journals: Vec<Journal> = owned
        .iter()
        .map(|p| {
            let engine = engines
                .remove(p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(*p));
            Journal::from_engine_shared(*p, engine, fresh, &shared)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);

    // Publish IMMEDIATELY after restart (no sleep): the publication gate
    // must hold the publish until startup recovery finishes re-driving the
    // pending `Opening` subscription, so the message correlates instead of
    // being discarded as unmatched.
    let (_message_key, correlated) = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        server.correlate_message_cluster(
            "payment-received".to_string(),
            order.clone(),
            None,
            None,
            None,
        ),
    )
    .await
    .expect("publish completes after startup recovery")
    .expect("publish applies");
    assert_eq!(
        correlated,
        Some(created_instance_key),
        "publish immediately after restart must correlate to the recovered instance"
    );
}

/// #1582: a source with no replica of the target rotates its forwards
/// through the target's replica set (never pinned to the static owner,
/// which may be a dead former leader), skipping itself.
#[test]
fn forward_candidate_rotates_through_the_replica_set() {
    let picks: Vec<u32> = (0..6)
        .filter_map(|a| ServerImpl::rotate_replica(&[1, 2, 3], 0, a))
        .collect();
    assert_eq!(picks, vec![1, 2, 3, 1, 2, 3]);
    // Self is skipped (a replica host normally uses its leader view, but
    // the rotation itself must never address this node).
    let picks: Vec<u32> = (0..4)
        .filter_map(|a| ServerImpl::rotate_replica(&[1, 2, 3], 2, a))
        .collect();
    assert_eq!(picks, vec![1, 3, 1, 3]);
    assert_eq!(ServerImpl::rotate_replica(&[2], 2, 0), None);
}

/// #1949: the message partition's resume confirmation is routed back
/// to the INSTANCE's partition (not the subscription's), as an
/// idempotent `ConfirmMessageSubscriptionResume`.
#[test]
fn resume_confirmation_routes_to_the_instance_partition() {
    let instance_key = (3u64 << nanobpmn_engine_core::LOCAL_BITS) | 7;
    let resumed = Event::MessageSubscriptionResumed {
        subscription_key: instance_key + 1,
        instance_key,
        partition: 1,
        generation: 4,
    };
    assert!(ServerImpl::is_routable_event(&resumed));
    let (target, command) = ServerImpl::route_event(&resumed, 4).expect("routable");
    assert_eq!(target, 3);
    assert!(matches!(
        command,
        Command::ConfirmMessageSubscriptionResume { subscription_key, generation }
            if subscription_key == instance_key + 1 && generation == 4
    ));
    assert!(ServerImpl::routed_command_is_idempotent(&command));
}

/// #2168: a signal broadcast's local proposal observation is bounded
/// (its caller treats a timeout as ambiguous, never a blind retry), so a
/// quorum-lost local leader cannot stall delivery to healthy partitions;
/// an unkeyed publish stays unbounded.
#[test]
fn broadcast_signal_proposal_observation_is_bounded() {
    let signal = Command::BroadcastSignal {
        signal_name: "s".into(),
        variables: Default::default(),
        signal_key: None,
    };
    assert!(!ServerImpl::routed_command_is_idempotent(&signal));
    assert!(ServerImpl::routed_observation_is_bounded(&signal));
    let publish = Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: "m".into(),
        correlation_key: "k".into(),
        variables: Default::default(),
        business_id: None,
        message_key: None,
        time_to_live: None,
        message_id: None,
        deadline: None,
    };
    assert!(!ServerImpl::routed_observation_is_bounded(&publish));
}

/// #1582: only keyed (deduped) routed commands may have their proposal
/// observation time out; an unkeyed publish must not, or a late commit
/// plus a republish would create duplicate message-start instances.
#[test]
fn only_keyed_routed_commands_are_observation_bounded() {
    let publish = Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: "m".into(),
        correlation_key: "k".into(),
        variables: Default::default(),
        business_id: None,
        message_key: None,
        time_to_live: None,
        message_id: None,
        deadline: None,
    };
    assert!(!ServerImpl::routed_command_is_idempotent(&publish));
    let num_partitions = 4;
    let opening = Event::MessageSubscriptionOpening {
        start_message_key: None,
        subscription_key: 1,
        instance_key: 2,
        element_instance_key: 3,
        element_id: "c".into(),
        message_name: "m".into(),
        correlation_key: "k".into(),
        kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
        delivery_key: Default::default(),
        process_id: None,
    };
    let (_, routed) =
        ServerImpl::route_event(&opening, num_partitions).expect("opening is routable");
    // A zero (legacy) delivery key is the engine's no-dedup sentinel.
    assert!(!ServerImpl::routed_command_is_idempotent(&routed));
    assert_eq!(ServerImpl::redrive_attempts(&routed), 1);
    assert_eq!(ServerImpl::redrive_attempts(&publish), 1);
    let keyed_opening = match opening {
        Event::MessageSubscriptionOpening {
            subscription_key,
            instance_key,
            element_instance_key,
            element_id,
            message_name,
            correlation_key,
            kind,
            ..
        } => Event::MessageSubscriptionOpening {
            start_message_key: None,
            subscription_key,
            instance_key,
            element_instance_key,
            element_id,
            message_name,
            correlation_key,
            kind,
            delivery_key: 7,
            process_id: None,
        },
        other => other,
    };
    let (_, keyed) =
        ServerImpl::route_event(&keyed_opening, num_partitions).expect("opening is routable");
    assert!(ServerImpl::routed_command_is_idempotent(&keyed));
    assert_eq!(
        ServerImpl::redrive_attempts(&keyed),
        ROUTE_REDRIVE.max_attempts
    );
}

/// #1582: the observer of a detached proposal never sees routable
/// follow-ups — the proposer task alone routes them, so a result that
/// races the observer's timeout cannot drop them nor route them twice.
#[tokio::test]
async fn observed_proposal_result_excludes_routable_follow_ups() {
    let opening = Event::MessageSubscriptionOpening {
        start_message_key: None,
        subscription_key: 1,
        instance_key: 2,
        element_instance_key: 3,
        element_id: "c".into(),
        message_name: "m".into(),
        correlation_key: "k".into(),
        kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
        delivery_key: 9,
        process_id: None,
    };
    let other = Event::DecisionInstanceDeleted {
        instance_key: 2,
        decision_evaluation_key: 4,
    };
    assert!(ServerImpl::is_routable_event(&opening));
    let events = Arc::new(vec![opening.clone(), other.clone()]);
    // Whether the events are the task's own or still shared with the apply.
    for shared in [Some(Arc::clone(&events)), None] {
        let given = shared.unwrap_or_else(|| Arc::new(events.to_vec()));
        let (observed, follow_ups) = ServerImpl::split_routable(given).await;
        assert_eq!(*observed, vec![other.clone()]);
        assert_eq!(follow_ups, vec![opening.clone()]);
    }
}

/// #1582: transient non-delivery (5xx, the 503 leader race, transport
/// failures) is retried; a 4xx is permanent; the backoff is bounded.
#[test]
fn route_attempt_classification_and_backoff_are_bounded() {
    use nano_server_raft::peer::{PeerError, PeerResult};
    assert_eq!(
        RouteAttempt::from_status(200, String::new()),
        RouteAttempt::Delivered
    );
    assert!(matches!(
        RouteAttempt::from_status(404, "x".into()),
        RouteAttempt::Rejected(404, _)
    ));
    assert!(matches!(
        RouteAttempt::from_status(503, "x".into()),
        RouteAttempt::Transient(_)
    ));
    assert!(matches!(
        RouteAttempt::from_status(500, "x".into()),
        RouteAttempt::Transient(_)
    ));
    for e in [
        PeerError::Closed,
        PeerError::Timeout,
        PeerError::Connect("refused".into()),
    ] {
        assert!(matches!(
            RouteAttempt::from_peer(Err(e)),
            RouteAttempt::Transient(_)
        ));
    }
    let reply = PeerResult {
        status: 409,
        body: Some(serde_json::Value::String("conflict".into())),
    };
    assert_eq!(
        RouteAttempt::from_peer(Ok(reply)),
        RouteAttempt::Rejected(409, "conflict".into())
    );
    assert_eq!(
        ROUTE_REDRIVE.backoff(1),
        std::time::Duration::from_millis(50)
    );
    assert_eq!(
        ROUTE_REDRIVE.backoff(2),
        std::time::Duration::from_millis(100)
    );
    assert_eq!(ROUTE_REDRIVE.backoff(40), ROUTE_REDRIVE.cap);
    let total: std::time::Duration = (1..ROUTE_REDRIVE.max_attempts)
        .map(|a| ROUTE_REDRIVE.backoff(a))
        .sum();
    assert!(
        total >= std::time::Duration::from_secs(5),
        "rides out an election: {total:?}"
    );
    assert!(
        total <= std::time::Duration::from_secs(30),
        "bounded: {total:?}"
    );
}

/// #1582: a forwarded create whose transport outcome is AMBIGUOUS — the peer
/// link closed, or the request timed out, after the create may have been sent
/// — must NOT be retried when the create carries no business id, because the
/// peer may already have committed it and a blind retry mints a duplicate
/// instance. The bounded forward loop (`forward_create_bounded`) surfaces such
/// an outcome as a retryable-via-client 500 instead of re-driving, mirroring
/// the REST path (`forward_create_once`), which already maps any transport
/// `Err` to a non-rerouted 502. A business id is NOT a dedup key, so keyed
/// creates are guarded identically (#3077 review; see
/// `bounded_create_unknown_outcome_ignores_business_id` below).
///
/// This pins the *classification* the guard relies on: a link-closed reply is
/// distinguishable from a timeout, and BOTH are ambiguous for an unkeyed
/// create (unlike a deterministic 400/409 rejection, which is safe to surface
/// directly, or a clean 200, which is a committed success).
#[test]
fn unkeyed_create_ambiguous_outcomes_are_not_retried() {
    use nano_server_raft::peer::{PeerResult, is_link_closed_result};
    // The two ambiguous outcomes the guard must catch for an unkeyed create:
    // a synthetic link-closed reply (status 502 + LINK_CLOSED_BODY) ...
    let link_closed = PeerResult {
        status: 502,
        body: Some(serde_json::Value::String(
            nano_server_raft::peer::LINK_CLOSED_BODY.into(),
        )),
    };
    assert!(is_link_closed_result(&link_closed));
    // ... and a transport timeout, which surfaces as `Err(PeerError::Timeout)`
    // (distinct from a link-closed `Ok` reply) and is matched by the
    // `bounded_create_unknown_outcome` guard.
    // A deterministic rejection is NOT ambiguous and must keep surfacing
    // directly (the 400/409 short-circuit arms precede the guard).
    let conflict = PeerResult {
        status: 409,
        body: Some(serde_json::Value::String("conflict".into())),
    };
    assert!(!is_link_closed_result(&conflict));
    // A clean success is likewise unambiguous.
    let ok = PeerResult {
        status: 200,
        body: None,
    };
    assert!(!is_link_closed_result(&ok) && is_ok_status(ok.status));
}

/// #3077 review: the bounded forward loop's unknown-outcome guard must not
/// depend on a business id (it is not a dedup key). The classifier takes no
/// business id, so a keyed lost-reply create is surfaced as a non-retried 500
/// exactly like an unkeyed one; only a known-not-applied error retries.
#[test]
fn bounded_create_unknown_outcome_ignores_business_id() {
    use nano_server_raft::peer::{PeerError, PeerResult};
    let link_closed: Result<PeerResult, PeerError> = Ok(PeerResult {
        status: 502,
        body: Some(serde_json::Value::String(
            nano_server_raft::peer::LINK_CLOSED_BODY.into(),
        )),
    });
    assert!(bounded_create_unknown_outcome(&link_closed).is_some());
    for e in [PeerError::Timeout, PeerError::Closed] {
        assert!(
            bounded_create_unknown_outcome(&Err(e)).is_some(),
            "a lost reply is an unknown outcome: never re-driven"
        );
    }
    for e in [PeerError::NotSent, PeerError::Connect("refused".into())] {
        assert!(
            bounded_create_unknown_outcome(&Err(e)).is_none(),
            "a never-sent create is known not applied: retryable"
        );
    }
    let transient: Result<PeerResult, PeerError> = Ok(PeerResult {
        status: 503,
        body: None,
    });
    assert!(bounded_create_unknown_outcome(&transient).is_none());
}

/// start -> serviceTask "work" with an interrupting message boundary keyed on
/// `orderId` -> end. The boundary subscription opens when the task activates;
/// when its canonical home is another partition, the publish must interrupt
/// the activity across the partition boundary and run the boundary flow.
#[tokio::test]
async fn cross_partition_message_boundary_interrupts_via_the_pump() {
    let server = single_node_multi_partition();
    let proc = ProcessBuilder::new("guarded")
        .start_event("s")
        .service_task("work", "do-work")
        .message_boundary_event("cancel-it", "work", "abort-order", "orderId")
        .end_event("done-normally")
        .end_event("aborted")
        .connect("s", "work")
        .connect("work", "done-normally")
        .connect("cancel-it", "aborted")
        .build()
        .expect("valid boundary process");
    let mut names = std::collections::HashMap::new();
    names.insert("guarded".to_string(), "guarded.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy the boundary process on every owned partition");

    // Find an instance whose boundary subscription is canonically off its own
    // partition. The token parks on the service-task job; the boundary sub is
    // opened (and its Open routed) as soon as the task activates.
    let mut chosen: Option<(String, nanobpmn_engine_core::Key)> = None;
    for i in 0..64u32 {
        let order = format!("abort-{i}");
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(order.clone()));
        let (key, completed) = server
            .create_for_stream(Some("guarded".into()), None, variables)
            .await
            .expect("create succeeds");
        assert!(!completed, "the instance parks on the service task");
        if nanobpmn_engine_core::subscription_partition(&order, 4)
            != nanobpmn_engine_core::partition_of(key)
        {
            chosen = Some((order, key));
            break;
        }
    }
    let (order, instance_key) =
        chosen.expect("a cross-partition boundary placement appears within 64 creates");

    // Publishing the boundary message interrupts the activity across the
    // partition boundary: the canonical sub matches on the hash partition,
    // and the correlation is routed back to cancel the job and run the
    // boundary flow to the instance's completion.
    let (_message_key, correlated) = server
        .correlate_message_local(
            "abort-order".into(),
            order.clone(),
            std::collections::BTreeMap::new(),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("correlation with a valid business id");
    assert_eq!(
        correlated,
        Some(instance_key),
        "the publish interrupts the cross-partition guarded activity"
    );

    let (_vars, completed) = server
        .await_completion_for_stream(instance_key, None, Some(2000), Default::default())
        .await;
    assert!(
        completed,
        "the instance completes down the boundary path after the cross-partition interrupt"
    );
}

#[tokio::test]
async fn message_start_distributes_instances_off_the_deploy_partition() {
    // Message-start subscriptions live solely on the deploy partition (0), so
    // every publish fires there. Without distribution every created instance
    // would pile onto partition 0; the round-robin dispatcher must spread them
    // across all partitions (routed via the host pump as DispatchStartInstance).
    let server = single_node_multi_partition();
    let proc = ProcessBuilder::new("intake")
        .message_start_event("start", "order-placed")
        .service_task("work", "do-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("intake".to_string(), "intake.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy the message-start process on every owned partition");

    // Publish many distinctly-keyed messages; each fires the message-start
    // subscription on partition 0 and dispatches the created instance round-
    // robin across the four partitions.
    for i in 0..16u32 {
        server
            .correlate_message_everywhere(
                "order-placed".into(),
                format!("order-{i}"),
                std::collections::BTreeMap::new(),
                None,
                None,
                None,
                None,
            )
            .await
            .expect("correlation with a valid business id");
    }

    // Count the parked instances per partition directly from each engine.
    let mut per_partition = Vec::new();
    for handle in server.engine.all() {
        let n = handle
            .with(|engine| engine.engine().state().instances.len())
            .await;
        per_partition.push(n);
    }
    let total: usize = per_partition.iter().sum();
    assert_eq!(total, 16, "every publish created exactly one instance");
    let partitions_used = per_partition.iter().filter(|&&n| n > 0).count();
    assert!(
        partitions_used >= 2,
        "instances must spread off partition 0 (per-partition counts: {per_partition:?})"
    );
    assert!(
        per_partition[0] < 16,
        "partition 0 must NOT hold every instance (per-partition counts: {per_partition:?})"
    );
}

/// #1434: a multi-partition publish applies `CorrelateMessage` on the
/// correlation-key hash partition AND partition 0 (message starts). Both
/// must record the ONE message key the publish response returns, so the
/// correlation history is searchable by it — previously each partition
/// minted its own key and the partition-0 message-start row carried a key
/// the client never saw.
#[tokio::test]
async fn multi_partition_publish_records_one_message_key_across_partitions() {
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Search;
    let server = single_node_multi_partition();
    let proc = ProcessBuilder::new("intake")
        .message_start_event("start", "order-placed")
        .service_task("work", "do-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("intake".to_string(), "intake.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy the message-start process on every owned partition");

    // A correlation key whose hash partition is NOT partition 0, so the
    // publish fans out to two partitions.
    let correlation_key = (0..64)
        .map(|i| format!("order-{i}"))
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 4) != 0)
        .expect("some key hashes off partition 0");
    let mut request = models::MessagePublicationRequest::new("order-placed".to_string());
    request.correlation_key = Some(correlation_key);
    let resp = server
        .publish_message_impl(&request)
        .await
        .expect("publish returns");
    let apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(published) = resp
    else {
        panic!("expected a 200 publication, got {resp:?}");
    };
    let message_key = published.message_key.0.clone();

    // The partition-0 message-start correlation is searchable by the key
    // the client received.
    let query = models::CorrelatedMessageSubscriptionSearchQuery {
        page: None,
        sort: None,
        filter: Some(models::CorrelatedMessageSubscriptionFilter {
            message_key: Some(models::BasicStringFilterProperty::String(
                message_key.clone(),
            )),
            ..models::CorrelatedMessageSubscriptionFilter::new()
        }),
    };
    let mut by_key = Vec::new();
    for _ in 0..200 {
        let resp = server
            .search_correlated_message_subscriptions_impl(&Some(query.clone()))
            .await
            .expect("search returns");
        let Search::Status200_TheCorrelatedMessageSubscriptionsSearchResult(result) = resp else {
            panic!("expected a 200 result");
        };
        if !result.items.is_empty() {
            by_key = result.items;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        by_key.len(),
        1,
        "the message-start correlation is recorded under the returned messageKey {message_key}"
    );
    assert_eq!(by_key[0].message_key.0, message_key);
    assert_eq!(by_key[0].element_id, "start");

    // And no correlation row carries a different (per-partition) key.
    let resp = server
        .search_correlated_message_subscriptions_impl(&None)
        .await
        .expect("search returns");
    let Search::Status200_TheCorrelatedMessageSubscriptionsSearchResult(all) = resp else {
        panic!("expected a 200 result");
    };
    assert!(
        all.items.iter().all(|row| row.message_key.0 == message_key),
        "every correlation row of one publication shares its key"
    );
}

/// token reaches the catch only when the job COMPLETES, exercising the
/// completion-path pump (not the create-path pump).
const SERVICE_THEN_CATCH_BPMN: &str = r#"
      <bpmn:definitions
          xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
          xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="work-then-wait">
          <bpmn:startEvent id="s" />
          <bpmn:serviceTask id="work">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="work" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:intermediateCatchEvent id="await">
            <bpmn:messageEventDefinition messageRef="Message_1" />
          </bpmn:intermediateCatchEvent>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="work" />
          <bpmn:sequenceFlow id="f1" sourceRef="work" targetRef="await" />
          <bpmn:sequenceFlow id="f2" sourceRef="await" targetRef="e" />
        </bpmn:process>
        <bpmn:message id="Message_1" name="payment-received">
          <bpmn:extensionElements>
            <zeebe:subscription correlationKey="=orderId" />
          </bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;

#[tokio::test]
async fn cross_partition_catch_after_job_completion_completes() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("work-then-wait.bpmn".into(), SERVICE_THEN_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy succeeds");

    // Find a create that parks the (eventual) subscription off the instance
    // partition. The token is still at the service task here; the catch — and
    // its Opening — is only reached when the job completes below.
    let mut chosen: Option<(String, nanobpmn_engine_core::Key)> = None;
    for i in 0..64u32 {
        let order = format!("svc-order-{i}");
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(order.clone()));
        let (key, _completed) = server
            .create_for_stream(Some("work-then-wait".into()), None, variables)
            .await
            .expect("create succeeds");
        let p_inst = nanobpmn_engine_core::partition_of(key);
        let p_sub = nanobpmn_engine_core::subscription_partition(&order, 4);
        if p_sub != p_inst {
            chosen = Some((order, key));
            break;
        }
    }
    let (order, instance_key) = chosen.expect("a cross-partition placement within 64 creates");

    // Activate and complete this instance's job: the token advances onto the
    // message catch, emitting an Opening the completion-path pump must route.
    let p_inst = nanobpmn_engine_core::partition_of(instance_key);
    let jobs = server
        .activate_for_stream("work", "w", 64, 60_000, None)
        .await;
    let job_key = jobs
        .iter()
        .map(|j| j.job_key.0.parse::<u64>().expect("numeric job key"))
        .find(|k| nanobpmn_engine_core::partition_of(*k) == p_inst)
        .expect("our instance's job is activatable");
    server
        .complete_job_for_stream(job_key, std::collections::BTreeMap::new(), None, None)
        .await
        .expect("complete succeeds")
        .wait()
        .await;

    // Routing is fire-and-forget off the pipelined completion path, so the
    // canonical Open may not be recorded the instant we publish; retry until
    // the publish correlates (or give up after a bounded number of tries).
    let mut correlated = None;
    for _ in 0..50 {
        let (_mk, c) = server
            .correlate_message_local(
                "payment-received".into(),
                order.clone(),
                std::collections::BTreeMap::new(),
                None,
                None,
                None,
                None,
            )
            .await
            .expect("correlation with a valid business id");
        if c == Some(instance_key) {
            correlated = c;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        correlated,
        Some(instance_key),
        "the publish correlates after the completion-path pump opens the sub"
    );

    let (_vars, completed) = server
        .await_completion_for_stream(instance_key, None, Some(2000), Default::default())
        .await;
    assert!(
        completed,
        "instance completes after the post-job-completion correlation"
    );
}

/// A signal catch followed by a message catch keyed on `orderId`.
const SIGNAL_THEN_MESSAGE_BPMN: &str = r#"
      <bpmn:definitions
          xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
          xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="signal-then-message">
          <bpmn:startEvent id="s" />
          <bpmn:intermediateCatchEvent id="go">
            <bpmn:signalEventDefinition signalRef="Signal_1" />
          </bpmn:intermediateCatchEvent>
          <bpmn:intermediateCatchEvent id="await">
            <bpmn:messageEventDefinition messageRef="Message_1" />
          </bpmn:intermediateCatchEvent>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="go" />
          <bpmn:sequenceFlow id="f1" sourceRef="go" targetRef="await" />
          <bpmn:sequenceFlow id="f2" sourceRef="await" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Signal_1" name="go-signal" />
        <bpmn:message id="Message_1" name="after-signal">
          <bpmn:extensionElements>
            <zeebe:subscription correlationKey="=orderId" />
          </bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;

/// #2181: once a signal broadcast committed, its subscription follow-ups
/// are durable whatever happens to the submitter. The submitter is parked
/// right after commit and cancelled; the signal-to-message catch must
/// still reach `Open` (not stay `Opening`) and correlate.
#[tokio::test]
async fn signal_broadcast_follow_ups_survive_submitter_cancellation() {
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![(
                "signal-then-message.bpmn".into(),
                SIGNAL_THEN_MESSAGE_BPMN.into(),
            )],
            "<default>".into(),
        )
        .await
        .expect("deploy succeeds");
    let mut chosen: Option<(String, nanobpmn_engine_core::Key)> = None;
    for i in 0..64u32 {
        let order = format!("sig-order-{i}");
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(order.clone()));
        let (key, _completed) = server
            .create_for_stream(Some("signal-then-message".into()), None, variables)
            .await
            .expect("create succeeds");
        if nanobpmn_engine_core::subscription_partition(&order, 4)
            != nanobpmn_engine_core::partition_of(key)
        {
            chosen = Some((order, key));
            break;
        }
    }
    let (order, instance_key) = chosen.expect("a cross-partition placement within 64 creates");

    // Arm the gate: the detached task stops after its durable apply,
    // before routing; the submitter is cancelled while it is held there.
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *server
        .broadcast_routing_gate_for_test
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some((reached_tx, release_rx));
    let all: Vec<u64> = (0..4).collect();
    let submitter = {
        let server = server.clone();
        tokio::spawn(async move {
            server
                .broadcast_signal_local(
                    "go-signal".into(),
                    std::collections::BTreeMap::new(),
                    all,
                    None,
                    None,
                )
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(10), reached_rx)
        .await
        .expect("the detached task reached the routing gate")
        .expect("gate sender kept");
    submitter.abort();
    assert!(
        submitter
            .await
            .expect_err("submitter aborted")
            .is_cancelled(),
        "the submitter was cancelled after commit, before routing"
    );
    release_tx
        .send(())
        .expect("detached task still owns routing");

    // The routed Opening arms the canonical subscription on the
    // correlation key's partition; unrouted, it never appears there.
    let handle = server
        .engine_handle_for(nanobpmn_engine_core::subscription_partition(&order, 4))
        .expect("subscription partition is local");
    let mut open = false;
    for _ in 0..300 {
        open = handle
            .with(move |j| {
                j.state().message_subscriptions.values().any(|s| {
                    s.instance_key == instance_key
                        && s.state == nanobpmn_engine_core::MessageSubscriptionState::Open
                })
            })
            .await;
        if open {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        open,
        "the committed Opening reached Open despite the cancel"
    );

    let (_mk, correlated) = server
        .correlate_message_local(
            "after-signal".into(),
            order,
            std::collections::BTreeMap::new(),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("correlation with a valid business id");
    assert_eq!(correlated, Some(instance_key), "the catch correlates");
    let (_vars, completed) = server
        .await_completion_for_stream(instance_key, None, Some(2000), Default::default())
        .await;
    assert!(completed, "instance completes after the correlation");
}

/// #2404 regression: a keyed cross-partition `StartInstanceDispatched`
/// that was committed on the sender but never routed — its routing pump
/// (and any `FailedOpens` entry) lived only in the memory of a process
/// that restarted — is not lost. The dispatch is replicated sender state,
/// so the background re-drive rebuilds it, the target mints the instance,
/// and the target's receipt clears it on the sender.
#[tokio::test]
async fn unrouted_start_dispatch_is_redriven_from_durable_state() {
    const START_BPMN: &str = r#"
          <bpmn:definitions
              xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
              xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="on-order">
              <bpmn:startEvent id="s">
                <bpmn:messageEventDefinition messageRef="Message_1" />
              </bpmn:startEvent>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="e" />
            </bpmn:process>
            <bpmn:message id="Message_1" name="order-placed" />
          </bpmn:definitions>"#;
    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("on-order.bpmn".into(), START_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    // Publish on partition 0 (where message starts live) WITHOUT routing
    // the follow-ups: exactly the state a sender restart leaves behind.
    let mut dispatch = None;
    for i in 0..16 {
        let RoutedApply::Applied(events) = server
            .apply_routed_command(
                0,
                Command::CorrelateMessage {
                    synchronous_correlation: false,
                    message_name: "order-placed".into(),
                    correlation_key: format!("k{i}"),
                    variables: Default::default(),
                    business_id: None,
                    message_key: None,
                    time_to_live: Some(0),
                    message_id: None,
                    deadline: None,
                },
                None,
            )
            .await
        else {
            panic!("the publish applies on partition 0");
        };
        dispatch = events.iter().find(|e| {
                matches!(e, Event::StartInstanceDispatched { delivery_key, .. } if *delivery_key != 0)
            }).cloned();
        if dispatch.is_some() {
            break;
        }
    }
    let dispatch = dispatch.expect("a publish dispatches a keyed start off partition 0");
    let Event::StartInstanceDispatched {
        delivery_key,
        target_partition,
        ..
    } = dispatch.clone()
    else {
        unreachable!()
    };
    assert!(server.failed_opens.is_empty(), "nothing held in memory");
    assert!(
        server
            .in_flight_buffered_deliveries()
            .await
            .contains(&dispatch),
        "the undelivered dispatch is rebuilt from durable state"
    );
    let target = server.engine_handle_for(target_partition).unwrap();
    let sender = server.engine_handle_for(0).unwrap();
    let delivered = || {
        let target = target.clone();
        async move {
            target
                .with(move |j| j.engine().state().routed_deliveries.contains(delivery_key))
                .await
        }
    };
    // A fresh dispatch is not re-sent on the first pass (its pump may
    // still be routing it)…
    server.redrive_stalled_buffered_deliveries().await;
    assert!(!delivered().await, "not re-sent on the first pass");
    // …but one still pending on the next pass is, and its receipt clears
    // it on the sender.
    server.redrive_stalled_buffered_deliveries().await;
    let mut cleared = false;
    for _ in 0..500 {
        cleared = sender
            .with(|j| j.engine().pending_start_dispatches().is_empty())
            .await;
        if cleared {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(delivered().await, "the re-driven start reached its target");
    assert!(cleared, "the target's receipt cleared the pending dispatch");
    // The sender's answer settles the target's pinned dedup entry, so no
    // receipt is re-driven any more.
    let mut settled = false;
    for _ in 0..500 {
        settled = target
            .with(|j| j.engine().pending_start_dispatch_receipts().is_empty())
            .await;
        if settled {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        settled,
        "the sender's acknowledgement unpinned the target's entry"
    );
    assert!(
        !server
            .in_flight_buffered_deliveries()
            .await
            .contains(&dispatch)
    );
    // r4786571325: a stale copy of the settled dispatch — queued in
    // `failed_opens`, or held by a late-finishing pump — is never
    // delivered again: the target's dedup entry is unpinned now and may
    // be evicted, so a delivery could mint a second instance. Without the
    // sender-state check the target would apply it (and answer with a
    // fresh receipt).
    let (route_target, command) =
        ServerImpl::route_event(&dispatch, server.engine.topology().num_partitions)
            .expect("a start dispatch routes");
    let produced = server
        .route_with_redrive(route_target, command, dispatch.clone(), None)
        .await
        .expect("an acknowledged dispatch is treated as delivered");
    assert!(
        produced.is_empty(),
        "not re-applied on the target: {produced:?}"
    );
    server
        .failed_opens
        .record(std::slice::from_ref(&dispatch), None);
    assert!(server.start_dispatch_acknowledged(&dispatch).await);
}

#[tokio::test]
async fn message_start_correlation_reaches_partition_zero() {
    // The route-to-one publish target set always includes partition 0, where
    // message-start subscriptions live. A publish whose correlation key hashes
    // to a NON-zero partition must still create a start instance on p0.
    const START_BPMN: &str = r#"
          <bpmn:definitions
              xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
              xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="on-order">
              <bpmn:startEvent id="s">
                <bpmn:messageEventDefinition messageRef="Message_1" />
              </bpmn:startEvent>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="e" />
            </bpmn:process>
            <bpmn:message id="Message_1" name="order-placed" />
          </bpmn:definitions>"#;

    let server = single_node_multi_partition();
    server
        .deploy_centralized(
            vec![("on-order.bpmn".into(), START_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy succeeds");

    // Pick a correlation key that hashes OFF partition 0, proving p0 is hit
    // even though the hash target is elsewhere.
    let key = (0..)
        .map(|i| format!("k{i}"))
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 4) != 0)
        .expect("a non-zero-hashing key exists");

    let (_message_key, instance) = server
        .correlate_message_local(
            "order-placed".into(),
            key,
            std::collections::BTreeMap::new(),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("correlation with a valid business id");
    let instance_key = instance.expect("the message-start created an instance on p0");
    assert_eq!(
        nanobpmn_engine_core::partition_of(instance_key),
        0,
        "message-start instances are minted on the deployment partition"
    );
}

#[tokio::test]
async fn single_partition_message_catch_is_byte_identical() {
    // With one partition the pump must never engage: the engine takes the
    // inline local path, correlation completes the instance directly.
    let server = ServerImpl::default();
    assert!(server.engine.is_single());
    server
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy succeeds");

    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str("order-x".into()));
    let (instance_key, completed) = server
        .create_for_stream(Some("await-payment".into()), None, variables)
        .await
        .expect("create succeeds");
    assert!(!completed, "parks at the catch");

    let (_message_key, correlated) = server
        .correlate_message_local(
            "payment-received".into(),
            "order-x".into(),
            std::collections::BTreeMap::new(),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("correlation with a valid business id");
    assert_eq!(correlated, Some(instance_key));

    let (_vars, completed) = server
        .await_completion_for_stream(instance_key, None, Some(2000), Default::default())
        .await;
    assert!(completed, "single-partition correlation completes inline");
}

/// Serves `server`'s intra-cluster falcon endpoint on `listener`.
fn serve_cluster_node(server: ServerImpl, listener: tokio::net::TcpListener) {
    let registry = falcon::Registry::new();
    falcon::spawn_dispatcher(server.clone(), registry.clone());
    let app = falcon::cluster_router(server, registry, None);
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
}

/// Two real in-process nodes (4 partitions, RF1) serving each other's
/// intra-cluster falcon endpoint.
pub(super) async fn two_node_cluster() -> (ServerImpl, ServerImpl) {
    let mut nodes = n_node_cluster(2).await.into_iter();
    match (nodes.next(), nodes.next()) {
        (Some(n0), Some(n1)) => (n0, n1),
        _ => panic!("n_node_cluster(2) builds two nodes"),
    }
}

/// `count` real in-process nodes (4 partitions, RF1) serving each other's
/// intra-cluster falcon endpoint.
pub(super) async fn n_node_cluster(count: u32) -> Vec<ServerImpl> {
    let mut listeners = Vec::new();
    for i in 0..count {
        listeners.push(
            tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .unwrap_or_else(|e| panic!("bind node {i}: {e}")),
        );
    }
    let urls: Vec<String> = listeners
        .iter()
        .map(|l| crate::test_peer_url::peer_url(l.local_addr().expect("addr").port()))
        .collect();
    let mut nodes = Vec::new();
    for (node_id, listener) in (0..count).zip(listeners) {
        let topology = cluster::Topology::genesis(cluster::ClusterSettings {
            node_id,
            peers: urls.clone(),
            num_partitions: 4,
            replication_factor: 1,
            observers: Vec::new(),
        });
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        let server = build_server_in_memory(journals, topology);
        serve_cluster_node(server.clone(), listener);
        nodes.push(server);
    }
    nodes
}

pub(super) const STRAIGHT_THROUGH_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" id="d" targetNamespace="t">
  <bpmn:process id="straight-through" isExecutable="true">
    <bpmn:startEvent id="s" />
    <bpmn:endEvent id="e" />
    <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="e" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dg">
    <bpmndi:BPMNPlane id="pl" bpmnElement="straight-through">
      <bpmndi:BPMNShape id="s_di" bpmnElement="s"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="e_di" bpmnElement="e"><dc:Bounds x="200" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f_di" bpmnElement="f"><di:waypoint x="136" y="118" /><di:waypoint x="200" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

/// #2281: the `deleteHistory` collection is cluster-wide. Ended instances
/// are spread over a two-node cluster; collecting through EITHER node
/// returns every one of them, including those whose history lives only
/// on the peer. The deletion classification only treats a process
/// definition as having history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_history_collection_spans_a_two_node_cluster() {
    let (n0, n1) = two_node_cluster().await;
    n0.deploy_centralized(
        vec![("straight.bpmn".into(), STRAIGHT_THROUGH_BPMN.into())],
        "<default>".into(),
    )
    .await
    .expect("deploy");
    let create_body =
        models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
            models::ProcessInstanceCreationInstructionById::new("straight-through".to_string()),
        );
    let mut def_key = 0u64;
    let mut instances = std::collections::BTreeSet::new();
    for _ in 0..8 {
        let created = match n0.create_process_instance_impl(&create_body).await {
                Ok(apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(r)) => r,
                other => panic!("expected 200 create, got {other:?}"),
            };
        def_key = created.process_definition_key.0.parse().expect("def key");
        instances.insert(created.process_instance_key.0.parse::<u64>().expect("key"));
    }
    let ended_on = |node: &ServerImpl| -> std::collections::BTreeSet<u64> {
        node.store
            .process_instances()
            .into_iter()
            .filter(|i| i.state == ProcessInstanceState::Completed && instances.contains(&i.key))
            .map(|i| i.key)
            .collect()
    };
    let mut settled = false;
    for _ in 0..1000 {
        if ended_on(&n0).len() + ended_on(&n1).len() == instances.len() {
            settled = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(settled, "every instance completes");
    assert!(
        !ended_on(&n1).is_empty() && !ended_on(&n0).is_empty(),
        "precondition: ended history lives on both nodes"
    );
    assert!(n0.is_process_definition_key(def_key).await);
    // Review r4807135589: the owner's classification fails closed (503)
    // when partition 0's read barrier fails, e.g. a newly elected leader
    // that has not applied its predecessor's committed deployment — it
    // must never answer "not a process" and skip the history preflight.
    assert_eq!(
        n0.is_process_definition_key_authoritative_with(def_key, async { false })
            .await
            .map_err(|(code, _)| code),
        Err(503)
    );
    assert_eq!(
        n0.is_process_definition_key_authoritative_with(def_key, async { true })
            .await,
        Ok(true)
    );
    assert_eq!(
        n0.is_process_definition_key_authoritative(def_key).await,
        Ok(true),
        "the real barrier passes on a settled node"
    );
    assert!(
        !n0.is_process_definition_key(def_key.wrapping_add(1_000_000))
            .await
    );
    for gateway in [&n0, &n1] {
        let collected = gateway
            .cluster_definition_history_keys(def_key)
            .await
            .expect("cluster-wide collection");
        assert_eq!(collected, instances, "the peer's history is included");
    }
}

/// #2472: an owning shard that cannot apply through a leader-confirmed
/// Raft position (a lagging owner) fails the history listing 503 — even
/// though its read model would answer — and the read model is never
/// consulted before the fence passes.
#[tokio::test]
async fn delete_history_listing_fails_closed_on_a_lagging_owner() {
    let mut server =
        build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    // The injected fence models an owner that lags its leader.
    let err = server
        .local_definition_history_keys_with(&[7], async {
            Err((503, "partition 0 lags its leader".to_string()))
        })
        .await
        .expect_err("a lagging owner must fail the listing");
    assert_eq!(err.0, 503, "{err:?}");
    // A non-Raft owner applies synchronously: the real fence passes.
    server
        .local_definition_history_keys(&[7])
        .await
        .expect("non-Raft owner lists");
    // A Raft-replicated owner whose group cannot confirm a leader-applied
    // position (here: not registered yet) fails the real listing closed.
    server.raft_configured = true;
    let err = server
        .local_definition_history_keys(&[7])
        .await
        .expect_err("an unconfirmed Raft owner must fail the listing");
    assert_eq!(err.0, 503, "{err:?}");
}

/// #2472: a peer that still runs the unfenced `definition-history-listing-v1`
/// listing (a rolling upgrade from #2470) fails the collection closed, even
/// though it answers the listing: its 200 may omit committed history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_history_collection_rejects_a_peer_with_an_unfenced_listing() {
    let (n0, n1) = two_node_cluster().await;
    n1.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .push(nano_falcon_protocol::cluster_join::FEATURE_FENCED_DEFINITION_HISTORY_LISTING);
    let err = n0
        .cluster_definition_history_keys(7)
        .await
        .expect_err("an unfenced peer listing must fail the collection");
    assert_eq!(err.0, 503, "{err:?}");
    assert!(err.1.contains("Raft fence"), "{err:?}");
}

/// #2281: a peer that cannot answer the history listing fails the
/// collection closed (503) instead of returning a partial set.
#[tokio::test]
async fn delete_history_collection_fails_closed_on_an_unreachable_peer() {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 2,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let server = build_server_in_memory(journals, topology);
    let err = server
        .cluster_definition_history_keys(7)
        .await
        .expect_err("an unreachable peer must fail the collection");
    assert_eq!(err.0, 503, "{err:?}");
}

/// #2168: `POST /v2/signals/broadcast` reaches EVERY partition of a
/// multi-node cluster. Signal subscriptions live on each waiting
/// instance's partition, so a broadcast entering through node 1 must
/// correlate the catches parked on node 0's partitions too, under one
/// signal key. A peer handed that key over the fan-out frame reuses it on
/// every partition it applies and reports exactly those partitions.
#[tokio::test]
async fn signal_broadcast_reaches_every_partition_of_a_two_node_cluster() {
    let (n0, n1) = two_node_cluster().await;
    let local0 = n0.engine.topology().local_partitions();
    let local1 = n1.engine.topology().local_partitions();
    assert!(
        !local0.is_empty() && !local1.is_empty(),
        "{local0:?} {local1:?}"
    );
    let owner = |p: u64| if local0.contains(&p) { &n0 } else { &n1 };
    let catcher = || {
        nanobpmn_engine_core::ProcessBuilder::new("await-go")
            .start_event("s")
            .signal_intermediate_catch_event("wait", "go")
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "e")
            .build()
            .expect("valid signal catch process")
    };
    let open_signal_subs = |p: u64| async move {
        owner(p)
            .engine_handle_for(p)
            .expect("local partition")
            // Only OPEN subscriptions: a correlated one is retained
            // until a later sweep prunes it, so a bare `len()` would race
            // that sweep.
            .with_low(|journal| {
                journal
                    .engine()
                    .signal_subscriptions()
                    .iter()
                    .filter(|s| s.state == nanobpmn_engine_core::MessageSubscriptionState::Open)
                    .count()
            })
            .await
    };
    // One waiting instance on every partition, on both nodes.
    let mut instances = Vec::new();
    for p in 0..4u64 {
        let handle = owner(p).engine_handle_for(p).expect("local partition");
        let def = catcher();
        let key = handle
            .with_low(move |journal| {
                journal
                    .apply_synced(Command::DeployProcess(def))
                    .expect("deploy");
                journal
                    .apply_synced(Command::create_instance("await-go"))
                    .expect("create")
                    .iter()
                    .find_map(|e| e.instance_key())
                    .expect("instance key")
            })
            .await;
        instances.push((p, key));
        assert_eq!(
            open_signal_subs(p).await,
            1,
            "partition {p} waits on the signal"
        );
    }

    let resp = n1
        .broadcast_signal_impl(&models::SignalBroadcastRequest {
            signal_name: "go".into(),
            variables: None,
            tenant_id: None,
        })
        .await
        .expect("broadcast returns");
    let apis::signal::BroadcastSignalResponse::Status200_TheSignalWasBroadcast(result) = resp
    else {
        panic!("expected a 200 broadcast, got {resp:?}");
    };
    assert!(result.signal_key.0.parse::<u64>().is_ok(), "{result:?}");

    for (p, _) in &instances {
        assert_eq!(
            open_signal_subs(*p).await,
            0,
            "the catch on partition {p} correlated"
        );
    }

    // The fan-out frame: node 1 hands node 0 a pre-minted key; node 0
    // reuses it and reports the partitions it applied.
    let link = n1.peers.link(0).await.expect("link to node 0");
    let res = link
        .broadcast_signal("other".into(), None, local0.clone(), None, Some(4242))
        .await
        .expect("fan-out reply");
    assert_eq!(res.status, 200, "{res:?}");
    let (key, applied) = parse_signal_fanout_reply(res.body.as_ref());
    assert_eq!(key, Some(4242), "{res:?}");
    assert_eq!(applied, local0);
    // A partition node 0 does not lead is not applied there.
    let res = link
        .broadcast_signal("other".into(), None, local1.clone(), None, Some(4242))
        .await
        .expect("fan-out reply");
    assert_eq!(
        parse_signal_fanout_reply(res.body.as_ref()),
        (None, Vec::new())
    );
}

/// #2205: `includeProcessInstances` on a definition suspend/resume changes
/// the instances on EVERY node's partitions, not just the gateway's. The
/// instances are spread over a two-node cluster; the suspension enters
/// through node 1 and the resumption through node 0, and each must reach
/// all of them.
#[tokio::test]
async fn definition_suspension_include_instances_spans_a_two_node_cluster() {
    use apis::process_definition::ResumeProcessDefinitionsResponse as Resume;
    use apis::process_definition::SuspendProcessDefinitionsResponse as Suspend;
    let (n0, n1) = two_node_cluster().await;
    n0.deploy_centralized(
        vec![("work.bpmn".into(), SERVICE_THEN_CATCH_BPMN.into())],
        "<default>".into(),
    )
    .await
    .expect("deploy");
    let create_body =
        models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
            models::ProcessInstanceCreationInstructionById::new("work-then-wait".to_string()),
        );
    let mut def_key = String::new();
    let mut instances = std::collections::BTreeSet::new();
    for _ in 0..8 {
        let created = match n0.create_process_instance_impl(&create_body).await {
                Ok(apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(r)) => r,
                other => panic!("expected 200 create, got {other:?}"),
            };
        def_key = created.process_definition_key.0.clone();
        instances.insert(created.process_instance_key.0.parse::<u64>().expect("key"));
    }
    let in_state = |state: ProcessInstanceState| {
        let mut keys = std::collections::BTreeSet::new();
        for node in [&n0, &n1] {
            for i in node.store.process_instances() {
                if i.state == state && instances.contains(&i.key) {
                    keys.insert(i.key);
                }
            }
        }
        keys
    };
    let (in_state, total) = (&in_state, instances.len());
    let wait_all = |state: ProcessInstanceState| async move {
        for _ in 0..1000 {
            if in_state(state).len() == total {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        false
    };
    assert!(
        wait_all(ProcessInstanceState::Active).await,
        "every instance is projected ACTIVE"
    );
    let on_node1 = n1
        .store
        .process_instances()
        .iter()
        .filter(|i| instances.contains(&i.key))
        .count();
    assert!(
        on_node1 > 0 && on_node1 < instances.len(),
        "instances span both nodes ({on_node1} of {} on node 1)",
        instances.len()
    );

    let mut by_key = models::ProcessDefinitionSuspensionInstructionByKey::new(
        models::ProcessDefinitionKey(def_key),
    );
    by_key.include_process_instances = Some(true);
    match n1
            .suspend_process_definitions_impl(
                &models::ProcessDefinitionSuspensionInstruction::ProcessDefinitionSuspensionInstructionByKey(by_key),
            )
            .await
            .unwrap()
        {
            Suspend::Status200_TheSuspensionRequestWasAccepted(r) => {
                assert!(matches!(r.batch_operation_key, types::Nullable::Present(_)));
            }
            other => panic!("expected 200 suspension, got {other:?}"),
        }
    assert!(
        wait_all(ProcessInstanceState::Suspended).await,
        "every instance, on both nodes, is suspended: {:?}",
        in_state(ProcessInstanceState::Suspended)
    );

    let mut by_id =
        models::ProcessDefinitionResumptionInstructionById::new("work-then-wait".to_string());
    by_id.include_process_instances = Some(true);
    match n0
            .resume_process_definitions_impl(
                &models::ProcessDefinitionResumptionInstruction::ProcessDefinitionResumptionInstructionById(by_id),
            )
            .await
            .unwrap()
        {
            Resume::Status200_TheResumptionRequestWasAccepted(r) => {
                assert!(matches!(r.batch_operation_key, types::Nullable::Present(_)));
            }
            other => panic!("expected 200 resumption, got {other:?}"),
        }
    assert!(
        wait_all(ProcessInstanceState::Active).await,
        "every instance, on both nodes, is resumed: {:?}",
        in_state(ProcessInstanceState::Active)
    );
}

/// #2205 review: `includeProcessInstances` fails closed. A peer that cannot
/// be asked during the preflight makes BOTH handlers answer 503 before the
/// definition changes (a later plain request still reports the change), and
/// a peer lost after the preflight fails the instance collection with 503,
/// which the handlers map to 503 before any batch operation is created.
#[tokio::test]
async fn definition_suspension_include_instances_fails_closed_on_unreachable_peer() {
    use apis::process_definition::ResumeProcessDefinitionsResponse as Resume;
    use apis::process_definition::SuspendProcessDefinitionsResponse as Suspend;
    let (n0, n1) = two_node_cluster().await;
    n0.deploy_centralized(
        vec![("work.bpmn".into(), SERVICE_THEN_CATCH_BPMN.into())],
        "<default>".into(),
    )
    .await
    .expect("deploy");
    let suspend = |include: bool| {
        let n1 = &n1;
        async move {
            let mut b = models::ProcessDefinitionSuspensionInstructionById::new(
                "work-then-wait".to_string(),
            );
            b.include_process_instances = Some(include);
            n1.suspend_process_definitions_impl(
                    &models::ProcessDefinitionSuspensionInstruction::ProcessDefinitionSuspensionInstructionById(b),
                )
                .await
                .unwrap()
        }
    };
    let resume = |include: bool| {
        let n1 = &n1;
        async move {
            let mut b = models::ProcessDefinitionResumptionInstructionById::new(
                "work-then-wait".to_string(),
            );
            b.include_process_instances = Some(include);
            n1.resume_process_definitions_impl(
                    &models::ProcessDefinitionResumptionInstruction::ProcessDefinitionResumptionInstructionById(b),
                )
                .await
                .unwrap()
        }
    };

    // Preflight failure on suspend: 503, definition untouched.
    n1.peers.fail_node(0).await;
    match suspend(true).await {
        Suspend::Status503_TheServiceIsCurrentlyUnavailable(_) => {}
        other => panic!("expected 503 suspension, got {other:?}"),
    }
    n1.peers.heal_node(0).await;
    let def_key = match suspend(false).await {
        Suspend::Status200_TheSuspensionRequestWasAccepted(r) => {
            assert_eq!(
                r.process_definitions[0].outcome, "SUSPENDED",
                "the failed includeProcessInstances request must not have suspended it"
            );
            assert!(matches!(r.batch_operation_key, types::Nullable::Null));
            r.process_definitions[0]
                .process_definition_key
                .0
                .parse::<u64>()
                .expect("key")
        }
        other => panic!("expected 200 suspension, got {other:?}"),
    };

    // Preflight failure on resume: 503, definition stays suspended.
    n1.peers.fail_node(0).await;
    match resume(true).await {
        Resume::Status503_TheServiceIsCurrentlyUnavailable(_) => {}
        other => panic!("expected 503 resumption, got {other:?}"),
    }
    n1.peers.heal_node(0).await;
    match resume(false).await {
        Resume::Status200_TheResumptionRequestWasAccepted(r) => assert_eq!(
            r.process_definitions[0].outcome, "RESUMED",
            "the failed includeProcessInstances request must not have resumed it"
        ),
        other => panic!("expected 200 resumption, got {other:?}"),
    }

    // A peer lost after the preflight fails the collection (no partial
    // item list, so no batch operation), for both directions.
    n1.peers.fail_node(0).await;
    let outcomes = [DefinitionSuspensionOutcome {
        process_definition_key: def_key,
        version: 1,
        changed: true,
    }];
    for from in [
        ProcessInstanceState::Active,
        ProcessInstanceState::Suspended,
    ] {
        match n1
            .definition_suspension_instance_items(&outcomes, from)
            .await
        {
            Err((503, _)) => {}
            other => panic!("expected a 503 collection failure, got {other:?}"),
        }
    }
    drop(n0);
}

/// #2168 review: a forwarded broadcast must never block the peer link or
/// wait on itself across nodes. Two non-Raft nodes each hold instances
/// whose signal catch advances to a message catch subscribed on the OTHER
/// node's partitions, and fan a broadcast out to each other at the same
/// time. Each peer's follow-up routing forwards back over the very link
/// whose reader serves the other broadcast: if the frame handler held the
/// reader while routing, the two would wait on each other until the route
/// deadline. Both must complete promptly, and an unrelated frame on the
/// same links must keep flowing meanwhile.
#[tokio::test]
async fn concurrent_cross_node_signal_fanouts_never_block_the_peer_link() {
    let (n0, n1) = two_node_cluster().await;
    let local0 = n0.engine.topology().local_partitions();
    let local1 = n1.engine.topology().local_partitions();
    let key_on = |ok: &dyn Fn(u64) -> bool| {
        (0..1024u32)
            .map(|i| format!("k-{i}"))
            .find(|k| ok(nanobpmn_engine_core::subscription_partition(k, 4)))
            .expect("a correlation key for the wanted partition")
    };
    let owner = |p: u64| if local0.contains(&p) { &n0 } else { &n1 };
    let mut instances = Vec::new();
    for p in 0..4u64 {
        // The message subscription lives on the other node's partitions.
        let remote = key_on(&|t| local0.contains(&p) != local0.contains(&t));
        let def = nanobpmn_engine_core::ProcessBuilder::new("go-then-msg")
            .start_event("s")
            .signal_intermediate_catch_event("wait", "go")
            .message_intermediate_catch_event("msg", "m", "k")
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "msg")
            .connect("msg", "e")
            .build()
            .expect("valid process");
        let handle = owner(p).engine_handle_for(p).expect("local partition");
        let key = handle
            .with_low(move |journal| {
                journal
                    .apply_synced(Command::DeployProcess(def))
                    .expect("deploy");
                let mut vars = std::collections::BTreeMap::new();
                vars.insert("k".to_string(), Value::Str(remote));
                journal
                    .apply_synced(Command::create_instance_with("go-then-msg", vars))
                    .expect("create")
                    .iter()
                    .find_map(|e| e.instance_key())
                    .expect("instance key")
            })
            .await;
        instances.push(key);
    }
    let link01 = n0.peers.link(1).await.expect("link to node 1");
    let link10 = n1.peers.link(0).await.expect("link to node 0");
    let budget = std::time::Duration::from_millis(1500);
    let started = std::time::Instant::now();
    let ping = |link: nano_server_raft::peer::PeerLink| async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        tokio::time::timeout(
            budget,
            link.get_by_key(crate::falcon::ReadKind::ProcessInstance, 1),
        )
        .await
    };
    let (a, b, ping0, ping1) = tokio::join!(
        tokio::time::timeout(
            budget,
            link01.broadcast_signal("go".into(), None, local1.clone(), None, Some(11))
        ),
        tokio::time::timeout(
            budget,
            link10.broadcast_signal("go".into(), None, local0.clone(), None, Some(12))
        ),
        ping(link01.clone()),
        ping(link10.clone()),
    );
    let a = a
        .expect("node 1 answers its broadcast promptly")
        .expect("reply");
    let b = b
        .expect("node 0 answers its broadcast promptly")
        .expect("reply");
    assert_eq!(a.status, 200, "{a:?}");
    assert_eq!(b.status, 200, "{b:?}");
    ping0
        .expect("unrelated frame to node 1 keeps flowing")
        .expect("reply");
    ping1
        .expect("unrelated frame to node 0 keeps flowing")
        .expect("reply");
    assert!(started.elapsed() < budget, "{:?}", started.elapsed());
    // Every follow-up message catch's routed open landed (Open) on the
    // other node's message partition.
    let mut opened = 0;
    for p in 0..4u64 {
        opened += owner(p)
            .engine_handle_for(p)
            .expect("local partition")
            .with_low(|journal| {
                journal
                    .engine()
                    .message_subscriptions()
                    .iter()
                    .filter(|s| s.state == nanobpmn_engine_core::MessageSubscriptionState::Open)
                    .count()
            })
            .await;
    }
    assert_eq!(opened, instances.len());
}

/// #1845: the publication gate is cluster-wide. A create answered EARLY by
/// node 0 (its routing pump stalled on a first, local target) still has
/// its second open — to a partition owned by node 1 — pending in node 0's
/// gate. A publish for that second key entering through node 1 must NOT
/// apply unmatched on node 1 (silently losing the message): it asks node 0
/// and fails retryably (503) past the deadline, and — with a longer
/// deadline — waits until the open is routed, then correlates.
#[tokio::test]
async fn publish_via_other_node_waits_for_a_pending_open_on_the_create_node() {
    let (n0, n1) = two_node_cluster().await;
    let local0 = n0.engine.topology().local_partitions();
    let local1 = n1.engine.topology().local_partitions();
    assert!(
        local0.len() >= 2,
        "node 0 owns several partitions: {local0:?}"
    );
    n0.deploy_centralized(
        vec![("await-two.bpmn".into(), PARALLEL_TWO_CATCH_BPMN.into())],
        "<default>".into(),
    )
    .await
    .expect("deploy");
    assert!(
        n0.create_answers_before_routing().await,
        "every peer serves the cluster gate, so creates answer early"
    );
    // Establish node 1's uplink to node 0 before the stall below: the
    // handshake is served by node 0's engine actors, one of which the
    // test parks. Links persist, so the probe later reuses it.
    assert!(
        n1.create_answers_before_routing().await,
        "node 1 sees node 0 serve the cluster gate"
    );

    let create_partition = local0[0];
    let create_engine = n0
        .engine_handle_for(create_partition)
        .expect("the create partition is local to node 0");
    // keyB -> another node-0 partition (stalled, routed FIRST: the pump
    // pops from the back); keyA -> a node-1 partition (healthy, queued
    // behind the stall in node 0's serial pump).
    let key_on = |prefix: &str, ok: &dyn Fn(u64) -> bool| {
        (0..1024u32)
            .map(|i| format!("{prefix}-{i}"))
            .find(|k| ok(nanobpmn_engine_core::subscription_partition(k, 4)))
            .expect("a correlation key for the wanted partition")
    };
    let key_b = key_on("stall", &|t| t != create_partition && local0.contains(&t));
    let key_a = key_on("remote", &|t| local1.contains(&t));
    let stalled = n0
        .engine_handle_for(nanobpmn_engine_core::subscription_partition(&key_b, 4))
        .expect("the stalled target is local to node 0");
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
    let barrier = tokio::spawn(async move {
        stalled
            .with_low(move |_journal| {
                let _ = parked_tx.send(());
                release_rx.blocking_recv().ok();
            })
            .await;
    });
    parked_rx
        .await
        .expect("the barrier holds the stalled actor");

    let mut variables = std::collections::BTreeMap::new();
    variables.insert("keyA".to_string(), Value::Str(key_a.clone()));
    variables.insert("keyB".to_string(), Value::Str(key_b.clone()));
    let accounting = CreateAccounting::enter(&n0, 0);
    let rx = n0.submit_create_detached_on(
        accounting,
        create_engine,
        move |engine| {
            let (process_id, sel_key, sel_ver) = resolve_create_selector(
                engine.state(),
                Some("await-two-messages".into()),
                None,
                None,
            )?;
            apply_create_instance_direct(
                engine,
                Command::create_instance_versioned(
                    process_id.clone(),
                    variables,
                    Vec::new(),
                    None,
                    sel_key,
                    sel_ver,
                ),
                &process_id,
                None,
            )
            .map_err(|e| (500, e.to_string()))
        },
        None,
    );
    let created = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
        .await
        .expect("the create answers at commit despite the stall")
        .expect("the detached owner is alive")
        .expect("the create applied");
    assert!(n0.publication_gate.is_pending("msg-a", &key_a));
    assert!(
        !n1.publication_gate.is_pending("msg-a", &key_a),
        "node 1's own gate never saw the open"
    );

    let set_deadline = |server: &ServerImpl, ms: u64| {
        *server
            .publication_gate_deadline_override
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(std::time::Duration::from_millis(ms));
    };
    // Past the deadline: retryable, never an unmatched apply on node 1.
    set_deadline(&n0, 80);
    set_deadline(&n1, 80);
    let timed_out = n1
        .correlate_message_cluster("msg-a".into(), key_a.clone(), None, None, None)
        .await;
    assert!(
        matches!(timed_out, Err(CorrelateError::SubscriptionOpenPending)),
        "a publish via node 1 must see node 0's pending open, got {timed_out:?}"
    );

    // Within the deadline: the publish waits for node 0's open, then
    // correlates the instance.
    set_deadline(&n0, 10_000);
    set_deadline(&n1, 10_000);
    let publisher = {
        let n1 = n1.clone();
        let key_a = key_a.clone();
        tokio::spawn(async move {
            n1.correlate_message_cluster("msg-a".into(), key_a, None, None, None)
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert!(
        !publisher.is_finished(),
        "the publish via node 1 waits for node 0's pending open"
    );
    release_tx.send(()).expect("the barrier is parked");
    barrier.await.expect("the barrier completes");
    let (_key, correlated) = tokio::time::timeout(std::time::Duration::from_secs(10), publisher)
        .await
        .expect("the publish proceeds once the open is routed")
        .expect("the publisher task")
        .expect("the publish applies");
    assert_eq!(correlated, Some(created.instance_key));
    assert!(!n0.publication_gate.is_pending("msg-a", &key_a));
}

/// #1845 (fail closed): once node 1 has seen node 0 serve the cluster
/// gate, a publish entering through node 1 cannot ask node 0's gate when
/// node 0 becomes unreachable, so it cannot know whether node 0
/// holds an early-answered pending open whose target partition node 1 can
/// still reach. The gate must fail closed (`TimedOut`, retryable), never
/// report `Clear` and let the publish overtake the open.
#[tokio::test]
async fn unreachable_peer_fails_the_cluster_gate_closed() {
    let (n0, n1) = two_node_cluster().await;
    // Node 1 has never connected to node 0 (no prewarmed link), yet node
    // 0 may already have answered a create early after dialing node 1:
    // an unknown peer must fail closed too.
    n1.peers.fail_node(0).await;
    assert_eq!(
        n1.cluster_publication_gate_wait("msg-a", "k").await,
        crate::publication_gate::GateWait::TimedOut,
        "a peer whose gate capability is unknown must fail the gate closed"
    );
    n1.peers.heal_node(0).await;
    assert!(
        n1.create_answers_before_routing().await,
        "node 1 sees node 0 serve the cluster gate"
    );
    assert_eq!(
        n1.cluster_publication_gate_wait("msg-a", "k").await,
        crate::publication_gate::GateWait::Clear,
        "a reachable, idle peer leaves the gate clear"
    );
    n1.peers.fail_node(0).await;
    assert_eq!(
        n1.cluster_publication_gate_wait("msg-a", "k").await,
        crate::publication_gate::GateWait::TimedOut,
        "an unreachable peer must fail the gate closed"
    );
    let refused = n1
        .correlate_message_cluster("msg-a".into(), "k".into(), None, None, None)
        .await;
    assert!(
        matches!(refused, Err(CorrelateError::SubscriptionOpenPending)),
        "the publish must be rejected retryably, got {refused:?}"
    );
    drop(n0);
}

/// #1845 review: under Raft the gate never probes peers (creates route
/// before answering), so losing a member cannot become a cluster-wide
/// publish outage; without Raft, peers are probed only when present.
#[test]
fn cluster_gate_probes_peers_only_without_raft() {
    assert!(!super::cluster_gate_probes_peers(true, true));
    assert!(!super::cluster_gate_probes_peers(true, false));
    assert!(super::cluster_gate_probes_peers(false, true));
    assert!(!super::cluster_gate_probes_peers(false, false));
}

/// A standalone `DecisionEvaluated` with evaluation key `eval` (#2478).
fn standalone_evaluation(eval: u64) -> Event {
    Event::DecisionEvaluated {
        instance_key: 0,
        element_instance_key: 0,
        element_id: String::new(),
        decision_key: 9_000,
        decision_id: "d".to_string(),
        decision_output: nanobpmn_engine_core::Value::Int(1),
        evaluated_decisions: vec![nanobpmn_engine_core::dmn::EvaluatedDecision {
            decision_id: "d".to_string(),
            decision_name: "D".to_string(),
            decision_type: nanobpmn_engine_core::dmn::DecisionType::DecisionTable,
            decision_output: nanobpmn_engine_core::Value::Int(1),
            evaluated_inputs: Vec::new(),
            matched_rules: Vec::new(),
            decision_key: 9_000,
            decision_version: 1,
        }],
        evaluated_at: 1,
        decision_evaluation_key: eval,
        failure: None,
        decision_requirements_key: 77,
        decision_requirements_id: "drg".to_string(),
    }
}

/// #2478 (1): a decision evaluation whose owning partition is led by another
/// node is deleted on that leader (the `DeleteDecisionInstance` forward
/// frame), the way process-instance history deletion forwards — not
/// proposed on the gateway's engine. Node 0's read model holds a replica of
/// the rows (a follower's view); the deletion lands on node 1, the owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decision_instance_deletion_forwards_to_the_owning_leader() {
    let (n0, n1) = two_node_cluster().await;
    let p = n1.engine.topology().local_partitions()[0];
    let eval = nanobpmn_engine_core::compose_key(p, 4_242);
    let evaluated = standalone_evaluation(eval);
    n0.store.shards()[0]
        .1
        .export(&[&evaluated])
        .expect("replica rows");
    n1.store
        .shard_for_partition(p)
        .expect("owner shard")
        .export(&[&evaluated])
        .expect("owner rows");
    n0.delete_decision_instance_core(eval, None)
        .await
        .expect("the deletion is forwarded to the owning leader");
    let mut deleted = false;
    for _ in 0..2_000 {
        if n1
            .store
            .decision_instances_by_evaluation_key(eval)
            .is_empty()
        {
            deleted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(deleted, "the owner projects the forwarded deletion");
}

/// #2478 (1): a leader that cannot decode the forward frame (rolling
/// upgrade) fails the deletion with a retryable 503 instead of receiving it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decision_instance_deletion_forward_requires_the_feature() {
    let (n0, n1) = two_node_cluster().await;
    n1.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .push(nano_falcon_protocol::cluster_join::FEATURE_DECISION_INSTANCE_DELETION_FORWARD);
    let p = n1.engine.topology().local_partitions()[0];
    let eval = nanobpmn_engine_core::compose_key(p, 4_243);
    n0.store.shards()[0]
        .1
        .export(&[&standalone_evaluation(eval)])
        .expect("replica rows");
    let err = n0
        .delete_decision_instance_core(eval, None)
        .await
        .expect_err("an older leader must not receive the frame");
    assert_eq!(err.0, 503, "{err:?}");
}

/// #2478 (3): the read-model barrier behind the DRD `deleteHistory`
/// enumeration runs the owned-partition Raft fence before the local
/// projection fence (which only drains locally journaled events, so a
/// follower would pass it before the replicated deletion is applied). A
/// failing fence fails the barrier 503; a Raft-replicated node whose group
/// cannot confirm a leader-applied position fails the real fence closed.
#[tokio::test]
async fn decision_history_barrier_is_raft_fenced() {
    let mut server =
        build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    let err = server
        .raft_fenced_read_model_projection(async {
            Err((503, "partition 0 lags its leader".to_string()))
        })
        .await
        .expect_err("a lagging replica must fail the barrier");
    assert_eq!(err.0, 503, "{err:?}");
    server
        .raft_fenced_read_model_projection(
            server.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT),
        )
        .await
        .expect("a non-Raft node applies synchronously");
    server.raft_configured = true;
    let err = server
        .raft_fenced_read_model_projection(
            server.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT),
        )
        .await
        .expect_err("an unconfirmed Raft replica must fail the barrier");
    assert_eq!(err.0, 503, "{err:?}");
}

/// #2478 review: a gateway that does not host the evaluation's partition
/// holds none of its rows (only the static owner projects them). The
/// deletion must still reach the owner — which resolves the instance from
/// its own read model — instead of answering a false 404. No rows are
/// injected into the gateway.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decision_instance_deletion_without_local_rows_forwards_to_the_owner() {
    let (n0, n1) = two_node_cluster().await;
    let p = n1.engine.topology().local_partitions()[0];
    let eval = nanobpmn_engine_core::compose_key(p, 4_244);
    n1.store
        .shard_for_partition(p)
        .expect("owner shard")
        .export(&[&standalone_evaluation(eval)])
        .expect("owner rows");
    assert!(
        n0.store
            .decision_instances_by_evaluation_key(eval)
            .is_empty(),
        "precondition: the gateway holds no row"
    );
    n0.delete_decision_instance_core(eval, None)
        .await
        .expect("the deletion is forwarded to the owner");
    let mut deleted = false;
    for _ in 0..2_000 {
        if n1
            .store
            .decision_instances_by_evaluation_key(eval)
            .is_empty()
        {
            deleted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(deleted, "the owner projects the forwarded deletion");
    let unknown = nanobpmn_engine_core::compose_key(p, 4_245);
    let err = n0
        .delete_decision_instance_core(unknown, None)
        .await
        .expect_err("an evaluation the owner does not know is not found");
    assert_eq!(err.0, 404, "{err:?}");
}

/// A real legacy (pre-#1292) archived row: its evaluation key IS its root
/// decision-definition key `legacy` (the alias a filtered batch listing
/// deliberately never selects), owned by process instance `instance`.
fn legacy_evaluation_row(legacy: u64, instance: u64) -> Event {
    match standalone_evaluation(legacy) {
        Event::DecisionEvaluated {
            decision_id,
            decision_output,
            evaluated_decisions,
            evaluated_at,
            decision_evaluation_key,
            failure,
            decision_requirements_key,
            decision_requirements_id,
            ..
        } => Event::DecisionEvaluated {
            instance_key: instance,
            element_instance_key: instance + 1,
            element_id: "brt".to_string(),
            decision_key: legacy,
            decision_id,
            decision_output,
            evaluated_decisions,
            evaluated_at,
            decision_evaluation_key,
            failure,
            decision_requirements_key,
            decision_requirements_id,
        },
        other => other,
    }
}

/// #3140 review: an OLDER peer ignores `no_fan_out` and, on a miss, routes
/// the by-key probe back to the key's owner WITHOUT the marker. An inbound
/// by-key frame must therefore be resolved locally only, marker or not —
/// else the owner fans out again and the probes recurse until they time out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_by_key_decision_deletion_never_fans_out_without_the_marker() {
    let (n0, n1) = two_node_cluster().await;
    let p0 = n0.engine.topology().local_partitions()[0];
    let p1 = n1.engine.topology().local_partitions()[0];
    let legacy = nanobpmn_engine_core::compose_key(p0, 4_700);
    let instance = nanobpmn_engine_core::compose_key(p1, 4_701);
    n1.store
        .shard_for_partition(p1)
        .expect("holder shard")
        .export(&[&legacy_evaluation_row(legacy, instance)])
        .expect("holder rows");
    let n0_id = n1.engine.peer_nodes()[0];
    let link = n1.peer_link(n0_id).await.expect("link to node 0");
    // The frame an older peer sends: by key, no `no_fan_out` marker.
    let reply = link
        .delete_decision_instance(legacy.to_string(), String::new(), None, false)
        .await
        .expect("node 0 answers");
    assert_eq!(reply.status, 404, "an inbound by-key miss must not fan out");
    assert!(
        !n1.store
            .decision_instances_by_evaluation_key(legacy)
            .is_empty(),
        "no recursive fan-out reached the holder"
    );
}

/// #3140 review: a by-key miss is authoritative only behind the read fence.
/// A node whose owned partitions cannot prove a leader-applied, projected
/// position (committed history may still be unprojected) answers 503 —
/// locally and to a peer's discovery probe — never a 404 that would let a
/// peer's success report a 204 while this node's history survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_key_decision_miss_is_fenced_before_answering_not_found() {
    let (n0, n1) = two_node_cluster().await;
    let p0 = n0.engine.topology().local_partitions()[0];
    let unknown = nanobpmn_engine_core::compose_key(p0, 4_900);
    n1.owned_partitions_raft_fence_fault
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let err = n1
        .delete_decision_instance_resolving(unknown, None, false)
        .await
        .expect_err("an unfenced local miss is not authoritative");
    assert_eq!(err.0, 503, "{err:?}");
    let err = n0
        .delete_decision_instance_core(unknown, None)
        .await
        .expect_err("a lagging peer's miss must not read as not found");
    assert_eq!(err.0, 503, "{err:?}");
    n1.owned_partitions_raft_fence_fault
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let err = n0
        .delete_decision_instance_core(unknown, None)
        .await
        .expect_err("fenced misses everywhere are not found");
    assert_eq!(err.0, 404, "{err:?}");
}

/// #3140 review: a nonempty lookup can be a partial owner set (one instance
/// of a legacy key projected, another committed but unprojected), so a hit is
/// fenced too: an unfenceable node answers 503, never a partial deletion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_key_decision_hit_is_fenced_before_collecting_owners() {
    let (_n0, n1) = two_node_cluster().await;
    let p1 = n1.engine.topology().local_partitions()[0];
    let legacy = nanobpmn_engine_core::compose_key(p1, 4_950);
    let instance = nanobpmn_engine_core::compose_key(p1, 4_951);
    let row = legacy_evaluation_row(legacy, instance);
    n1.store
        .shard_for_partition(p1)
        .expect("holder shard")
        .export(&[&row])
        .expect("holder rows");
    n1.owned_partitions_raft_fence_fault
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let err = n1
        .delete_decision_instance_resolving(legacy, None, false)
        .await
        .expect_err("an unfenced hit may be a partial owner set");
    assert_eq!(err.0, 503, "{err:?}");
    assert!(
        !n1.store
            .decision_instances_by_evaluation_key(legacy)
            .is_empty(),
        "nothing is deleted from an unfenced lookup"
    );
}

/// #3140 review: an older peer answers a by-key miss without the read
/// fence, so discovery must not trust its 404: 503 instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_key_decision_discovery_requires_fenced_peers() {
    let (n0, n1) = two_node_cluster().await;
    n1.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .push(nano_falcon_protocol::cluster_join::FEATURE_FENCED_DECISION_KEY_RESOLUTION);
    let p0 = n0.engine.topology().local_partitions()[0];
    let unknown = nanobpmn_engine_core::compose_key(p0, 4_901);
    let err = n0
        .delete_decision_instance_core(unknown, None)
        .await
        .expect_err("an unfenced peer must not be probed");
    assert_eq!(err.0, 503, "{err:?}");
}

/// #3140: a legacy (pre-#1292) archived evaluation key is a root
/// decision-definition key minted on the DEPLOYMENT partition, not on the
/// evaluation's instance partition. A gateway holding no row must not route
/// it by the key's partition alone (that is the gateway itself here, so it
/// used to answer a false 404 while the archive lives on the peer): it
/// discovers the holders cluster-wide and deletes there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rowless_gateway_deletes_a_legacy_archived_evaluation_on_its_holder() {
    let (n0, n1) = two_node_cluster().await;
    let p0 = n0.engine.topology().local_partitions()[0];
    let p1 = n1.engine.topology().local_partitions()[0];
    // Minted on the gateway's own (deployment) partition ...
    let legacy = nanobpmn_engine_core::compose_key(p0, 4_600);
    assert_eq!(n0.read_route(legacy), None, "precondition: routes locally");
    // ... but archived under an instance on the peer's partition.
    let instance = nanobpmn_engine_core::compose_key(p1, 4_601);
    let row = legacy_evaluation_row(legacy, instance);
    n1.store
        .shard_for_partition(p1)
        .expect("holder shard")
        .export(&[&row])
        .expect("holder rows");
    assert!(
        n0.store
            .decision_instances_by_evaluation_key(legacy)
            .is_empty(),
        "precondition: the gateway holds no row"
    );
    // A forwarded (no-fan-out) frame on a node without rows is a plain 404,
    // never another fan-out: no peer ping-pong.
    let err = n0
        .delete_decision_instance_resolving(legacy, None, false)
        .await
        .expect_err("a no-fan-out miss is not found");
    assert_eq!(err.0, 404, "{err:?}");
    n0.delete_decision_instance_core(legacy, None)
        .await
        .expect("the legacy archived evaluation is deleted on its holder");
    let mut deleted = false;
    for _ in 0..2_000 {
        if n1
            .store
            .decision_instances_by_evaluation_key(legacy)
            .is_empty()
        {
            deleted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(deleted, "the holder's archived history survived");
    // Unknown everywhere: the cluster-wide discovery terminates with 404 from
    // either gateway.
    for gateway in [&n0, &n1] {
        let unknown = nanobpmn_engine_core::compose_key(p0, 4_602);
        let err = gateway
            .delete_decision_instance_core(unknown, None)
            .await
            .expect_err("an evaluation no node holds is not found");
        assert_eq!(err.0, 404, "{err:?}");
    }
}

/// #3140 review: a legacy definition-keyed evaluation key can be held by
/// SEVERAL nodes. A rowless gateway whose routed forward succeeds on one
/// holder must keep discovering, else another holder's history survives a
/// 204 (retractions are scoped to each owning instance).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rowless_gateway_deletes_a_legacy_key_on_every_holder_after_routed_success() {
    let nodes = n_node_cluster(3).await;
    let (n0, n1, n2) = (&nodes[0], &nodes[1], &nodes[2]);
    let p1 = n1.engine.topology().local_partitions()[0];
    let p2 = n2.engine.topology().local_partitions()[0];
    // Minted on n1's partition, so the gateway routes it to n1 ...
    let legacy = nanobpmn_engine_core::compose_key(p1, 4_800);
    assert!(
        n0.read_route(legacy).is_some(),
        "precondition: routed to a peer"
    );
    // ... which holds one evaluation, while n2 holds another under the key.
    for (node, partition, local) in [(n1, p1, 4_801), (n2, p2, 4_802)] {
        let instance = nanobpmn_engine_core::compose_key(partition, local);
        node.store
            .shard_for_partition(partition)
            .expect("holder shard")
            .export(&[&legacy_evaluation_row(legacy, instance)])
            .expect("holder rows");
    }
    n0.delete_decision_instance_core(legacy, None)
        .await
        .expect("the legacy key is deleted");
    let mut deleted = false;
    for _ in 0..2_000 {
        if n1
            .store
            .decision_instances_by_evaluation_key(legacy)
            .is_empty()
            && n2
                .store
                .decision_instances_by_evaluation_key(legacy)
                .is_empty()
        {
            deleted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(
        deleted,
        "a second holder's history survived a routed success"
    );
}

/// #2478 review: legacy archived evaluations on two nodes can share one
/// definition-keyed evaluation key. The batch collapses them to one item, so
/// the item step must delete the key on EVERY node that listed it — a gateway
/// holding its own row must not stop at its local owners while the peer's
/// history survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decision_history_item_deletes_a_shared_key_on_every_holder() {
    let (n0, n1) = two_node_cluster().await;
    let p0 = n0.engine.topology().local_partitions()[0];
    let p1 = n1.engine.topology().local_partitions()[0];
    let shared = 9_000;
    let owned_by = |instance_key: u64| match standalone_evaluation(shared) {
        Event::DecisionEvaluated {
            element_instance_key: _,
            element_id: _,
            instance_key: _,
            decision_key,
            decision_id,
            decision_output,
            evaluated_decisions,
            evaluated_at,
            decision_evaluation_key,
            failure,
            decision_requirements_key,
            decision_requirements_id,
        } => Event::DecisionEvaluated {
            instance_key,
            element_instance_key: instance_key + 1,
            element_id: "brt".to_string(),
            decision_key,
            decision_id,
            decision_output,
            evaluated_decisions,
            evaluated_at,
            decision_evaluation_key,
            failure,
            decision_requirements_key,
            decision_requirements_id,
        },
        other => other,
    };
    n0.store
        .shard_for_partition(p0)
        .expect("n0 shard")
        .export(&[&owned_by(nanobpmn_engine_core::compose_key(p0, 4_400))])
        .expect("n0 rows");
    n1.store
        .shard_for_partition(p1)
        .expect("n1 shard")
        .export(&[&owned_by(nanobpmn_engine_core::compose_key(p1, 4_401))])
        .expect("n1 rows");
    let holders = n0
        .cluster_decision_requirements_history_holders(77)
        .await
        .expect("cluster-wide collection");
    let owners = holders.get(&shared).cloned().unwrap_or_default();
    assert_eq!(
        owners.len(),
        2,
        "both nodes hold the shared key: {holders:?}"
    );
    n0.delete_decision_history_item(shared, &owners, None)
        .await
        .expect("the shared key is deleted on every holder");
    let mut deleted = false;
    for _ in 0..2_000 {
        if n0
            .store
            .decision_instances_by_evaluation_key(shared)
            .is_empty()
            && n1
                .store
                .decision_instances_by_evaluation_key(shared)
                .is_empty()
        {
            deleted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(deleted, "a holder's history survived the batch item");
}

/// #2478 review: evaluations of one DRD on two nodes are BOTH in the
/// `deleteHistory` batch, whichever node gathers it — the peer's rows reach
/// the batch through `ListDecisionRequirementsEvaluations`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decision_requirements_history_collection_spans_every_node() {
    let (n0, n1) = two_node_cluster().await;
    let p0 = n0.engine.topology().local_partitions()[0];
    let p1 = n1.engine.topology().local_partitions()[0];
    let e0 = nanobpmn_engine_core::compose_key(p0, 4_300);
    let e1 = nanobpmn_engine_core::compose_key(p1, 4_301);
    n0.store
        .shard_for_partition(p0)
        .expect("n0 shard")
        .export(&[&standalone_evaluation(e0)])
        .expect("n0 rows");
    n1.store
        .shard_for_partition(p1)
        .expect("n1 shard")
        .export(&[&standalone_evaluation(e1)])
        .expect("n1 rows");
    let expected: std::collections::BTreeSet<u64> = [e0, e1].into_iter().collect();
    for gateway in [&n0, &n1] {
        let holders = gateway
            .cluster_decision_requirements_history_holders(77)
            .await
            .expect("cluster-wide collection");
        let collected: std::collections::BTreeSet<u64> = holders.keys().copied().collect();
        assert_eq!(collected, expected, "the peer's evaluations are included");
        let items = decision_history_batch_items(&holders);
        assert_eq!(
            items.iter().map(|i| i.item_key).collect::<Vec<_>>(),
            expected.iter().copied().collect::<Vec<_>>()
        );
    }
}

/// #2478 review: a peer that cannot list its decision history (an older
/// binary during a rolling upgrade) fails the collection closed (503).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decision_requirements_history_collection_rejects_an_older_peer() {
    let (n0, n1) = two_node_cluster().await;
    n1.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .push(nano_falcon_protocol::cluster_join::FEATURE_DECISION_REQUIREMENTS_HISTORY_LISTING);
    let err = n0
        .cluster_decision_requirements_history_holders(77)
        .await
        .expect_err("an older peer must fail the collection");
    assert_eq!(err.0, 503, "{err:?}");
}

/// #2478 review: an unreachable peer, or a lagging local owner, fails the
/// decision history collection closed instead of returning a partial set.
#[tokio::test]
async fn decision_requirements_history_collection_fails_closed() {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 2,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let server = build_server_in_memory(journals, topology);
    let err = server
        .cluster_decision_requirements_history_holders(77)
        .await
        .expect_err("an unreachable peer must fail the collection");
    assert_eq!(err.0, 503, "{err:?}");
    let err = server
        .local_decision_requirements_history_keys_with(77, async {
            Err((503, "partition 0 lags its leader".to_string()))
        })
        .await
        .expect_err("a lagging owner must fail the listing");
    assert_eq!(err.0, 503, "{err:?}");
}

/// #2478 review: a DRD `deleteHistory` item whose enumerated holders all
/// answer 404 (a sibling item — e.g. the modern key of a legacy archive
/// alias — already retracted the rows) is cleaned up, not FAILED.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decision_history_item_already_deleted_by_a_sibling_is_success() {
    let (n0, _n1) = two_node_cluster().await;
    let p0 = n0.engine.topology().local_partitions()[0];
    let gone = nanobpmn_engine_core::compose_key(p0, 4_500);
    let holders: std::collections::BTreeSet<Option<u32>> = [None].into_iter().collect();
    n0.delete_decision_history_item(gone, &holders, None)
        .await
        .expect("an enumerated key whose rows a sibling deletion removed is success");
}

/// #3127: a decision history batch item with no recorded holder whose rows
/// are already gone (canonical and legacy copies both retracted by a sibling
/// item) is success, not FAILED.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decision_history_item_without_holders_already_deleted_is_success() {
    let (n0, _n1) = two_node_cluster().await;
    let p0 = n0.engine.topology().local_partitions()[0];
    let gone = nanobpmn_engine_core::compose_key(p0, 4_501);
    n0.delete_decision_history_item(gone, &std::collections::BTreeSet::new(), None)
        .await
        .expect("an enumerated key whose rows are already deleted is success");
}

/// #3127: a process-instance history batch item whose history is already
/// deleted counts as success (Zeebe batch-delete semantics).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn process_history_item_already_deleted_is_success() {
    let (n0, _n1) = two_node_cluster().await;
    let p0 = n0.engine.topology().local_partitions()[0];
    let gone = nanobpmn_engine_core::compose_key(p0, 4_502);
    n0.delete_history_batch_item(gone, None)
        .await
        .expect("already-deleted process history is success for a batch item");
}
