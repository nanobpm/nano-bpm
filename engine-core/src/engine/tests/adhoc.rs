//! `adhoc` engine tests (slice 7 of #1201), extracted verbatim.
use super::*;

/// Issue #1170 — regression guard, ad-hoc (JOB_WORKER) multi-instance child.
///
/// Each MI child is a JOB_WORKER `adHocSubProcess`: it mints an agent job and
/// registers its own ad-hoc runtime record, into which the agent can activate
/// tools. The interrupting boundary on the body must tear down every child's
/// ad-hoc scope (its agent job, activated tools and their inner instances),
/// clear both the ad-hoc records and the body record, and route the boundary
/// flow once.
#[test]
fn interrupting_boundary_on_a_multi_instance_adhoc_tears_down_every_container() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="Host">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="probe-agent" />
              <zeebe:adHoc outputCollection="r" outputElement="=toolCallResult" />
            </bpmn:extensionElements>
            <bpmn:multiInstanceLoopCharacteristics>
              <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" />
            </bpmn:multiInstanceLoopCharacteristics>
            <bpmn:userTask id="InnerTask">
              <bpmn:extensionElements>
                <zeebe:userTask />
              </bpmn:extensionElements>
            </bpmn:userTask>
          </bpmn:adHocSubProcess>
          <bpmn:boundaryEvent id="Bnd" attachedToRef="Host">
            <bpmn:messageEventDefinition messageRef="M" />
          </bpmn:boundaryEvent>
          <bpmn:endEvent id="EndNormal" />
          <bpmn:endEvent id="EndInterrupted" />
          <bpmn:sequenceFlow id="F1" sourceRef="s" targetRef="Host" />
          <bpmn:sequenceFlow id="F2" sourceRef="Host" targetRef="EndNormal" />
          <bpmn:sequenceFlow id="F3" sourceRef="Bnd" targetRef="EndInterrupted" />
        </bpmn:process>
        <bpmn:message id="M" name="probe-cancel">
          <bpmn:extensionElements>
            <zeebe:subscription correlationKey="=customerId" />
          </bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[
                ("customerId", Value::Str("C1".into())),
                ("items", Value::List(vec![Value::Int(1), Value::Int(2)])),
            ]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // Each MI child is its own ad-hoc container with its own agent job.
    let agents = engine.activate_jobs("probe-agent", "W", 10, 1_000, 0);
    assert_eq!(
        agents.len(),
        2,
        "each MI ad-hoc child minted its own agent job"
    );
    assert_eq!(engine.instance(inst).unwrap().multi_instances.len(), 1);
    // One container activates an inner user-task tool into its own scope.
    let container = agents[0].element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agents[0].key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("InnerTask")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        1,
        "the tool is active in its container before the boundary fires"
    );
    assert!(!engine.is_completed(inst));

    // The cancel message fires the interrupting boundary on the whole loop.
    let fired = engine.correlate_message("probe-cancel", "C1", BTreeMap::new(), 0);
    assert_eq!(
        fired
            .iter()
            .filter(|e| matches!(
                e,
                Event::SequenceFlowTaken { from, to, .. } if from == "Bnd" && to == "EndInterrupted"
            ))
            .count(),
        1,
        "the boundary flow is taken exactly once"
    );
    assert!(
        engine.is_completed(inst),
        "the instance reaches EndInterrupted and completes (#1170)"
    );
    assert!(
        engine.instance(inst).is_none()
            || engine.instance(inst).unwrap().multi_instances.is_empty(),
        "the multi-instance runtime record is cleared (no stale active set)"
    );
    assert!(
        engine.instance(inst).is_none()
            || engine.instance(inst).unwrap().adhoc_instances.is_empty(),
        "every ad-hoc container record was cleared on cancel"
    );
    assert!(
        engine
            .state()
            .user_tasks
            .values()
            .all(|t| t.element_id != "InnerTask" || t.state != state::UserTaskState::Created),
        "the activated tool's open user task was cancelled, not left Created"
    );
}

/// Issue #1170 regression — an EARLY multi-instance completion (a satisfied
/// completion condition, not an interrupting boundary) must tear down a still-
/// active AD-HOC container child container-aware, exactly like the boundary
/// path. `complete_multi_instance_body` cancels the remaining active children
/// via `cancel_mi_child_events`, which is LEAF-only: for a JOB_WORKER ad-hoc MI
/// child it would cancel the agent job but orphan the child's activated tool
/// (its open user task / tool jobs) and leave the ad-hoc runtime record behind
/// with no `AdHocCompleted`. Assert the cancelled container emits
/// `AdHocCompleted { cancelled: true }`, its activated tool's user task is
/// cancelled (not left `Created`), and no ad-hoc record leaks.
#[test]
fn early_multi_instance_completion_tears_down_an_active_adhoc_tool_child() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="Host">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="probe-agent" />
              <zeebe:adHoc outputCollection="r" outputElement="=toolCallResult" />
            </bpmn:extensionElements>
            <bpmn:multiInstanceLoopCharacteristics>
              <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" />
              <bpmn:completionCondition>=true</bpmn:completionCondition>
            </bpmn:multiInstanceLoopCharacteristics>
            <bpmn:userTask id="InnerTask">
              <bpmn:extensionElements>
                <zeebe:userTask />
              </bpmn:extensionElements>
            </bpmn:userTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="Host" />
          <bpmn:sequenceFlow id="f2" sourceRef="Host" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // Each MI child is its own ad-hoc container with its own agent job.
    let agents = engine.activate_jobs("probe-agent", "W", 10, 1_000, 0);
    assert_eq!(
        agents.len(),
        2,
        "each MI ad-hoc child minted its own agent job"
    );
    // Container A activates an inner user-task tool into its own scope; it is now
    // an active tool the leaf cancel path would orphan.
    let container_a = agents[0].element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agents[0].key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("InnerTask")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container_a)
            .unwrap()
            .active
            .len(),
        1,
        "container A holds an active tool before the early completion"
    );

    // Container B finishes its agent turn with no tools -> it completes, which
    // completes MI child B and satisfies the completion condition (`=true`),
    // triggering the early cancel of the still-active container A.
    let fired = engine
        .apply_command(Command::complete_job_with_result(
            agents[1].key,
            BTreeMap::new(),
            crate::model::AdHocJobResult::default(),
        ))
        .unwrap();
    assert!(
        fired.iter().any(|e| matches!(
            e,
            Event::AdHocCompleted { container_key, cancelled: true, .. } if *container_key == container_a
        )),
        "the early-cancelled ad-hoc container emits AdHocCompleted{{cancelled:true}}, not a leaked record"
    );
    assert!(
        engine.is_completed(inst),
        "the loop completes early and the instance drains"
    );
    assert!(
        engine.instance(inst).is_none()
            || (engine.instance(inst).unwrap().multi_instances.is_empty()
                && engine.instance(inst).unwrap().adhoc_instances.is_empty()),
        "no stale multi-instance or ad-hoc runtime records remain after early completion"
    );
    assert!(
        engine
            .state()
            .user_tasks
            .values()
            .all(|t| t.element_id != "InnerTask" || t.state != state::UserTaskState::Created),
        "container A's activated tool user task was cancelled, not left Created"
    );
}

/// Issue #1170 regression — the NORMAL completion of a multi-instance JOB_WORKER
/// ad-hoc container must drain the loop, and each child must seed its own
/// `outputCollection`. This PR taught `run_mi_child_behaviour` to register an
/// ad-hoc runtime record per loop item; without a matching completion route the
/// container's agent turn completes via `complete_adhoc_container`, which takes
/// the outgoing flow and never emits `MultiInstanceChildCompleted` — hanging the
/// loop. It also never seeded the child's `outputCollection`, so tool results
/// would be silently dropped. Assert the seed reaches the tool job and the loop
/// drains to completion.
#[test]
fn multi_instance_adhoc_child_completes_normally_and_seeds_its_output_collection() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="Host">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:multiInstanceLoopCharacteristics>
              <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" />
            </bpmn:multiInstanceLoopCharacteristics>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="Host" />
          <bpmn:sequenceFlow id="f2" sourceRef="Host" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // Each MI child is its own ad-hoc container with its own agent job.
    let agents = engine.activate_jobs("agent-worker", "W", 10, 1_000, 0);
    assert_eq!(
        agents.len(),
        2,
        "each MI ad-hoc child minted its own agent job"
    );
    assert_eq!(engine.instance(inst).unwrap().multi_instances.len(), 1);

    // Each container activates its tool. The tool job must inherit the child
    // container's seeded (empty) `outputCollection` — proving the seed is present
    // in the MI child scope, without which tool results would be dropped.
    for agent in &agents {
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    activate_elements: vec![activate_element("toolA")],
                    ..Default::default()
                },
            ))
            .unwrap();
    }
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(tool_jobs.len(), 2, "one tool per MI ad-hoc child");
    assert!(
        tool_jobs
            .iter()
            .all(|j| j.variables.get("results") == Some(&Value::List(Vec::new()))),
        "each MI ad-hoc child seeded its own outputCollection `results: []` (#1170)"
    );

    // Complete each tool with a `result`, then let each agent turn finish (no more
    // tools) so its container completes.
    for job in &tool_jobs {
        engine
            .apply_command(Command::complete_job_with_result(
                job.key,
                BTreeMap::from([("result".to_string(), Value::Int(7))]),
                crate::model::AdHocJobResult::default(),
            ))
            .unwrap();
    }
    let agents2 = engine.activate_jobs("agent-worker", "W", 10, 1_000, 0);
    for agent in &agents2 {
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult::default(),
            ))
            .unwrap();
    }

    assert!(
        engine.is_completed(inst),
        "every MI ad-hoc child completes and the loop drains to completion (#1170)"
    );
    assert!(
        engine.instance(inst).is_none()
            || (engine.instance(inst).unwrap().multi_instances.is_empty()
                && engine.instance(inst).unwrap().adhoc_instances.is_empty()),
        "no stale multi-instance or ad-hoc runtime records remain"
    );
}

/// Issue #1175 (gap 1) — a DECLARATIVE (BPMN_TASK / `activeElementsCollection`)
/// ad-hoc container used as a multi-instance child must evaluate its
/// active-elements collection and activate those inner elements — NOT mint a
/// stray agent job. Because an ad-hoc sub-process flattens to
/// `ElementKind::ServiceTask`, `run_mi_child_behaviour` used to unconditionally
/// mint a job for every ad-hoc MI child, so a declarative container as an MI
/// child minted a phantom container job and never ran its collection. Assert the
/// branch activates the collection's inner tools directly (no container job) and
/// the loop drains back through `complete_mi_child`.
#[test]
fn multi_instance_declarative_adhoc_child_activates_its_collection_without_a_job() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="Host">
            <bpmn:extensionElements>
              <zeebe:adHoc activeElementsCollection="=tools" outputCollection="results" outputElement="=results" />
            </bpmn:extensionElements>
            <bpmn:multiInstanceLoopCharacteristics>
              <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" />
            </bpmn:multiInstanceLoopCharacteristics>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="Host" />
          <bpmn:sequenceFlow id="f2" sourceRef="Host" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[
                ("items", Value::List(vec![Value::Int(1), Value::Int(2)])),
                ("tools", Value::List(vec![Value::Str("toolA".to_string())])),
            ]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // A declarative container mints NO agent/container job. On `main`, each MI
    // child would mint a phantom job (job type = the container element id "Host")
    // and never activate its collection.
    assert!(
        engine.activate_jobs("Host", "W", 10, 1_000, 0).is_empty(),
        "a declarative ad-hoc MI child mints no container job"
    );
    // Instead each of the two children activated its collection's `toolA`
    // directly — two real tool jobs, one per MI child.
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(
        tool_jobs.len(),
        2,
        "each declarative MI child activated its active-elements collection (gap 1)"
    );
    assert_eq!(engine.instance(inst).unwrap().multi_instances.len(), 1);

    // Each tool completes with a `result`; the container aggregates it into its
    // `results` outputCollection, the container drains, and its MI outputElement
    // `=results` feeds the loop — draining the whole MI back through
    // `complete_mi_child`.
    for job in &tool_jobs {
        engine
            .apply_command(Command::complete_job_with(
                job.key,
                BTreeMap::from([("result".to_string(), Value::Str("x".to_string()))]),
            ))
            .unwrap();
    }

    assert!(
        engine.is_completed(inst),
        "every declarative MI ad-hoc child drains and the loop completes (gap 1)"
    );
    assert!(
        engine.instance(inst).is_none()
            || (engine.instance(inst).unwrap().multi_instances.is_empty()
                && engine.instance(inst).unwrap().adhoc_instances.is_empty()),
        "no stale multi-instance or ad-hoc runtime records remain"
    );
}

/// Issue #1175 (gap 4) — an ad-hoc MI child must seed its `outputCollection`
/// BEFORE its per-child input mappings run, mirroring the normal activation
/// path. The seed used to be emitted AFTER the mappings, so a (nonsensical but
/// possible) per-child `zeebe:input` targeting the outputCollection variable was
/// clobbered by the empty seed instead of surviving.
#[test]
fn multi_instance_adhoc_child_seeds_output_collection_before_input_mappings() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="Host">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="r" outputElement="=result" />
              <zeebe:ioMapping>
                <zeebe:input source="=[item]" target="r" />
              </zeebe:ioMapping>
            </bpmn:extensionElements>
            <bpmn:multiInstanceLoopCharacteristics>
              <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" />
            </bpmn:multiInstanceLoopCharacteristics>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="Host" />
          <bpmn:sequenceFlow id="f2" sourceRef="Host" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("items", Value::List(vec![Value::Int(1)]))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // The container's agent job carries the child scope, in which the
    // outputCollection `r` must reflect the per-child input mapping (`[item]` =
    // `[1]`) rather than the empty seed — proving the seed ran BEFORE the mapping.
    // On `main` the seed ran after the mapping and clobbered it to `[]`.
    let agents = engine.activate_jobs("agent-worker", "W", 10, 1_000, 0);
    assert_eq!(
        agents.len(),
        1,
        "the single MI ad-hoc child minted its agent job"
    );
    assert_eq!(
        agents[0].variables.get("r"),
        Some(&Value::List(vec![Value::Int(1)])),
        "the per-child input mapping to the outputCollection survived the seed (gap 4)"
    );
    let _ = inst;
}

#[test]
fn top_level_terminate_end_clears_an_adhoc_container() {
    // The ad-hoc analogue of the multi-instance case: a top-level terminate must
    // drop the ad-hoc container runtime record on the terminal (COMPLETED) transition.
    //
    //  s -> split =< agent(adhoc, resting) , trigger(svc) -> stop(terminate) >
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:parallelGateway id="split" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:serviceTask id="trigger">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="trigger-job" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="agent_end" />
          <bpmn:endEvent id="stop"><bpmn:terminateEventDefinition /></bpmn:endEvent>
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="split" />
          <bpmn:sequenceFlow id="f2" sourceRef="split" targetRef="agent" />
          <bpmn:sequenceFlow id="f3" sourceRef="split" targetRef="trigger" />
          <bpmn:sequenceFlow id="f4" sourceRef="agent" targetRef="agent_end" />
          <bpmn:sequenceFlow id="f5" sourceRef="trigger" targetRef="stop" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let proc = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(proc)).unwrap();
    let created = engine.apply_command(Command::create_instance("p")).unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    // The ad-hoc container registered a runtime record on activation and rests
    // waiting for its `agent-worker` job.
    assert_eq!(engine.instance(key).unwrap().adhoc_instances.len(), 1);

    let events = complete_one(&mut engine, "trigger-job");
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCompleted { .. })));
    assert!(
        engine.instance(key).unwrap().adhoc_instances.is_empty(),
        "terminal teardown must clear the ad-hoc container runtime record"
    );
}

#[test]
fn adhoc_tool_input_mapping_failure_raises_io_mapping_and_reactivates() {
    // #946 item 1 (ad-hoc tool input): a tool's own input `zeebe:ioMapping` that
    // fails to evaluate must raise `IO_MAPPING_ERROR` on the container and NOT
    // create the tool child (no skip-to-`Complete`). Resolution re-drives the
    // tool's *activation* (`AdHocToolActivation`), re-applying the now-fixed input
    // and minting the tool job.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_with_tool_input_mapping()))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("base", Value::Str("oops".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    // Activate the tool: its input mapping `=base + 1` fails (string + int).
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "expected one active incident: {active:?}");
    assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
    assert!(
        matches!(
            active[0].redrive,
            Some(state::IoMappingRedrive::AdHocToolActivation { .. })
        ),
        "an ad-hoc tool input failure re-drives the tool activation, got {:?}",
        active[0].redrive
    );
    assert_eq!(
        engine.activate_jobs("tool", "W", 10, 1_000, 0).len(),
        0,
        "no tool job while the tool is parked on the input-mapping incident"
    );
    let incident_key = engine.incidents()[0].key;

    // Fix `base` and resolve: the tool re-activates, its input maps
    // (`weighted = 5 + 1 = 6`), and its job is minted.
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("base".to_string(), Value::Int(5))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(engine.instance(inst).unwrap().incidents.is_empty());
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(tool_jobs.len(), 1, "the tool job is minted on resolution");
    assert_eq!(tool_jobs[0].variables.get("weighted"), Some(&Value::Int(6)));
}

/// Regression for nanobpm/nano-bpm#1200: a tool input `zeebe:ioMapping` authored
/// the standard Camunda agentic way — `=fromAi(toolCall.foo, "desc", "string")`
/// — must evaluate (returning the LLM-supplied value unchanged) instead of
/// raising an `IO_MAPPING_ERROR` incident. `fromAi` is a Camunda FEEL built-in
/// the engine previously lacked, so calling it produced `cannot call a null
/// value`. The activation carries `toolCall.foo`; the mapped `mapped` target
/// must receive that value and no incident must be raised.
#[test]
fn adhoc_tool_fromai_input_mapping_returns_llm_value_without_incident() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_with_fromai_tool_input_mapping(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");

    // Activate the tool with the LLM's answer arriving as `toolCall.foo`.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    "toolA",
                    &[(
                        "toolCall",
                        Value::Map(std::collections::BTreeMap::from([(
                            "foo".to_string(),
                            Value::Str("VALUE-FROM-LLM".into()),
                        )])),
                    )],
                )],
                ..Default::default()
            },
        ))
        .unwrap();

    assert!(
        engine.active_incidents().is_empty(),
        "fromAi(...) must evaluate — no IO_MAPPING_ERROR incident: {:?}",
        engine.active_incidents()
    );
    assert!(engine.instance(inst).unwrap().incidents.is_empty());

    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(tool_jobs.len(), 1, "the tool job is minted");
    assert_eq!(
        tool_jobs[0].variables.get("mapped"),
        Some(&Value::Str("VALUE-FROM-LLM".into())),
        "fromAi returns its first argument unchanged"
    );
}

/// Regression for Magikcraft/nano-bpm#605: an agent's
/// `activateElements[{ elementId, variables }]` must scope those `variables`
/// into the activated tool's OWN job — including tools that declare no
/// `ioMapping` (the `toolA`/`toolB` fixture tools have none). The reported bug
/// dropped the seed variables entirely, so a no-mapping tool saw only the
/// instance-root scope. This asserts the whole defect class: a plain tool AND a
/// second tool activated in the same turn each receive only their own seed
/// variables, with no cross-contamination.
#[test]
fn adhoc_activation_variables_reach_a_tool_job_without_io_mapping() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");

    // Turn 1: activate both no-ioMapping tools, each with a distinct seed var.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![
                    activate_element_with("toolA", &[("fromActivation", Value::Str("A".into()))]),
                    activate_element_with("toolB", &[("fromActivation", Value::Str("B".into()))]),
                ],
                ..Default::default()
            },
        ))
        .unwrap();

    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(
        tool_jobs.len(),
        2,
        "exactly the two activated tools emit jobs — no duplicates or extras (#605)"
    );
    let tool_a = tool_jobs
        .iter()
        .find(|j| j.element_id == "toolA")
        .expect("toolA job emitted");
    let tool_b = tool_jobs
        .iter()
        .find(|j| j.element_id == "toolB")
        .expect("toolB job emitted");

    // Gaps #2 and #8 (#614) both write LOCAL container-scope variables on
    // activation — the tool catalog `adHocSubProcessElements` (gap #2) and the
    // seeded `outputCollection` `results: []` (gap #8). Activated tools are
    // children of that scope, so — like Camunda's scope inheritance — each tool
    // job legitimately inherits BOTH alongside its own activation seed. Assert
    // the FULL scope exactly (seed + inherited catalog + inherited empty
    // collection): this still guards #605's defect class, since any root
    // bleed-through or a sibling tool's seed would break equality.
    let expected_catalog = || {
        Value::List(vec![
            Value::Map(std::collections::BTreeMap::from([
                ("elementId".to_string(), Value::Str("toolA".into())),
                ("elementName".to_string(), Value::Str(String::new())),
            ])),
            Value::Map(std::collections::BTreeMap::from([
                ("elementId".to_string(), Value::Str("toolB".into())),
                ("elementName".to_string(), Value::Str(String::new())),
            ])),
        ])
    };
    assert_eq!(
        *tool_a.variables,
        BTreeMap::from([
            ("fromActivation".to_string(), Value::Str("A".into())),
            ("adHocSubProcessElements".to_string(), expected_catalog()),
            ("results".to_string(), Value::List(vec![])),
        ]),
        "toolA's job scope is its own activation seed PLUS the inherited \
         container catalog (gap #2) and empty outputCollection (gap #8) — \
         reaches the job with no ioMapping, and \
         carries no root bleed-through or toolB seed (#605)"
    );
    assert_eq!(
        *tool_b.variables,
        BTreeMap::from([
            ("fromActivation".to_string(), Value::Str("B".into())),
            ("adHocSubProcessElements".to_string(), expected_catalog()),
            ("results".to_string(), Value::List(vec![])),
        ]),
        "toolB's job scope is its own activation seed PLUS the inherited \
         container catalog (gap #2) and empty outputCollection (gap #8) — \
         no cross-contamination from toolA's \
         concurrently-activated seed (#605)"
    );

    // The exact failure mode #605 describes: a seed merged into the shared
    // instance-root scope would still satisfy the per-job assertions above while
    // reintroducing the global-namespace leak. Guard it directly — the seeds
    // must stay scoped to their tool jobs and never surface at the root.
    assert_eq!(
        io_var(&engine, inst, "fromActivation"),
        None,
        "activation seeds must stay scoped to their tool jobs, never merged \
         into the instance-root scope (#605)"
    );

    assert!(
        !engine.is_completed(inst),
        "container still parked while the seeded tools run"
    );
}

/// Regression for Magikcraft/nano-bpm#614 gap 3 (Zeebe parity): the external
/// "activate ad-hoc activities" command
/// (`AdHocSubProcessInstructionActivateProcessor` — REST
/// `POST /element-instances/ad-hoc-activities/{key}/activation`) activates named
/// tools on an already-running ad-hoc container WITHOUT completing its agent
/// job, driving the same activation machinery the agent-job path does — and
/// rejecting a bad instruction identically. This asserts the whole defect
/// class: an unknown container key is NOT_FOUND, an unknown element id is
/// NOT_FOUND (leaving the container untouched), a valid target activates its
/// tool without consuming the agent job, and `cancelRemainingInstances`
/// completes the container.
#[test]
fn adhoc_external_command_activates_tools_without_the_agent_job() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    // Discover the container's element-instance key via its agent job, but do
    // NOT complete the job — the external command activates independently, and
    // both seams must coexist.
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    // An `adHocSubProcessInstanceKey` that identifies no active container is
    // rejected NOT_FOUND.
    let missing = engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: 999_999,
            activate_elements: vec![activate_element("toolA")],
            cancel_remaining: false,
        })
        .unwrap_err();
    assert!(
        matches!(missing, EngineError::AdHocSubProcessNotFound { .. }),
        "an unknown container key must be rejected (NOT_FOUND parity), got {missing:?}"
    );

    // An unknown element id is rejected NOT_FOUND — identically to the agent-job
    // path — and leaves the container untouched (no phantom child).
    let ghost = engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: vec![activate_element("ghost")],
            cancel_remaining: false,
        })
        .unwrap_err();
    assert!(
        matches!(&ghost, EngineError::AdHocUnknownElement { element_id, .. } if element_id == "ghost"),
        "an unknown element id must be rejected (NOT_FOUND parity), got {ghost:?}"
    );
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        0,
        "a rejected external activation leaves the container untouched"
    );

    // Happy path: activating a real tool mints its job and marks it active,
    // WITHOUT consuming the agent job (the container is still running).
    let events = engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: vec![activate_element("toolA")],
            cancel_remaining: false,
        })
        .expect("external activation of a real tool succeeds");
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        1,
        "the external command activated `toolA`"
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::JobCreated { element_id, .. } if element_id == "toolA")),
        "the activated tool's own job was created"
    );
    assert!(
        !engine.is_completed(inst),
        "the container is still running — the external command did not complete the agent job"
    );

    // `cancelRemainingInstances` cancels the in-flight tool and completes the
    // container (which then flows to the end event, completing the instance).
    engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        })
        .expect("cancel-remaining completes the container");
    assert!(
        engine.is_completed(inst),
        "cancelRemainingInstances completed the container and the instance"
    );
}

/// Regression for Magikcraft/nano-bpm#614 gap 3: the external "activate ad-hoc
/// activities" command must NOT let an empty request (`elements: []` with
/// `cancelRemainingInstances = false`) implicitly complete a parked container.
/// The REST schema permits an empty `elements` array, so without this guard a
/// client could accidentally finish a running instance by POSTing `{}`. The
/// command rejects it as INVALID_ARGUMENT (mapped to HTTP 400) and leaves the
/// container running; completion is only expressible via
/// `cancelRemainingInstances`. (The agent-job completion seam — gap 4 — is
/// unaffected: activating nothing there still ends the turn.)
#[test]
fn adhoc_external_command_rejects_empty_activation() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    // Empty elements with no cancel is rejected as INVALID_ARGUMENT — it must
    // not complete the parked container.
    let empty = engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: Vec::new(),
            cancel_remaining: false,
        })
        .unwrap_err();
    assert!(
        matches!(&empty, EngineError::AdHocNoActivationTargets { ad_hoc_instance_key } if *ad_hoc_instance_key == container),
        "an empty activation with no cancel must be rejected (INVALID_ARGUMENT), got {empty:?}"
    );
    assert!(
        !engine.is_completed(inst),
        "a rejected empty activation must leave the container running, not complete it"
    );
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        0,
        "a rejected empty activation activates nothing"
    );
}

/// Gap #2 (issue #614): a JOB_WORKER ad-hoc container must advertise its tool
/// catalog to the agent by writing a local variable `adHocSubProcessElements`
/// (Camunda `AdHocSubProcessProcessor.onActivate` →
/// `AD_HOC_SUB_PROCESS_ELEMENTS`) so the agent can discover which tools it may
/// activate — a list of `{ elementId, elementName }` entries, one per catalog
/// tool, in document order. On `main` the agent job carries no such variable.
/// Class-scoped: asserts the variable is present on the agent job, is a list of
/// exactly the container's tools, and carries each tool's id and human name.
#[test]
fn adhoc_container_advertises_its_tool_catalog_on_the_agent_job() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_named_tools_process()))
        .unwrap();
    let _inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");

    let catalog = agent
        .variables
        .get("adHocSubProcessElements")
        .expect("the agent job advertises its tool catalog (#614 gap 2)");
    let entries = match catalog {
        Value::List(items) => items,
        other => panic!("expected a list of tool metadata, got {other:?}"),
    };
    assert_eq!(
        entries.len(),
        2,
        "one catalog entry per activatable tool, in document order"
    );

    let entry = |elem_id: &str, name: &str| {
        Value::Map(
            [
                ("elementId".to_string(), Value::Str(elem_id.to_string())),
                ("elementName".to_string(), Value::Str(name.to_string())),
            ]
            .into_iter()
            .collect(),
        )
    };
    assert_eq!(
        entries,
        &vec![
            entry("toolA", "Search the web"),
            entry("toolB", "Send an email"),
        ],
        "each entry carries the tool's id and human name"
    );
}

/// Regression for the tool-catalog filter: the parser captures known
/// non-activatable inner nodes (e.g. gateways) in `def.tools` as
/// `AdHocToolKind::Other`, but the advertised `adHocSubProcessElements` catalog
/// must only surface activatable tools (Zeebe parity). The inner exclusive
/// gateway below must NOT appear in the advertised list.
#[test]
fn adhoc_container_advertised_catalog_excludes_non_activatable_nodes() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA" name="Search the web">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:exclusiveGateway id="gw" name="Not a tool" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let process = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);

    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(process))
        .unwrap();
    let _inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");

    let catalog = agent
        .variables
        .get("adHocSubProcessElements")
        .expect("the agent job advertises its tool catalog (#614 gap 2)");
    let entries = match catalog {
        Value::List(items) => items,
        other => panic!("expected a list of tool metadata, got {other:?}"),
    };

    let entry = |elem_id: &str, name: &str| {
        Value::Map(
            [
                ("elementId".to_string(), Value::Str(elem_id.to_string())),
                ("elementName".to_string(), Value::Str(name.to_string())),
            ]
            .into_iter()
            .collect(),
        )
    };
    assert_eq!(
        entries,
        &vec![entry("toolA", "Search the web")],
        "only the activatable service task is advertised; the gateway (Other) is excluded"
    );
}

#[test]
fn adhoc_agent_activates_tools_loops_and_completes_with_output_collection() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    // The container activated and emitted its agent job on the container element
    // instance; its runtime state is registered but no tools are active yet.
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        0,
        "no tools active before the first agent turn"
    );

    // Turn 1: the agent activates both tools. The engine instantiates them as
    // real element instances (each a `tool` job) inside the container scope.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA"), activate_element("toolB")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        2,
        "both tools active after the agent's activate-element instruction"
    );
    assert!(
        !engine.is_completed(inst),
        "container parks while tools run"
    );

    // Drain the two tool jobs, each producing a `result`. The container captures
    // each via `outputElement`; when the last drains, the agent job re-emits.
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(tool_jobs.len(), 2, "both tools produced jobs");
    for (job, val) in tool_jobs.iter().zip(["A", "B"]) {
        let mut vars = BTreeMap::new();
        vars.insert("result".to_string(), Value::Str(val.to_string()));
        engine
            .apply_command(Command::complete_job_with(job.key, vars))
            .unwrap();
    }
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert_eq!(adhoc.active.len(), 0, "all tools drained");
    assert_eq!(
        adhoc.iterations, 1,
        "agent job re-emitted for the next turn"
    );
    assert_eq!(
        container_output_collection(&engine, inst, container, "results").map(|v| match v {
            Value::List(l) => l.len(),
            _ => usize::MAX,
        }),
        Some(2),
        "two tool outputs accumulated in the live outputCollection",
    );
    assert!(
        !engine.is_completed(inst),
        "container still awaiting the agent"
    );

    // Turn 2: the agent returns no activations (it is done) → the container
    // completes, writes its `outputCollection`, and takes its outgoing flow to
    // the end event, completing the instance.
    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-emitted");
    // The container writes its `outputCollection` as it completes; a terminal
    // instance drops its variable payload (ADR 0012), so we read the collection
    // off the emitted `VariablesUpdated` rather than hot state.
    let final_events = engine
        .apply_command(Command::complete_job_with_result(
            agent2.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();

    assert!(
        engine.is_completed(inst),
        "container completed → instance done"
    );
    let results = final_events.iter().find_map(|e| match e {
        Event::VariablesUpdated { variables, .. } => variables.get("results").cloned(),
        _ => None,
    });
    let mut got = match results {
        Some(Value::List(v)) => v,
        other => panic!("expected outputCollection list, got {other:?}"),
    };
    got.sort_by_key(|v| match v {
        Value::Str(s) => s.clone(),
        _ => String::new(),
    });
    assert_eq!(
        got,
        vec![Value::Str("A".to_string()), Value::Str("B".to_string())],
        "outputCollection holds both tool results"
    );
}

/// Gap #9 (issue #614): each activated ad-hoc tool must run beneath a dedicated
/// `AD_HOC_SUB_PROCESS_INNER_INSTANCE` element (id `<container>#innerInstance`),
/// exactly as Zeebe's `BpmnAdHocSubProcessBehavior.createInnerInstance` nests
/// `container → innerInstance → tool`. On `main` nano activates the tool child
/// directly under the container (`scopes[child] == container`), so the
/// read-model element-instance tree is one level too shallow and cannot be
/// migrated/queried like a Zeebe process. This asserts the whole defect class:
/// (a) two tools activated in one turn each get their OWN inner instance whose
/// scope is the container and whose element id is the inner-instance id;
/// (b) the tool child's scope is its inner instance (not the container); and
/// (c) completing a tool tears its inner instance down too, leaving no dangling
/// element instance in the read model.
#[test]
fn adhoc_tools_run_under_a_dedicated_inner_instance_element() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    // Turn 1: activate both tools.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA"), activate_element("toolB")],
                ..Default::default()
            },
        ))
        .unwrap();

    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(tool_jobs.len(), 2, "both tools produced jobs");

    for job in &tool_jobs {
        let child = job.element_instance_key;
        // (b) the tool child hangs off an inner instance, NOT the container.
        let inner = engine.instance(inst).unwrap().scopes.get(&child).copied();
        let inner = inner.expect("tool child has a read-model scope");
        assert_ne!(
            inner, container,
            "tool child's scope is a dedicated inner instance, not the container"
        );
        // (a) the inner instance is scoped to the container and carries the
        // `<container>#innerInstance` element id.
        assert_eq!(
            engine.instance(inst).unwrap().scopes.get(&inner).copied(),
            Some(container),
            "inner instance is scoped to the container"
        );
        assert_eq!(
            engine.instance(inst).unwrap().active.get(&inner).cloned(),
            Some("agent#innerInstance".to_string()),
            "inner instance carries the ad-hoc inner-instance element id"
        );
    }

    // Each tool got its OWN inner instance (no sharing).
    let inners: Vec<Key> = tool_jobs
        .iter()
        .map(|j| {
            engine
                .instance(inst)
                .unwrap()
                .scopes
                .get(&j.element_instance_key)
                .copied()
                .unwrap()
        })
        .collect();
    assert_ne!(
        inners[0], inners[1],
        "each tool gets its own inner instance"
    );

    // (c) completing a tool tears its inner instance down — no dangling
    // element instance survives in the read model.
    let first = tool_jobs[0].element_instance_key;
    let first_inner = inners[0];
    let mut vars = BTreeMap::new();
    vars.insert("result".to_string(), Value::Str("A".to_string()));
    engine
        .apply_command(Command::complete_job_with(tool_jobs[0].key, vars))
        .unwrap();
    let live = engine.instance(inst).unwrap();
    assert!(
        !live.active.contains_key(&first_inner),
        "the completed tool's inner instance is torn down"
    );
    assert!(
        !live.active.contains_key(&first),
        "the completed tool child is torn down"
    );
    assert!(
        !live.scopes.contains_key(&first_inner),
        "the inner instance leaves no read-model scope entry behind"
    );
}

/// Gap #1 (issue #614): a native **user-task** tool must execute, not silently
/// pass through. Activating one has to create a real user task and PARK the
/// child inside the container scope until it is completed via `CompleteUserTask`
/// — mirroring an ordinary user-task activation. On `main` the non-service-task
/// kinds fall into `activate_adhoc_tool`'s `None` arm and are short-circuited to
/// immediate completion, so no user task is ever created and the child never
/// parks. This asserts the whole defect class: the tool child stays active with
/// a real user task, the container keeps looping, and the human's completion
/// output flows through the container's `outputElement` exactly like a
/// service-task tool's job output.
// zeebe-cells: element:AdHocSubProcess
#[test]
fn adhoc_agent_activates_a_user_task_tool_and_parks_until_completed() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_with_user_task_tool()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    // Turn 1: the agent activates the user-task tool. It must create a user task
    // and keep the child ACTIVE — not auto-complete it.
    let activated = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("ask")],
                ..Default::default()
            },
        ))
        .unwrap();

    let user_task_key = activated
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated {
                user_task_key,
                element_id,
                assignee,
                ..
            } if element_id == "ask" => {
                assert_eq!(
                    assignee.as_deref(),
                    Some("alice"),
                    "the tool's static assignee is resolved on activation"
                );
                Some(*user_task_key)
            }
            _ => None,
        })
        .expect("activating a user-task tool creates a real user task (#614 gap 1)");

    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        1,
        "the user-task tool child stays active — it must not auto-complete"
    );
    assert!(
        !engine.is_completed(inst),
        "container parks while the human task is open"
    );

    // Complete the human task with an output; it flows through the container's
    // `outputElement` and, as the last active tool, re-emits the agent job.
    let mut vars = BTreeMap::new();
    vars.insert("result".to_string(), Value::Str("approved".to_string()));
    engine
        .apply_command(Command::complete_user_task_with(user_task_key, vars))
        .unwrap();

    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert_eq!(
        adhoc.active.len(),
        0,
        "the user-task tool drained on completion"
    );
    assert_eq!(
        adhoc.iterations, 1,
        "agent job re-emitted for the next turn after the human finished"
    );
    assert!(
        matches!(
            container_output_collection(&engine, inst, container, "results"),
            Some(Value::List(ref v)) if v.len() == 1
        ),
        "the human's `result` was appended to the container's outputCollection \
         (gap #8 lifecycle: accumulated into the local scope variable, visible \
         mid-run), got {:?}",
        container_output_collection(&engine, inst, container, "results")
    );

    // Turn 2: agent is done → container completes and writes its collection.
    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-emitted");
    let final_events = engine
        .apply_command(Command::complete_job_with_result(
            agent2.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "container completed → instance done"
    );
    let results = final_events.iter().find_map(|e| match e {
        Event::VariablesUpdated { variables, .. } => variables.get("results").cloned(),
        _ => None,
    });
    assert_eq!(
        results,
        Some(Value::List(vec![Value::Str("approved".to_string())])),
        "the user-task tool's output reached the container's outputCollection"
    );
}

#[test]
fn interrupting_boundary_on_adhoc_cancels_an_activated_tool() {
    // Issue #1155: an interrupting boundary event on an `adHocSubProcess` must
    // terminate the attached activity AND everything inside its scope —
    // including an activated tool and its open user task — then take its own
    // outgoing flow. Before the fix the boundary fired but left the activated
    // tool + its `#innerInstance` active, so the instance hung `Active` forever.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_with_interrupting_message_boundary(),
        ))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("customerId", Value::Str("C1".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // The agent activates the inner user-task tool: it stays active, the
    // boundary subscription is open, and the instance parks.
    let agent = engine
        .activate_jobs("probe-agent", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "Host")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("InnerTask")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        1,
        "the user-task tool is active before the boundary fires"
    );
    assert!(!engine.is_completed(inst));

    // The cancel message arrives: the interrupting boundary fires and must tear
    // down the whole ad-hoc scope, then route its own outgoing flow to
    // `EndInterrupted`.
    let fired = engine.correlate_message("probe-cancel", "C1", BTreeMap::new(), 0);
    assert!(
        fired.iter().any(|e| matches!(
            e,
            Event::SequenceFlowTaken { from, to, .. } if from == "Bnd" && to == "EndInterrupted"
        )),
        "the boundary event fires and takes its outgoing flow"
    );

    assert!(
        engine.is_completed(inst),
        "the instance reaches EndInterrupted and completes"
    );
    assert!(
        engine.instance(inst).is_none()
            || engine
                .instance(inst)
                .unwrap()
                .active
                .values()
                .all(|id| id != "InnerTask"
                    && !id.ends_with(crate::engine::ADHOC_INNER_INSTANCE_ID_POSTFIX)),
        "the activated tool and its #innerInstance were torn down, not orphaned"
    );
    assert!(
        engine.instance(inst).is_none()
            || engine.instance(inst).unwrap().adhoc_instances.is_empty(),
        "the ad-hoc container's runtime record was cleared on cancel"
    );
    assert!(
        engine
            .state()
            .user_tasks
            .values()
            .all(|t| t.element_id != "InnerTask" || t.state != state::UserTaskState::Created),
        "the open user task was cancelled, not left Created"
    );
}

#[test]
fn interrupting_boundary_on_adhoc_cancels_an_in_flight_agent_job() {
    // Issue #1155: the interrupting-boundary teardown must also cancel the
    // container's OWN agent job when it is still in flight — i.e. the boundary
    // fires while the ad-hoc worker is mid-turn (its job activated but not yet
    // completed). This exercises the `active_job_on(container)` /
    // `Event::JobCanceled` branch in `interrupt_activity_via_boundary`, which
    // the tool-teardown test above never reaches because it completes the agent
    // job before correlating (so `active_job_on` returns `None` there).
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_with_interrupting_message_boundary(),
        ))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("customerId", Value::Str("C1".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // The agent job is activated (a worker picked it up) but NOT completed — the
    // container is mid-investigation with an in-flight job.
    let agent = engine
        .activate_jobs("probe-agent", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "Host")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;
    assert!(!engine.is_completed(inst));

    // The cancel message arrives while the agent job is still in flight: the
    // interrupting boundary must cancel that job (not leave it activated) and
    // route its own outgoing flow to `EndInterrupted`.
    let fired = engine.correlate_message("probe-cancel", "C1", BTreeMap::new(), 0);
    assert!(
        fired.iter().any(|e| matches!(
            e,
            Event::JobCanceled { job_key, .. } if *job_key == agent.key
        )),
        "the in-flight agent job is canceled when the boundary fires"
    );
    assert!(
        fired.iter().any(|e| matches!(
            e,
            Event::SequenceFlowTaken { from, to, .. } if from == "Bnd" && to == "EndInterrupted"
        )),
        "the boundary event fires and takes its outgoing flow"
    );

    assert!(
        engine.is_completed(inst),
        "the instance reaches EndInterrupted and completes"
    );
    // The agent job must be gone (canceled), not left activated on a dead
    // container.
    assert!(
        engine.active_job_on(container).is_none(),
        "no agent job survives on the torn-down container"
    );
    assert!(
        engine.instance(inst).is_none()
            || engine.instance(inst).unwrap().adhoc_instances.is_empty(),
        "the ad-hoc container's runtime record was cleared on cancel"
    );
}

/// Regression for Magikcraft/nano-bpm#1154: a `bpmn:sequenceFlow` between two
/// DIRECT children of an ad-hoc container must execute as a chain. Before the
/// fix the activated element ran but its outgoing flow was silently dropped —
/// the downstream element never activated and the container completed as if the
/// activated element were a leaf (the `parsed-not-executed` class #1009, for a
/// sequence flow inside an ad-hoc scope). This drives the reproduction: activate
/// `toolA` alone, and assert `toolA -> toolB` is taken, `toolB` runs, the agent
/// job re-emits only once the chain drains, and the leaf's output is the single
/// entry appended to the container's `outputCollection`.
#[test]
fn adhoc_inner_sequence_flow_chains_to_the_follow_up_tool() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_chained_tools_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    // Turn 1: the agent activates ONLY `toolA` (the head of the chain).
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();

    // `toolB` is NOT active yet — it only runs once `toolA` completes and its
    // outgoing flow is taken.
    assert!(
        engine
            .activate_jobs("toolB-type", "W", 10, 1_000, 0)
            .is_empty(),
        "toolB must not run before toolA completes and its flow is taken"
    );

    // Complete `toolA`. This is where the defect surfaced: the flow was dropped.
    let tool_a = engine
        .activate_jobs("toolA-type", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolA")
        .expect("toolA job emitted");
    let chain_events = engine
        .apply_command(Command::complete_job_with(
            tool_a.key,
            BTreeMap::from([("result".to_string(), Value::Str("A".into()))]),
        ))
        .unwrap();
    assert!(
        chain_events.iter().any(|e| matches!(
            e,
            Event::SequenceFlowTaken { from, to, .. } if from == "toolA" && to == "toolB"
        )),
        "toolA's outgoing inner flow to toolB must be taken (issue #1154), \
         got {chain_events:?}"
    );
    // #3241: the inner flow's BPMN id rides on the event.
    assert!(
        chain_events.iter().any(|e| matches!(
            e,
            Event::SequenceFlowTaken { from, flow_id: Some(id), .. }
                if from == "toolA" && id == "chain"
        )),
        "the taken inner flow must carry its id, got {chain_events:?}"
    );

    // The agent job must NOT re-emit while the chain is still running: the
    // container is a single active path (now at toolB), not drained.
    assert!(
        engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .is_empty(),
        "the agent job must not re-emit mid-chain — the path is still running"
    );

    // `toolB` chained into existence and produces a job.
    let tool_b = engine
        .activate_jobs("toolB-type", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolB")
        .expect("toolB chained from toolA's completed flow (issue #1154)");
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        1,
        "exactly one tool active during the chain (toolB, after toolA handed off)"
    );

    // Complete `toolB` (the leaf). Only NOW does the path drain and the agent
    // job re-emit for the next turn.
    engine
        .apply_command(Command::complete_job_with(
            tool_b.key,
            BTreeMap::from([("result".to_string(), Value::Str("B".into()))]),
        ))
        .unwrap();
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert_eq!(
        adhoc.active.len(),
        0,
        "the chain drained after the leaf toolB"
    );
    assert_eq!(
        adhoc.iterations, 1,
        "the agent job re-emits exactly once — only after the whole chain drained"
    );
    // `outputElement` is a per-execution-path result: the chain toolA -> toolB is
    // ONE path, so the collection has exactly ONE entry — the leaf's result.
    assert!(
        matches!(
            container_output_collection(&engine, inst, container, "results"),
            Some(Value::List(ref v)) if v.as_slice() == [Value::Str("B".into())]
        ),
        "the chain contributes ONE outputCollection entry — the leaf toolB's \
         result — not one per node, got {:?}",
        container_output_collection(&engine, inst, container, "results")
    );

    // Turn 2: the agent signals completion → the container completes and writes
    // its aggregated collection outward.
    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-emitted for turn 2");
    engine
        .apply_command(Command::complete_job_with_result(
            agent2.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "the container completes once the agent is done"
    );
}

/// Regression for the empty-`element_id` teardown failure mode in the mid-chain
/// hand-off (`continue_adhoc_inner_flow`). A completing tool tears down its
/// dedicated inner-instance wrapper; if that wrapper has already left `active`
/// (but still resolves via `scopes`), the old `unwrap_or_default()` emitted
/// `ElementCompleting`/`ElementCompleted` with an empty `element_id`, which
/// corrupts downstream element aggregates — the same class guarded on the cancel
/// path by `nested_adhoc_cancel_child_skips_already_completed_inner_instance`.
/// The fix routes both tool paths through `adhoc_inner_instance_teardown`, which
/// skips the teardown when the id is unresolvable.
#[test]
fn adhoc_mid_chain_handoff_skips_already_completed_inner_instance() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_chained_tools_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");

    // Turn 1: activate only `toolA` (the head of the chain).
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();
    let tool_a = engine
        .activate_jobs("toolA-type", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolA")
        .expect("toolA job emitted");
    let tool_a_eik = tool_a.element_instance_key;

    // The dedicated inner wrapper `toolA` hangs off.
    let inner = engine.scope_of(inst, tool_a_eik);
    assert_ne!(inner, 0, "toolA hangs off a dedicated inner instance");

    // Simulate that inner wrapper having ALREADY been torn down: drop it from
    // `active` (so its element id no longer resolves) while its `scopes` mapping
    // still resolves it — the exact state the old `unwrap_or_default()` mishandled.
    engine
        .state
        .instances
        .get_mut(&inst)
        .unwrap()
        .active
        .remove(&inner);
    assert!(
        engine.element_id_of_instance(inst, inner).is_none(),
        "inner wrapper is no longer active"
    );
    assert_eq!(
        engine.scope_of(inst, tool_a_eik),
        inner,
        "but its scopes mapping still resolves it"
    );

    // Completing `toolA` drives the mid-chain hand-off; its events must not carry
    // an empty element_id nor fabricate a completion for the gone inner instance.
    let events = engine
        .apply_command(Command::complete_job_with(
            tool_a.key,
            BTreeMap::from([("result".to_string(), Value::Str("A".into()))]),
        ))
        .unwrap();
    assert!(
        !events.iter().any(|e| matches!(
            e,
            Event::ElementCompleting { element_id, .. } | Event::ElementCompleted { element_id, .. }
                if element_id.is_empty()
        )),
        "no element-completion event carries an empty element_id; events: {events:?}"
    );
    assert!(
        !events.iter().any(|e| matches!(
            e,
            Event::ElementCompleted { element_instance_key, .. } if *element_instance_key == inner
        )),
        "the already-completed inner instance is not torn down again; events: {events:?}"
    );
    // The chain still hands off — toolB activates despite the gone inner wrapper.
    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::SequenceFlowTaken { from, to, .. } if from == "toolA" && to == "toolB"
        )),
        "toolA's outgoing inner flow to toolB is still taken; events: {events:?}"
    );
}

/// Regression for the PR #1164 review: a fulfilled `<completionCondition>` must
/// be honoured on the MID-CHAIN hand-off, not just on a leaf tool. Before the
/// fix `complete_adhoc_tool` early-returned into `continue_adhoc_inner_flow`
/// whenever a tool had an outgoing inner flow, skipping ALL completion-condition
/// handling — so a container whose condition became true after `toolA` would
/// still take the flow and activate `toolB` instead of completing. This drives
/// the reproduction: activate `toolA` alone, complete it with `done = true`, and
/// assert the container completes at once, the `toolA -> toolB` flow is NOT
/// taken, and `toolB` never runs.
#[test]
fn adhoc_completion_condition_fires_on_the_mid_chain_handoff() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_chained_tools_completion_condition_process(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");

    // Turn 1: the agent activates ONLY `toolA` (the head of the chain).
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();

    // Complete `toolA` returning `done = true`: the completion condition fires on
    // the hand-off, so the flow to `toolB` must NOT be taken.
    let tool_a = engine
        .activate_jobs("toolA-type", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolA")
        .expect("toolA job emitted");
    let events = engine
        .apply_command(Command::complete_job_with(
            tool_a.key,
            BTreeMap::from([
                ("done".to_string(), Value::Bool(true)),
                ("result".to_string(), Value::Str("A".into())),
            ]),
        ))
        .unwrap();

    assert!(
        !events.iter().any(|e| matches!(
            e,
            Event::SequenceFlowTaken { from, to, .. } if from == "toolA" && to == "toolB"
        )),
        "a fulfilled completion condition must short-circuit the chain — \
         toolA's outgoing flow to toolB must NOT be taken, got {events:?}"
    );
    assert!(
        engine.is_completed(inst),
        "the container completes at once when its completion condition fires \
         on the mid-chain hand-off"
    );
    assert!(
        engine
            .activate_jobs("toolB-type", "W", 10, 1_000, 0)
            .is_empty(),
        "toolB must never run — the chain was cut short by completion"
    );
    // The mid-chain hand-off must NOT append `toolA`'s output to the
    // `outputCollection`: with the default `cancelRemainingInstances=true`, a
    // fulfilled completion condition CANCELS the in-flight execution path, which
    // therefore drains no leaf and contributes no entry. `outputElement` is a
    // per-execution-path result appended only at a leaf (see
    // `adhoc_inner_sequence_flow_chains_to_the_follow_up_tool`); a truncated,
    // cancelled path is not a leaf, so evaluating the container-level
    // `outputElement` against `toolA`'s non-final scope would be wrong. Lock that
    // `continue_adhoc_inner_flow` hands off with `output: None` even when the
    // condition short-circuits — guarding against a future refactor silently
    // collecting the cancelled tool's partial result ("A").
    assert!(
        !events.iter().any(|e| matches!(
            e,
            Event::AdHocToolCompleted {
                output: Some(_),
                ..
            }
        )),
        "the mid-chain short-circuit must drop the tool with output: None — a \
         cancelled path appends nothing to the outputCollection, got {events:?}"
    );
    assert!(
        !matches!(
            engine.instance(inst).unwrap().variables.get("results"),
            Some(Value::List(v)) if v.contains(&Value::Str("A".into()))
        ),
        "toolA's result must never reach the outputCollection when the completion \
         condition short-circuits the chain, got {:?}",
        engine.instance(inst).unwrap().variables.get("results")
    );
}

/// Acceptance guard for Magikcraft/nano-bpm#872 (the deferred remainder of #631,
/// which PR #863 closed after delivering only the nested-ad-hoc / agent-of-agents
/// half). Activating an embedded `subProcess` tool must run its multi-element
/// body by token flow — creating the inner `ask` user task and parking the tool
/// until the body reaches its end event — NOT complete the tool immediately.
///
/// Today the tool is classified `AdHocToolKind::Other` and `activate_adhoc_tool`
/// passes it straight through (`Step::Complete`), so no user task is created and
/// this test's `expect` fails. It is `#[ignore]`d so it never reports a failure
/// on `main` while the capability is unimplemented; the engineer who lands #872
/// removes the `#[ignore]` to flip it green. This makes #872's done-state
/// test-defined rather than issue-state-defined (see nano-workforce#313).
#[test]
fn adhoc_agent_runs_an_embedded_subprocess_tool_body_by_token_flow() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_with_embedded_subprocess_tool(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    // Turn 1: the agent activates the embedded subProcess tool. Its body must
    // run — creating the inner `ask` user task — and the tool must stay ACTIVE
    // until the body completes, not auto-complete on activation.
    let activated = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();

    let user_task_key = activated
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated {
                user_task_key,
                element_id,
                ..
            } if element_id == "ask" => Some(*user_task_key),
            _ => None,
        })
        .expect(
            "activating an embedded subProcess tool runs its body: the inner \
             `ask` user task is created (#872)",
        );

    assert!(
        !engine.is_completed(inst),
        "container parks while the tool's inner human task is open (#872)"
    );
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        1,
        "the subProcess tool child stays active while its body runs (#872)"
    );

    // Completing the inner user task drains the tool body to its end event,
    // which completes the tool — feeding the container's outputCollection and
    // re-emitting the agent job for the next turn.
    let mut vars = BTreeMap::new();
    vars.insert("result".to_string(), Value::Str("approved".to_string()));
    engine
        .apply_command(Command::complete_user_task_with(user_task_key, vars))
        .unwrap();
    let results = container_output_collection(&engine, inst, container, "results");
    assert_eq!(
        results,
        Some(Value::List(vec![Value::Str("approved".to_string())])),
        "the subProcess tool body's output reaches the container's \
         outputCollection once the body completes (#872)"
    );

    // The tool completed cleanly: its body ran to the end event, so (1) the
    // container's active set is empty again — the child actually drained,
    // rather than the outputCollection being fed while it dangles — and (2) the
    // container iteration advanced, re-emitting the agent job for the next turn.
    // Read both off the recorded container state (side-effect free — do not
    // `activate_jobs` here, which would lock/mutate the re-emitted job), the
    // same way the sibling drain guards in this file do.
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert_eq!(
        adhoc.active.len(),
        0,
        "the subProcess tool child drains once its body completes (#872)"
    );
    assert_eq!(
        adhoc.iterations, 1,
        "completing the subProcess tool re-emits the agent job for the next \
         turn (#872)"
    );
}

#[test]
fn adhoc_subprocess_tool_body_routes_through_a_gateway_before_completing() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_with_loan_decision_review_tool(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;

    let activated = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    let officer_task = activated
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated {
                user_task_key,
                element_id,
                ..
            } if element_id == "officer" => Some(*user_task_key),
            _ => None,
        })
        .expect("the review body's human `officer` task is created (#872)");

    // The reviewer approves: the body must route the gateway to the offer branch
    // and drain to that end event, completing the tool.
    let mut vars = BTreeMap::new();
    vars.insert("decision".to_string(), Value::Str("approve".to_string()));
    engine
        .apply_command(Command::complete_user_task_with(officer_task, vars))
        .unwrap();

    assert_eq!(
        container_output_collection(&engine, inst, container, "results"),
        Some(Value::List(vec![Value::Str("approve".to_string())])),
        "the routed body's decision reaches the container's outputCollection (#872)"
    );
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert_eq!(
        adhoc.active.len(),
        0,
        "the tool drains once the routed branch reaches its end event (#872)"
    );
    assert_eq!(
        adhoc.iterations, 1,
        "completing the routed tool body re-emits the agent job (#872)"
    );
}

#[test]
fn adhoc_subprocess_tool_arms_and_disarms_its_event_subprocesses() {
    // Review advisory (round 3): an embedded-subProcess ad-hoc tool activates
    // through `activate_adhoc_tool`, bypassing the activation body where event
    // sub-processes are otherwise armed — so an ESP inside the tool's body
    // must be armed there, and disarmed when the tool completes.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:subProcess id="review">
              <bpmn:startEvent id="r_s" />
              <bpmn:userTask id="ask">
                <bpmn:extensionElements>
                  <zeebe:assignmentDefinition assignee="alice" />
                </bpmn:extensionElements>
              </bpmn:userTask>
              <bpmn:endEvent id="r_e" />
              <bpmn:sequenceFlow id="rf1" sourceRef="r_s" targetRef="ask" />
              <bpmn:sequenceFlow id="rf2" sourceRef="ask" targetRef="r_e" />
              <bpmn:subProcess id="esp" triggeredByEvent="true">
                <bpmn:startEvent id="esp_s" isInterrupting="false">
                  <bpmn:signalEventDefinition signalRef="Sig" />
                </bpmn:startEvent>
                <bpmn:serviceTask id="esp_w">
                  <bpmn:extensionElements>
                    <zeebe:taskDefinition type="esp-work" />
                  </bpmn:extensionElements>
                </bpmn:serviceTask>
                <bpmn:endEvent id="esp_e" />
                <bpmn:sequenceFlow id="esf1" sourceRef="esp_s" targetRef="esp_w" />
                <bpmn:sequenceFlow id="esf2" sourceRef="esp_w" targetRef="esp_e" />
              </bpmn:subProcess>
            </bpmn:subProcess>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Sig" name="tool-signal" />
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let _inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");

    // The ESP is not armed before its host (the tool's subProcess) exists.
    assert!(
        engine.state().signal_subscriptions.is_empty(),
        "no ESP trigger armed before the tool is activated"
    );

    // Turn 1: activate the embedded subProcess tool. Its scope opens here —
    // bypassing the activation body — so this is where its ESP must arm.
    let activated = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    let ask_task = activated
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated {
                user_task_key,
                element_id,
                ..
            } if element_id == "ask" => Some(*user_task_key),
            _ => None,
        })
        .expect("the tool body runs (#872)");
    assert_eq!(
        engine.state().signal_subscriptions.len(),
        1,
        "activating the subProcess tool arms its event sub-process: \
         {:?}",
        engine.state().signal_subscriptions
    );

    // The armed trigger fires inside the tool's scope. A non-interrupting ESP
    // trigger STAYS armed after firing (it can fire again), so the signal
    // subscription remains open alongside the running `esp-work` job.
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    assert!(
        engine
            .state()
            .jobs
            .values()
            .any(|j| j.job_type == "esp-work"),
        "the tool's event sub-process fired on the signal"
    );

    // Complete the tool body fully — the human task AND the ESP's job — so the
    // tool drains and completes, disarming its (still-armed, non-interrupting)
    // ESP trigger.
    engine
        .apply_command(Command::complete_user_task_with(ask_task, BTreeMap::new()))
        .unwrap();
    complete_one(&mut engine, "esp-work");
    assert!(
        engine
            .state()
            .signal_subscriptions
            .values()
            .all(|s| s.state != crate::state::MessageSubscriptionState::Open),
        "completing the subProcess tool disarms its event sub-process: \
         {:?}",
        engine.state().signal_subscriptions
    );
}

#[test]
fn adhoc_cancel_remaining_tears_down_an_open_subprocess_tool_body() {
    // Defect-class guard (#872): cancelling the container while an embedded
    // subProcess tool's body is mid-flight (an open human task inside it) must
    // tear the body down — the inner user-task element instance is completed, not
    // orphaned in the read-model element-instance tree — mirroring the nested
    // ad-hoc teardown #863 added.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_with_embedded_subprocess_tool(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;
    let activated = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    let ask = activated
        .iter()
        .find_map(|e| match e {
            Event::ElementActivated {
                element_instance_key,
                element_id,
                ..
            } if element_id == "ask" => Some(*element_instance_key),
            _ => None,
        })
        .expect("the body's `ask` user task element is active");
    let ask_task = activated
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated {
                user_task_key,
                element_id,
                ..
            } if element_id == "ask" => Some(*user_task_key),
            _ => None,
        })
        .expect("the body's `ask` user task was created");

    // Cancel the container's remaining instances while the body's human task is
    // still open.
    let events = engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        })
        .expect("cancel-remaining completes the container");

    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::ElementTerminated { element_instance_key, element_id, .. }
                if *element_instance_key == ask && element_id == "ask"
        )),
        "the open body user-task element instance is torn down (TERMINATED — cancelled, not completed; #1528 review), not orphaned; events: {events:?}"
    );
    // The parked human task inside the body must be explicitly cancelled, not
    // just its element instance completed — otherwise the `user_tasks` entry
    // stays `Created`, surfacing as an orphaned/open user task after the
    // container is cancelled (#872 cancel defect class).
    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::UserTaskCanceled { user_task_key, .. } if *user_task_key == ask_task
        )),
        "the open body user task is cancelled, not left orphaned in Created; events: {events:?}"
    );
    assert_eq!(
        engine.state().user_tasks[&ask_task].state,
        crate::state::UserTaskState::Canceled,
        "the body's user task ends Canceled after the container is cancelled (#872)"
    );
    assert!(engine.is_completed(inst), "the whole instance completes");
    assert!(
        engine
            .instance(inst)
            .map(|i| i.adhoc_instances.is_empty())
            .unwrap_or(true),
        "no ad-hoc runtime state leaks after cancelling an open subProcess tool"
    );
}

#[test]
fn adhoc_subprocess_tool_read_model_tree_nests_container_inner_tool_and_body() {
    // #872 read-model nesting: outer container -> inner instance -> subProcess
    // tool -> its body's leaves. The body's `ask` task hangs off the subProcess
    // tool, which hangs off the `#innerInstance`, which is scoped to the
    // container.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_with_embedded_subprocess_tool(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();

    let instance = engine.instance(inst).unwrap();
    let eik_of = |element_id: &str| -> Key {
        *instance
            .active
            .iter()
            .find(|(_, id)| id.as_str() == element_id)
            .map(|(k, _)| k)
            .unwrap_or_else(|| panic!("no active element instance for {element_id}"))
    };
    let scope_of = |eik: Key| -> Key { instance.scopes.get(&eik).copied().unwrap_or(0) };

    let ask = eik_of("ask");
    let review = eik_of("review");
    let inner = eik_of("agent#innerInstance");
    assert_eq!(
        scope_of(ask),
        review,
        "the body task hangs off the subProcess tool"
    );
    assert_eq!(
        scope_of(review),
        inner,
        "the subProcess tool hangs off its dedicated inner instance"
    );
    assert_eq!(
        scope_of(inner),
        container,
        "the inner instance is scoped to the ad-hoc container"
    );
}

#[test]
fn adhoc_output_collection_is_initialised_empty_on_activation() {
    // Zeebe parity (AdHocSubProcessProcessor.onActivate): a declared
    // `outputCollection` is seeded to an empty array as a *local* container
    // variable when the container activates — so the agent (and any FEEL that
    // reads it) sees `results = []` before a single tool has run. nano used to
    // materialise the collection only at completion, so mid-run it did not exist.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let container = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted")
        .element_instance_key;

    assert_eq!(
        container_output_collection(&engine, inst, container, "results"),
        Some(Value::List(vec![])),
        "outputCollection seeded to an empty array on activation, visible in the container scope",
    );
}

#[test]
fn adhoc_output_collection_grows_and_is_visible_during_the_run() {
    // Zeebe appends each completed element's `outputElement` to the local
    // `outputCollection` as it goes (beforeExecutionPathCompleted), so a
    // mid-run agent turn can inspect the accumulated results. nano used to keep
    // them in a hidden accumulator invisible until the container completed.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA"), activate_element("toolB")],
                ..Default::default()
            },
        ))
        .unwrap();
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    for (job, val) in tool_jobs.iter().zip(["A", "B"]) {
        let mut vars = BTreeMap::new();
        vars.insert("result".to_string(), Value::Str(val.to_string()));
        engine
            .apply_command(Command::complete_job_with(job.key, vars))
            .unwrap();
    }

    // The container has NOT completed yet (it is awaiting the agent's next turn),
    // but the collection is already visible and holds both tool outputs.
    assert!(
        !engine.is_completed(inst),
        "container still awaiting the agent"
    );
    let mut got = match container_output_collection(&engine, inst, container, "results") {
        Some(Value::List(v)) => v,
        other => panic!("expected a live outputCollection list mid-run, got {other:?}"),
    };
    got.sort_by_key(|v| match v {
        Value::Str(s) => s.clone(),
        _ => String::new(),
    });
    assert_eq!(
        got,
        vec![Value::Str("A".to_string()), Value::Str("B".to_string())],
        "outputCollection accumulates each tool's output as the run progresses",
    );
}

#[test]
fn adhoc_agent_cancel_remaining_instances_completes_container() {
    // An agent that immediately asks to cancel/stop completes the container
    // (v1: at a turn boundary there are no in-flight tools to cancel) and lets
    // the instance flow on to its end event.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                cancel_remaining_instances: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(engine.is_completed(inst), "cancel completes the container");
    assert!(
        engine
            .instance(inst)
            .map(|i| i.adhoc_instances.is_empty())
            .unwrap_or(true),
        "ad-hoc runtime state torn down on completion"
    );
}

#[test]
fn plain_job_completion_ignores_absent_adhoc_result() {
    // A completion of an ordinary (non-ad-hoc) service-task job carries no
    // ad-hoc result and resumes the token normally — the ad-hoc branch must not
    // intercept it.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "order");
    let job = engine
        .activate_jobs("payment", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.instance_key == inst)
        .unwrap();
    engine
        .apply_command(Command::complete_job(job.key))
        .unwrap();
    assert!(engine.is_completed(inst));
    assert!(engine
        .instance(inst)
        .map(|i| i.adhoc_instances.is_empty())
        .unwrap_or(true));
}

#[test]
fn adhoc_completion_condition_ends_the_loop_and_cancels_remaining_tools() {
    // The declared `<completionCondition>` is evaluated after each tool completes:
    // the first tool sets `done = true`, so the container completes at once —
    // without another agent turn — and cancels the still-running second tool.
    assert_eq!(
        adhoc_completion_condition_process().adhoc[0]
            .completion_condition
            .as_deref(),
        Some("=done = true"),
        "the ad-hoc container's completionCondition is parsed onto the catalog"
    );
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_completion_condition_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;

    // Turn 1: activate both tools.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA"), activate_element("toolB")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        2,
        "both tools active"
    );

    // Complete only toolA, returning `done = true`; the completion condition then
    // fires and the container completes, cancelling toolB.
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    let job_a = tool_jobs
        .iter()
        .find(|j| j.element_id == "toolA")
        .expect("toolA job");
    let mut vars = BTreeMap::new();
    vars.insert("done".to_string(), Value::Bool(true));
    vars.insert("result".to_string(), Value::Str("A".to_string()));
    let final_events = engine
        .apply_command(Command::complete_job_with(job_a.key, vars))
        .unwrap();

    assert!(
        engine.is_completed(inst),
        "completion condition ends the container after the first tool"
    );
    assert!(
        engine
            .instance(inst)
            .map(|i| i.adhoc_instances.is_empty())
            .unwrap_or(true),
        "ad-hoc runtime state torn down"
    );
    let results = final_events.iter().find_map(|e| match e {
        Event::VariablesUpdated { variables, .. } => variables.get("results").cloned(),
        _ => None,
    });
    assert_eq!(
        results,
        Some(Value::List(vec![Value::Str("A".to_string())])),
        "only the completed tool's output is collected; toolB was cancelled"
    );
}

#[test]
fn adhoc_completion_condition_eval_failure_raises_incident_with_message() {
    // A `<completionCondition>` that fails to evaluate (here: a FEEL type error,
    // `done + 1` over a boolean) is an EXTRACT_VALUE_ERROR incident on the
    // completing tool — never a silent "not yet" (#1398). The incident reason
    // must carry the wrapped failure MESSAGE ("Failed to evaluate completion
    // condition. …"): a regression that drops the message (e.g. deleting the
    // `message` field of the `expression::Failure` built in
    // `Engine::adhoc_completion_after_tool`) leaves operators an empty reason.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:completionCondition>=done + 1</bpmn:completionCondition>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();

    // Turn 1: activate toolA.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();

    // Complete toolA: evaluating `=done + 1` against its output (`done` a
    // boolean) fails, so the tool completion halts on an incident.
    let tool_a = engine
        .activate_jobs("tool", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolA")
        .expect("toolA job emitted");
    let events = engine
        .apply_command(Command::complete_job_with(
            tool_a.key,
            BTreeMap::from([("done".to_string(), Value::Bool(true))]),
        ))
        .unwrap();

    let reasons: Vec<&String> = events
        .iter()
        .filter_map(|e| match e {
            Event::IncidentRaised { reason, .. } => Some(reason),
            _ => None,
        })
        .collect();
    assert_eq!(reasons.len(), 1, "exactly one incident, got {events:?}");
    assert!(
        reasons[0].starts_with("Failed to evaluate completion condition. "),
        "the incident reason carries the wrapped completion-condition failure \
         message, got {:?}",
        reasons[0]
    );
    assert!(
        reasons[0].contains("=done + 1"),
        "the incident reason keeps the underlying evaluation failure (which \
         names the offending expression), got {:?}",
        reasons[0]
    );
    assert!(
        !engine.is_completed(inst),
        "the failed tool completion parks"
    );
}

#[test]
fn adhoc_completion_condition_cancel_remaining_defaults_true() {
    // The BPMN `cancelRemainingInstances` attribute defaults to `true`, so a
    // container that omits it cancels remaining tools on a fulfilled condition.
    assert!(
        adhoc_completion_condition_process().adhoc[0].cancel_remaining_instances,
        "cancelRemainingInstances defaults to true when the attribute is absent"
    );
    // And an explicit `false` is parsed onto the catalog.
    assert!(
        !adhoc_completion_condition_defer_process().adhoc[0].cancel_remaining_instances,
        "cancelRemainingInstances=\"false\" is parsed onto the catalog"
    );
}

#[test]
fn adhoc_completion_condition_defers_when_cancel_remaining_is_false() {
    // The declared `<completionCondition>` fires after toolA sets `done = true`,
    // but `cancelRemainingInstances="false"` defers container completion: toolB
    // keeps running, and the container completes only once toolB drains — with
    // BOTH tools' outputs collected (nothing cancelled).
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_completion_condition_defer_process(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;

    // Turn 1: activate both tools.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA"), activate_element("toolB")],
                ..Default::default()
            },
        ))
        .unwrap();

    // Complete toolA with `done = true`: the completion condition fires, but with
    // cancelRemainingInstances=false the container defers — it stays active with
    // toolB still running and the fulfilment latched.
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 60_000, 0);
    let job_a = tool_jobs
        .iter()
        .find(|j| j.element_id == "toolA")
        .expect("toolA job")
        .clone();
    let job_b = tool_jobs
        .iter()
        .find(|j| j.element_id == "toolB")
        .expect("toolB job")
        .clone();
    let mut vars_a = BTreeMap::new();
    vars_a.insert("done".to_string(), Value::Bool(true));
    vars_a.insert("result".to_string(), Value::Str("A".to_string()));
    engine
        .apply_command(Command::complete_job_with(job_a.key, vars_a))
        .unwrap();

    assert!(
        !engine.is_completed(inst),
        "the container defers completion while toolB is still running"
    );
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .expect("ad-hoc container still active (deferred)")
        .clone();
    assert_eq!(
        adhoc.active.len(),
        1,
        "toolB is still active (not cancelled)"
    );
    assert!(
        adhoc.completion_condition_fulfilled,
        "the fulfilled completion condition is latched while deferring"
    );

    // Complete toolB: no active children remain, so the deferred container now
    // completes — collecting toolB's output as well.
    let mut vars_b = BTreeMap::new();
    vars_b.insert("result".to_string(), Value::Str("B".to_string()));
    let final_events = engine
        .apply_command(Command::complete_job_with(job_b.key, vars_b))
        .unwrap();

    assert!(
        engine.is_completed(inst),
        "the container completes once its last outstanding tool drains"
    );
    assert!(
        engine
            .instance(inst)
            .map(|i| i.adhoc_instances.is_empty())
            .unwrap_or(true),
        "ad-hoc runtime state torn down after deferred completion"
    );
    let results = final_events.iter().find_map(|e| match e {
        Event::VariablesUpdated { variables, .. } => variables.get("results").cloned(),
        _ => None,
    });
    assert_eq!(
        results,
        Some(Value::List(vec![
            Value::Str("A".to_string()),
            Value::Str("B".to_string()),
        ])),
        "both tools' outputs are collected; the deferred toolB was not cancelled"
    );
}

#[test]
fn adhoc_tool_io_mapping_applies_inputs_on_activation_and_outputs_on_completion() {
    let proc = adhoc_tool_io_process();
    let tool = proc.adhoc[0]
        .tools
        .iter()
        .find(|t| t.element_id == "toolA")
        .unwrap();
    assert_eq!(
        tool.io.inputs.len(),
        1,
        "tool input mapping retained on catalog"
    );
    assert_eq!(
        tool.io.outputs.len(),
        1,
        "tool output mapping retained on catalog"
    );

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(proc)).unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            BTreeMap::from([("base".to_string(), Value::Int(1))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;

    // Turn 1: activate toolA. Its input mapping `=base + 1` should resolve `n = 2`
    // local to the tool's own scope.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();
    let child = *engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap()
        .active
        .iter()
        .next()
        .expect("toolA active");
    let local = engine
        .instance(inst)
        .unwrap()
        .scope_variables
        .get(&child)
        .cloned()
        .unwrap_or_default();
    assert_eq!(
        local.get("n"),
        Some(&Value::Int(2)),
        "input mapping evaluated into the tool's local scope"
    );

    // Complete toolA returning `result = "ok"`; the output mapping projects
    // `status = "ok"` into the container scope, which satisfies the completion
    // condition and ends the container.
    let job = engine
        .activate_jobs("tool", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolA")
        .unwrap();
    engine
        .apply_command(Command::complete_job_with(
            job.key,
            BTreeMap::from([("result".to_string(), Value::Str("ok".to_string()))]),
        ))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "output-mapped `status` satisfies the completion condition"
    );
}

#[test]
fn adhoc_agent_completion_flag_with_activations_is_rejected() {
    // Zeebe parity (#614 gap 4): asserting `isCompletionConditionFulfilled`
    // while ALSO returning activate-element instructions is contradictory. The
    // JOB_WORKER completion path rejects it with INVALID_ARGUMENT
    // (JobCompleteProcessor.checkAdHocSubProcessCompletionConditionNotFulfilled
    // ForElementActivation). nano previously silently superseded the
    // activations and completed the container; it now rejects the command so
    // the agent must resubmit a coherent turn.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;
    let err = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap_err();
    assert!(
        matches!(&err, EngineError::AdHocActivateWithCompletion { .. }),
        "completion flag + activations is rejected (INVALID_ARGUMENT parity), got {err:?}"
    );
    assert!(
        !engine.is_completed(inst),
        "the rejected command leaves the container running"
    );
    assert!(
        engine.activate_jobs("tool", "W", 10, 1_000, 0).is_empty(),
        "no tool was activated by the rejected turn"
    );
    let _ = container;
}

#[test]
fn adhoc_agent_completion_flag_alone_completes_and_cancels() {
    // The `isCompletionConditionFulfilled` flag on its own (no activations) ends
    // the loop: the container completes at once and any in-flight tool is
    // cancelled. This is the non-contradictory sibling of the rejection test
    // above.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "completion flag ends the container"
    );
    assert!(
        engine
            .instance(inst)
            .map(|i| i.adhoc_instances.is_empty())
            .unwrap_or(true),
        "runtime state torn down; no tool left active"
    );
    assert!(
        engine.activate_jobs("tool", "W", 10, 1_000, 0).is_empty(),
        "no tool job was created"
    );
    let _ = container;
}

#[test]
fn adhoc_declarative_activates_collection_elements_without_a_job() {
    // The defect class: a declarative (BPMN_TASK) ad-hoc container is parsed but
    // never executed — on `main` it is minted as a plain job (job type = its id)
    // and its `activeElementsCollection` is ignored, so no inner element runs.
    // On the branch it evaluates the collection and activates those elements
    // directly, minting no container job.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_declarative_process()))
        .unwrap();
    let inst = create_instance_with_vars(
        &mut engine,
        "p",
        BTreeMap::from([(
            "tools".to_string(),
            Value::List(vec![
                Value::Str("toolA".to_string()),
                Value::Str("toolB".to_string()),
            ]),
        )]),
    );

    // No job is minted for the container itself (it is declarative, not a job
    // worker). On `main` a "sub" job would exist here.
    assert!(
        engine.activate_jobs("sub", "W", 10, 1_000, 0).is_empty(),
        "a declarative ad-hoc container mints no job"
    );

    // Both collection elements activated immediately as real element instances
    // inside the container scope, each parked on its own `tool` job.
    let container = *engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .keys()
        .next()
        .expect("container runtime state registered");
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        2,
        "both named elements active with no agent turn"
    );
    assert!(
        !engine.is_completed(inst),
        "container parks while tools run"
    );

    // Drain the two tool jobs, each producing a `result`. When the last drains,
    // the declarative container completes (no agent job re-emitted), writes its
    // `outputCollection`, and takes its outgoing flow to the end event.
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(tool_jobs.len(), 2, "both named tools produced jobs");
    let mut final_events = Vec::new();
    for (job, val) in tool_jobs.iter().zip(["A", "B"]) {
        let mut vars = BTreeMap::new();
        vars.insert("result".to_string(), Value::Str(val.to_string()));
        final_events = engine
            .apply_command(Command::complete_job_with(job.key, vars))
            .unwrap();
    }
    assert!(
        engine.is_completed(inst),
        "container completes once its collection drains → instance done"
    );
    // No agent job is ever re-emitted for a declarative container.
    assert!(
        engine.activate_jobs("sub", "W", 10, 1_000, 0).is_empty(),
        "declarative container never re-emits a container job"
    );
    let results = final_events.iter().find_map(|e| match e {
        Event::VariablesUpdated { variables, .. } => variables.get("results").cloned(),
        _ => None,
    });
    let mut got = match results {
        Some(Value::List(v)) => v,
        other => panic!("expected outputCollection list, got {other:?}"),
    };
    got.sort_by_key(|v| match v {
        Value::Str(s) => s.clone(),
        _ => String::new(),
    });
    assert_eq!(
        got,
        vec![Value::Str("A".to_string()), Value::Str("B".to_string())],
        "outputCollection holds both tool results"
    );
}

#[test]
fn adhoc_declarative_empty_collection_completes_immediately() {
    // A declarative container whose collection evaluates to an empty list has
    // nothing to run and completes at once, flowing on to the end event — it must
    // not park forever waiting on a non-existent job.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_declarative_process()))
        .unwrap();
    let inst = create_instance_with_vars(
        &mut engine,
        "p",
        BTreeMap::from([("tools".to_string(), Value::List(vec![]))]),
    );
    assert!(
        engine.is_completed(inst),
        "an empty active-elements collection completes the container immediately"
    );
    assert!(
        engine.activate_jobs("tool", "W", 10, 1_000, 0).is_empty(),
        "no tool was activated"
    );
    assert!(
        engine.activate_jobs("sub", "W", 10, 1_000, 0).is_empty(),
        "no container job was minted"
    );
}

#[test]
fn adhoc_declarative_unknown_collection_ids_raise_an_incident() {
    // Zeebe `AdHocSubProcessProcessor` (BPMN_TASK variant): an id in the
    // `activeElementsCollection` that is not one of the container's inner
    // elements is an EXTRACT_VALUE_ERROR on the container — "... the given
    // elements [ghost] do not exist." — never silently dropped (#1398). Fixing
    // the collection and resolving activates the real element.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_declarative_process()))
        .unwrap();
    let inst = create_instance_with_vars(
        &mut engine,
        "p",
        BTreeMap::from([(
            "tools".to_string(),
            Value::List(vec![
                Value::Str("toolA".to_string()),
                Value::Str("ghost".to_string()),
            ]),
        )]),
    );
    assert!(
        engine.activate_jobs("tool", "W", 10, 1_000, 0).is_empty(),
        "no tool runs while the collection names an unknown element"
    );
    let incident = engine.active_incidents()[0].clone();
    assert_eq!(incident.kind, state::IncidentKind::ExtractValueError);
    assert!(
        incident
            .reason
            .contains("but the given elements [ghost] do not exist."),
        "{}",
        incident.reason
    );
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([(
                "tools".to_string(),
                Value::List(vec![Value::Str("toolA".to_string())]),
            )]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident.key))
        .unwrap();
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(tool_jobs.len(), 1, "exactly one tool ran");
    engine
        .apply_command(Command::complete_job(tool_jobs[0].key))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "container completes after its one tool"
    );
}

/// Red for #631: activating a nested `adHocSubProcess` tool must stand up a
/// real second-level container — its own agent job (`sub-agent-worker`), its own
/// registered ad-hoc scope, and its own seeded `outputCollection` — not a plain
/// opaque job. The nested container's completion then feeds the outer
/// container's `outputElement`/loop across the nesting boundary, and the outer
/// container completes normally.
#[test]
fn nested_adhoc_tool_stands_up_a_second_level_container_and_propagates_completion() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(nested_adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    // Outer container's agent job.
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("outer agent job emitted");
    let outer = agent.element_instance_key;

    // Turn 1: outer agent activates the nested `subagent` tool.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("subagent")],
                ..Default::default()
            },
        ))
        .unwrap();

    // The nested container is now an active tool of the outer container.
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&outer)
            .unwrap()
            .active
            .len(),
        1,
        "the nested container is active in the outer container"
    );

    // It must have minted its OWN agent job (second-level worker), and
    // registered its own ad-hoc scope with a seeded outputCollection.
    let sub_agent = engine
        .activate_jobs("sub-agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "subagent")
        .expect("nested container minted its own agent job (second level)");
    let nested = sub_agent.element_instance_key;
    assert!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .contains_key(&nested),
        "the nested container registered its own ad-hoc runtime scope"
    );
    assert_eq!(
        container_output_collection(&engine, inst, nested, "subResults"),
        Some(Value::List(vec![])),
        "the nested container seeded its own empty outputCollection"
    );

    // Second-level turn: the nested agent activates its `leaf` tool.
    engine
        .apply_command(Command::complete_job_with_result(
            sub_agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("leaf")],
                ..Default::default()
            },
        ))
        .unwrap();
    let leaf = engine
        .activate_jobs("leaf-tool", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "leaf")
        .expect("leaf tool job emitted inside the nested container");
    let mut leaf_vars = BTreeMap::new();
    leaf_vars.insert("leafOut".to_string(), Value::Str("deep".into()));
    engine
        .apply_command(Command::complete_job_with(leaf.key, leaf_vars))
        .unwrap();

    // The leaf output accumulated in the nested container's outputCollection.
    assert_eq!(
        container_output_collection(&engine, inst, nested, "subResults"),
        Some(Value::List(vec![Value::Str("deep".into())])),
        "leaf output accumulated in the nested container's collection"
    );

    // Second-level agent job re-emitted for the next turn; it signals done,
    // completing the nested container, whose completion feeds the OUTER
    // container's outputElement (=result) and loop.
    let sub_agent2 = engine
        .activate_jobs("sub-agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "subagent")
        .expect("nested agent job re-emitted");
    engine
        .apply_command(Command::complete_job_with_result(
            sub_agent2.key,
            {
                let mut m = BTreeMap::new();
                m.insert("result".to_string(), Value::Str("nested-done".into()));
                m
            },
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();

    // The nested container drained out of the outer container's active set.
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&outer)
            .unwrap()
            .active
            .len(),
        0,
        "the nested container completed and left the outer active set"
    );
    // The outer agent job re-emitted for its next turn.
    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("outer agent job re-emitted after nested tool completed");
    let final_events = engine
        .apply_command(Command::complete_job_with_result(
            agent2.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "outer container completed → instance done"
    );
    let results = final_events.iter().find_map(|e| match e {
        Event::VariablesUpdated { variables, .. } => variables.get("results").cloned(),
        _ => None,
    });
    assert_eq!(
        results,
        Some(Value::List(vec![Value::Str("nested-done".into())])),
        "the nested container's result fed the outer outputCollection across the boundary"
    );
}

/// #631 (read-model nesting): while a second-level tool runs, the element-
/// instance tree must nest correctly — leaf tool → its inner instance → nested
/// container → the nested container's inner instance → outer container. A flat
/// or mis-parented tree would break the console trace and Operate-parity audit
/// trail the ADR requires.
#[test]
fn nested_adhoc_read_model_element_tree_nests_correctly() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(nested_adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("outer agent job");
    let outer = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("subagent")],
                ..Default::default()
            },
        ))
        .unwrap();
    let sub_agent = engine
        .activate_jobs("sub-agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "subagent")
        .expect("nested agent job");
    let nested = sub_agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            sub_agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("leaf")],
                ..Default::default()
            },
        ))
        .unwrap();

    let instance = engine.instance(inst).unwrap();
    let eik_of = |element_id: &str| -> Key {
        *instance
            .active
            .iter()
            .find(|(_, id)| id.as_str() == element_id)
            .map(|(k, _)| k)
            .unwrap_or_else(|| panic!("no active element instance for {element_id}"))
    };
    let scope_of = |eik: Key| -> Key { instance.scopes.get(&eik).copied().unwrap_or(0) };

    let leaf = eik_of("leaf");
    let nested_inner = eik_of("subagent#innerInstance");
    let outer_inner = eik_of("agent#innerInstance");

    assert_eq!(
        scope_of(leaf),
        nested_inner,
        "leaf hangs off its inner instance"
    );
    assert_eq!(
        scope_of(nested_inner),
        nested,
        "the leaf's inner instance is scoped to the nested container"
    );
    assert_eq!(
        scope_of(nested),
        outer_inner,
        "the nested container hangs off its own inner instance in the outer container"
    );
    assert_eq!(
        scope_of(outer_inner),
        outer,
        "the nested container's inner instance is scoped to the outer container"
    );
}

/// #631 (cancel propagation across the boundary): a nested container whose
/// `<completionCondition>` fires cancels its remaining second-level tools, then
/// completes and feeds the outer container's loop — its still-running tool is
/// not orphaned and the outer container advances.
#[test]
fn nested_adhoc_completion_condition_cancels_remaining_and_feeds_parent() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(nested_adhoc_cancel_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("outer agent job");
    let outer = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("subagent")],
                ..Default::default()
            },
        ))
        .unwrap();
    let sub_agent = engine
        .activate_jobs("sub-agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "subagent")
        .expect("nested agent job");
    let nested = sub_agent.element_instance_key;

    // Nested agent activates BOTH leaves in one turn.
    engine
        .apply_command(Command::complete_job_with_result(
            sub_agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("leaf1"), activate_element("leaf2")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&nested)
            .unwrap()
            .active
            .len(),
        2,
        "both nested leaves active"
    );

    // Drain only leaf1: its output makes the nested completionCondition true, so
    // the nested container cancels leaf2 and completes — crossing the boundary
    // into the outer container.
    let leaf_jobs = engine.activate_jobs("leaf-tool", "W", 10, 1_000, 0);
    let leaf1 = leaf_jobs
        .iter()
        .find(|j| j.element_id == "leaf1")
        .expect("leaf1 job");
    let mut vars = BTreeMap::new();
    vars.insert("leafOut".to_string(), Value::Str("x".into()));
    vars.insert("done".to_string(), Value::Bool(true));
    engine
        .apply_command(Command::complete_job_with(leaf1.key, vars))
        .unwrap();

    // The nested container is gone (completed) and left the outer active set.
    assert!(
        !engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .contains_key(&nested),
        "the nested container completed and dropped its runtime state"
    );
    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&outer)
            .unwrap()
            .active
            .len(),
        0,
        "the nested container left the outer active set (cancel crossed the boundary)"
    );
    assert_eq!(
        container_output_collection(&engine, inst, outer, "results"),
        Some(Value::List(vec![Value::Bool(true)])),
        "the cancelled nested container still fed the outer outputElement"
    );
    // The nested container's OWN `outputCollection` (`subResults`) is an internal
    // detail of the nested scope — it must NOT leak across the nesting boundary
    // into the enclosing scope. Its result crosses only via the parent's
    // outputElement (`results`, asserted above). Before the fix, completing the
    // nested container propagated `subResults` out of its scope, landing it in the
    // root instance variables (no ancestor scope defines it).
    assert!(
        !engine
            .instance(inst)
            .unwrap()
            .variables
            .contains_key("subResults"),
        "the nested container's internal outputCollection did not leak into the root scope"
    );
    assert_eq!(
        container_output_collection(&engine, inst, outer, "subResults"),
        None,
        "the nested container's internal outputCollection did not leak into the outer scope"
    );

    // The outer agent job re-emitted; complete the run.
    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("outer agent job re-emitted");
    engine
        .apply_command(Command::complete_job_with_result(
            agent2.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(engine.is_completed(inst), "instance completes");
}

/// #631 (parent cancels a nested tool): when the OUTER container completes with
/// `cancelRemainingInstances=true` while a NESTED ad-hoc container tool is still
/// active, the nested container must be torn down RECURSIVELY — its own active
/// descendants (second-level tools + their jobs) cancelled, its element instance
/// completed, and its `adhoc_instances` runtime state dropped (`AdHocCompleted`).
/// Before the fix the outer cancel loop treated the nested container as a leaf
/// tool (`cancel_mi_child_events`), orphaning the nested container's leaf job +
/// element instance and leaking its ad-hoc state (no `AdHocCompleted`).
#[test]
fn nested_adhoc_parent_cancel_recursively_tears_down_nested_container() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(nested_adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    // Outer agent activates the nested `subagent` tool.
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("outer agent job");
    let outer = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("subagent")],
                ..Default::default()
            },
        ))
        .unwrap();

    // Nested agent activates its `leaf` tool, which mints a leaf job left
    // in-flight (never completed).
    let sub_agent = engine
        .activate_jobs("sub-agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "subagent")
        .expect("nested agent job");
    let nested = sub_agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            sub_agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("leaf")],
                ..Default::default()
            },
        ))
        .unwrap();
    let leaf_job = engine
        .activate_jobs("leaf-tool", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "leaf")
        .expect("leaf tool job in-flight inside the nested container");
    let leaf = leaf_job.element_instance_key;
    assert!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .contains_key(&nested),
        "nested container active before the parent cancels"
    );

    // Cancel the OUTER container's remaining instances while the nested container
    // (and its leaf) are still running.
    let events = engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: outer,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        })
        .expect("cancel-remaining completes the outer container");

    // The nested container's ad-hoc runtime state was dropped (recursive
    // teardown), not left dangling.
    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::AdHocCompleted { container_key, cancelled, .. }
                if *container_key == nested && *cancelled
        )),
        "the nested container emitted AdHocCompleted (its ad-hoc state was dropped); events: {events:?}"
    );
    // The nested container's leaf descendant's job was cancelled — not orphaned.
    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::JobCanceled { job_key, .. } if *job_key == leaf_job.key
        )),
        "the nested container's in-flight leaf job was cancelled; events: {events:?}"
    );
    // The leaf descendant's element instance was terminated (cancelled, not
    // completed — #1528 review) — not left orphaned in the read-model
    // element-instance tree.
    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::ElementTerminated { element_instance_key, element_id, .. }
                if *element_instance_key == leaf && element_id == "leaf"
        )),
        "the nested container's leaf element instance was terminated; events: {events:?}"
    );
    assert!(engine.is_completed(inst), "the whole instance completes");
    assert!(
        engine
            .instance(inst)
            .map(|i| i.adhoc_instances.is_empty())
            .unwrap_or(true),
        "no ad-hoc runtime state leaks after the recursive cancel"
    );
}

/// #631 robustness (Copilot review, PR #863): the recursive cancel helper
/// `cancel_adhoc_active_child` also tears down the dedicated inner wrapper
/// instance each tool hangs off. That inner instance's `scopes` mapping can
/// linger after it has already left `active` (been completed), in which case its
/// element id no longer resolves. Emitting `ElementCompleting`/`ElementCompleted`
/// with an EMPTY element_id in that case corrupts downstream element aggregates —
/// so the teardown must be skipped when the id can't be resolved (mirroring the
/// defensive skip on the `ModifyInstance` termination path). Before the fix the
/// inner teardown used `element_id_of_instance(..).unwrap_or_default()`, emitting
/// a completion for an id of `""`.
#[test]
fn nested_adhoc_cancel_child_skips_already_completed_inner_instance() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(nested_adhoc_agent_process()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    // Outer agent activates the nested `subagent` tool (which hangs off a
    // dedicated `agent#innerInstance` wrapper instance).
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("outer agent job");
    let outer = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("subagent")],
                ..Default::default()
            },
        ))
        .unwrap();
    let sub_agent = engine
        .activate_jobs("sub-agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "subagent")
        .expect("nested agent job");
    let nested = sub_agent.element_instance_key;

    // The inner wrapper the nested tool hangs off.
    let inner = engine.scope_of(inst, nested);
    assert_ne!(inner, 0, "nested tool hangs off a dedicated inner instance");
    assert_ne!(
        inner, outer,
        "the inner wrapper is distinct from the container"
    );

    // Simulate that inner wrapper having ALREADY been torn down: drop it from
    // `active` (so its element id no longer resolves) while its `scopes` mapping
    // still resolves it — the exact state the old `unwrap_or_default()` mishandled.
    engine
        .state
        .instances
        .get_mut(&inst)
        .unwrap()
        .active
        .remove(&inner);
    assert!(
        engine.element_id_of_instance(inst, inner).is_none(),
        "inner wrapper is no longer active"
    );
    assert_eq!(
        engine.scope_of(inst, nested),
        inner,
        "but its scopes mapping still resolves it"
    );

    let events = engine.cancel_adhoc_active_child(inst, outer, nested, None);

    // No element-completion event may carry an empty element_id.
    assert!(
        !events.iter().any(|e| matches!(
            e,
            Event::ElementCompleting { element_id, .. } | Event::ElementCompleted { element_id, .. }
                if element_id.is_empty()
        )),
        "no element-completion event carries an empty element_id; events: {events:?}"
    );
    // And it must not fabricate a completion for the already-gone inner instance.
    assert!(
        !events.iter().any(|e| matches!(
            e,
            Event::ElementCompleted { element_instance_key, .. } if *element_instance_key == inner
        )),
        "the already-completed inner instance is not torn down again; events: {events:?}"
    );
}

/// Issue #1159 (red/green): activating a `callActivity` as an ad-hoc tool must
/// INSTANTIATE its called process (propagating the mapped input), wait for it,
/// and apply the tool's output mapping to what the child ACTUALLY produced —
/// instead of the old bug where the call activity was activated but its child
/// process was never started, so no child instance/job/incident was created and
/// the output mapping manufactured an all-null `{status: null, summary: null}`.
#[test]
fn adhoc_call_activity_tool_spawns_child_and_maps_its_real_output() {
    let mut engine = Engine::new();
    for def in adhoc_agent_with_call_activity_tool() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance_with(
            "parent",
            vars(&[("askedAbout", Value::Str("a mortgage".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    // Turn 1: the agent activates the call-activity tool. This must SPAWN the
    // child process (its `probe-child` job appears) rather than pass straight
    // through — and the tool child must stay ACTIVE while the child runs.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("CallSpecialist")],
                ..Default::default()
            },
        ))
        .unwrap();

    assert_eq!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .len(),
        1,
        "the call-activity tool child stays active while its spawned child runs"
    );

    let child_jobs = engine.activate_jobs("probe-child", "W", 10, 1_000, 0);
    assert_eq!(
        child_jobs.len(),
        1,
        "activating a call-activity tool instantiates the called process \
         (a `probe-child` job is minted) — the #1159 bug minted zero"
    );
    let child_job = &child_jobs[0];
    assert_eq!(
        child_job.variables.get("customerRequest"),
        Some(&Value::Str("a mortgage".into())),
        "the tool's input mapping (askedAbout -> customerRequest) crossed into \
         the spawned child"
    );

    // The container must NOT have re-emitted the agent job yet — it parks on the
    // in-flight child, exactly like it parks on an open user-task tool.
    assert!(
        engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .is_empty(),
        "the container waits for the child; no premature agent re-emit"
    );

    // The specialist child answers.
    engine
        .apply_command(Command::complete_job_with(
            child_job.key,
            vars(&[
                ("status", Value::Str("resolved".into())),
                ("summary", Value::Str("Monthly payment is $1,516.".into())),
            ]),
        ))
        .unwrap();

    // The tool child drained, and the child's REAL output flowed through the
    // tool's output mapping into `toolCallResult` and the container's
    // `outputCollection` — no all-null result.
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert_eq!(
        adhoc.active.len(),
        0,
        "the call-activity tool drained once its child completed"
    );

    let expected = Value::Map(std::collections::BTreeMap::from([
        ("status".to_string(), Value::Str("resolved".into())),
        (
            "summary".to_string(),
            Value::Str("Monthly payment is $1,516.".into()),
        ),
    ]));
    assert_eq!(
        container_output_collection(&engine, inst, container, "toolCallResults"),
        Some(Value::List(vec![expected.clone()])),
        "the container's outputCollection carries the child's real result, not \
         a manufactured {{status: null, summary: null}}"
    );

    // Turn 2: the agent's re-emitted job sees the tool's REAL result in its
    // working memory (`toolCallResult`, the io-output projection into the
    // container scope) — the "parent's toolCallResult" the issue tracks — instead
    // of a manufactured `{status: null, summary: null}`. The agent then signals
    // completion and the container (and parent instance) complete.
    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-emitted after the tool drained");
    assert_eq!(
        agent2.variables.get("toolCallResult"),
        Some(&expected),
        "the tool's output mapping projected the child's real result for the agent"
    );
    engine
        .apply_command(Command::complete_job_with_result(
            agent2.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(engine.is_completed(inst), "the parent instance completed");
}

/// Issue #1159 (Copilot review round 2): the call-activity tool's output mapping
/// must be evaluated EXACTLY ONCE, against the child's real produced variables —
/// not once in the bridge and again in the shared completion leaf. A double pass
/// double-applies chained mappings, so the container's `outputElement`-collected
/// result and its projected `toolCallResult` disagree. Both must equal the
/// single-pass projection `{status: "resolved", summary: null}` (the second
/// mapping's `summaryCopy` is a sibling target, absent from the child view).
#[test]
fn adhoc_call_activity_tool_output_mapping_evaluated_once_for_chained_mappings() {
    let mut engine = Engine::new();
    for def in adhoc_agent_with_chained_output_call_activity_tool() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance_with(
            "parent",
            vars(&[("askedAbout", Value::Str("a mortgage".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("CallSpecialist")],
                ..Default::default()
            },
        ))
        .unwrap();

    let child_jobs = engine.activate_jobs("probe-child", "W", 10, 1_000, 0);
    assert_eq!(child_jobs.len(), 1, "the called process was instantiated");
    engine
        .apply_command(Command::complete_job_with(
            child_jobs[0].key,
            vars(&[
                ("status", Value::Str("resolved".into())),
                ("summary", Value::Str("Monthly payment is $1,516.".into())),
            ]),
        ))
        .unwrap();

    // Single-pass projection: `summaryCopy` is a sibling output target, NOT a
    // child variable, so the second mapping's `summary: summaryCopy` resolves to
    // null. A double evaluation would instead see the seeded `summaryCopy` and
    // manufacture the real summary here.
    let single_pass = Value::Map(std::collections::BTreeMap::from([
        ("status".to_string(), Value::Str("resolved".into())),
        ("summary".to_string(), Value::Null),
    ]));

    // The container's `outputElement` (`=toolCallResult`) collected exactly the
    // single-pass projection...
    assert_eq!(
        container_output_collection(&engine, inst, container, "toolCallResults"),
        Some(Value::List(vec![single_pass.clone()])),
        "outputElement collected the single-pass projection"
    );

    // ...and the `toolCallResult` projected into the container (the agent's next
    // working memory) AGREES with it — the double-eval bug made these diverge.
    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-emitted after the tool drained");
    assert_eq!(
        agent2.variables.get("toolCallResult"),
        Some(&single_pass),
        "the projected toolCallResult agrees with the collected outputElement \
         (single evaluation, no double-applied chained mapping)"
    );
    engine
        .apply_command(Command::complete_job_with_result(
            agent2.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(engine.is_completed(inst), "the parent instance completed");
}

/// Issue #1159 (Copilot review round 3): the single-pass output projection must
/// be preserved through the CHAINED-FLOW hand-off too, not only the leaf path. A
/// `callActivity` tool that chains into a follow-up sibling early-returns from
/// `complete_adhoc_tool` into `continue_adhoc_inner_flow` before the leaf's
/// output-mapping match — so if the precomputed projection is not threaded
/// through, the hand-off re-evaluates the SAME chained mappings against the
/// seeded tool scope and double-applies them. The follow-up `toolB` reads the
/// container-scoped `toolCallResult`; it must equal the single-pass projection
/// `{status: "resolved", summary: null}` (its `summaryCopy` is a sibling target,
/// absent from the child view), not the double-applied `summary: "Monthly…"`.
#[test]
fn adhoc_call_activity_tool_output_mapping_single_pass_through_chained_flow() {
    let mut engine = Engine::new();
    for def in adhoc_agent_with_chained_flow_call_activity_tool() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let _inst = engine
        .apply_command(Command::create_instance_with(
            "parent",
            vars(&[("askedAbout", Value::Str("a mortgage".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");

    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("CallSpecialist")],
                ..Default::default()
            },
        ))
        .unwrap();

    let child_jobs = engine.activate_jobs("probe-child", "W", 10, 1_000, 0);
    assert_eq!(child_jobs.len(), 1, "the called process was instantiated");
    engine
        .apply_command(Command::complete_job_with(
            child_jobs[0].key,
            vars(&[
                ("status", Value::Str("resolved".into())),
                ("summary", Value::Str("Monthly payment is $1,516.".into())),
            ]),
        ))
        .unwrap();

    let single_pass = Value::Map(std::collections::BTreeMap::from([
        ("status".to_string(), Value::Str("resolved".into())),
        ("summary".to_string(), Value::Null),
    ]));

    // The follow-up `toolB` chained into existence and reads the container-scoped
    // projection the hand-off seeded. It must be the single-pass value — a
    // re-evaluation in the hand-off would have double-applied `summaryCopy` and
    // manufactured a non-null `summary` here.
    let tool_b = engine
        .activate_jobs("toolB-type", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolB")
        .expect("toolB chained from CallSpecialist's completed flow");
    assert_eq!(
        tool_b.variables.get("toolCallResult"),
        Some(&single_pass),
        "the chained-flow hand-off projected the single-pass toolCallResult \
         (no double-applied chained mapping across the hand-off)"
    );
}

/// Issue #1159 (coverage for the propagate-`true` branches): with
/// `propagateAllParentVariables=true` the child sees a parent variable that no
/// input mapping named (`sharedContext`), and with `propagateAllChildVariables=true`
/// a raw variable the child produced (`childOnly`) crosses back into the
/// container scope — while the tool's output mapping still projects the real
/// result. The existing spawn test exercises both flags OFF, so this guards the
/// separate default/`true` seed + merge behaviour of the new `activate_adhoc_tool`
/// arm.
#[test]
fn adhoc_call_activity_tool_propagates_parent_and_child_variables() {
    let mut engine = Engine::new();
    for def in adhoc_agent_with_propagating_call_activity_tool() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance_with(
            "parent",
            vars(&[
                ("askedAbout", Value::Str("a mortgage".into())),
                ("sharedContext", Value::Str("branch-42".into())),
            ]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("CallSpecialist")],
                ..Default::default()
            },
        ))
        .unwrap();

    let child_jobs = engine.activate_jobs("probe-child", "W", 10, 1_000, 0);
    assert_eq!(child_jobs.len(), 1, "the called process is instantiated");
    let child_job = &child_jobs[0];
    assert_eq!(
        child_job.variables.get("customerRequest"),
        Some(&Value::Str("a mortgage".into())),
        "the tool's input mapping crossed into the spawned child"
    );
    assert_eq!(
        child_job.variables.get("sharedContext"),
        Some(&Value::Str("branch-42".into())),
        "propagateAllParentVariables=true crossed the un-mapped parent variable \
         into the child"
    );

    engine
        .apply_command(Command::complete_job_with(
            child_job.key,
            vars(&[
                ("status", Value::Str("resolved".into())),
                ("summary", Value::Str("Monthly payment is $1,516.".into())),
                ("childOnly", Value::Str("scratch".into())),
            ]),
        ))
        .unwrap();

    let expected = Value::Map(std::collections::BTreeMap::from([
        ("status".to_string(), Value::Str("resolved".into())),
        (
            "summary".to_string(),
            Value::Str("Monthly payment is $1,516.".into()),
        ),
    ]));
    assert_eq!(
        container_output_collection(&engine, inst, container, "toolCallResults"),
        Some(Value::List(vec![expected.clone()])),
        "the output mapping still projects the child's real result"
    );

    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-emitted after the tool drained");
    assert_eq!(
        agent2.variables.get("toolCallResult"),
        Some(&expected),
        "the tool's output projection is visible to the re-emitted agent"
    );
    assert_eq!(
        agent2.variables.get("childOnly"),
        Some(&Value::Str("scratch".into())),
        "propagateAllChildVariables=true merged the child's raw variable back \
         into the container scope"
    );
}

/// Issue #1159 (cancellation defect class): a `callActivity` tool drives a
/// distinct CHILD PROCESS INSTANCE that hangs off the tool element, not off the
/// parent instance's active tokens. Cancelling the ad-hoc container while that
/// child is still running must TERMINATE the linked child (and cancel its jobs),
/// not leave the callee running after the ad-hoc token is gone — the generic
/// post-command `cascade_cancel_children` sweep only reaps children of a
/// *terminated* instance, and here the parent instance stays ALIVE (a parallel
/// `hold` branch keeps it running), so the tool-local teardown must reap it.
#[test]
fn adhoc_cancel_remaining_terminates_a_running_call_activity_tool_child() {
    let mut engine = Engine::new();
    for def in adhoc_agent_with_call_activity_tool_and_keepalive() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance_with(
            "parent",
            vars(&[("askedAbout", Value::Str("a mortgage".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let container = agent.element_instance_key;

    let activated = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("CallSpecialist")],
                ..Default::default()
            },
        ))
        .unwrap();
    let child_key = activated
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated {
                instance_key,
                process_id,
                ..
            } if process_id == "child" => Some(*instance_key),
            _ => None,
        })
        .expect("the call-activity tool spawned a child process instance");
    let child_job = engine
        .activate_jobs("probe-child", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("the spawned child minted its job");

    // Cancel the container's remaining instances while the child is still live.
    engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        })
        .expect("cancel-remaining completes the container");

    assert_eq!(
        engine.instance(child_key).unwrap().state,
        crate::state::ProcessInstanceState::Terminated,
        "the linked call-activity child is terminated, not left running after the \
         ad-hoc token is cancelled"
    );
    assert_eq!(
        engine.state().jobs[&child_job.key].state,
        crate::state::JobState::Canceled,
        "the child's job is cancelled, not left orphaned/activatable"
    );
    assert!(
        engine
            .activate_jobs("probe-child", "W", 10, 1_000, 0)
            .is_empty(),
        "no child job survives the cancellation"
    );
    assert!(
        !engine.is_completed(inst),
        "the parent instance stays ALIVE (its `hold` branch is still open) — the \
         leak is only observable because `cascade_cancel_children` cannot reap the \
         child of a still-live parent"
    );
}

#[test]
fn adhoc_call_activity_tool_output_failure_preserves_child_result_for_redrive() {
    let mut engine = Engine::new();
    for def in adhoc_agent_with_failing_output_call_activity_tool() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance("parent"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("CallSpecialist")],
                ..Default::default()
            },
        ))
        .unwrap();
    let child_job = engine
        .activate_jobs("probe-child", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("the called process is instantiated");
    engine
        .apply_command(Command::complete_job_with(
            child_job.key,
            vars(&[("status", Value::Str("resolved".into()))]),
        ))
        .unwrap();

    let active = engine.active_incidents();
    assert_eq!(
        active.len(),
        1,
        "the failing output mapping parks one incident"
    );
    assert_eq!(
        active[0].kind,
        state::IncidentKind::IoMapping,
        "a call-activity tool output-mapping failure raises IO_MAPPING_ERROR"
    );
    match &active[0].redrive {
        Some(state::IoMappingRedrive::CallActivityCompletion { child_variables }) => {
            assert_eq!(
                child_variables.get("status"),
                Some(&Value::Str("resolved".into())),
                "the gone child's real result is captured on the incident redrive, \
                 not lost to a generic Completion redrive"
            );
        }
        other => panic!("expected CallActivityCompletion redrive, got {other:?}"),
    }
    assert!(
        !engine.is_completed(inst),
        "the tool must not complete while its output mapping is unresolved"
    );

    // Resolving an unfixable mapping re-projects the captured child result — which
    // fails again — so it stays parked, rather than routing `Step::Complete` into
    // `complete_adhoc_tool` and silently completing the tool with a wrong answer.
    let incident_key = engine.incidents()[0].key;
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let active = engine.active_incidents();
    assert_eq!(
        active.len(),
        1,
        "the unfixable output mapping re-raises (context-preserving redrive), not \
         a silent wrong completion"
    );
    assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
    assert!(!engine.is_completed(inst), "still parked after resolve");
}

#[test]
fn adhoc_call_activity_tool_preserves_chained_input_projection_across_spawn_retry() {
    // The clean first spawn projects the chain single-pass: `y = <x>`, and
    // `z = <y>` reads the ORIGINAL (empty) view, so `z` is null.
    let clean = chained_input_child_seed(true);
    assert_eq!(
        clean.get("y"),
        Some(&Value::Str("seed".into())),
        "clean spawn: y = <x>",
    );
    assert_eq!(
        clean.get("z"),
        Some(&Value::Null),
        "clean spawn: z reads the original (empty) view, so it is exactly null \
         (asserted explicitly so a stray non-null value can't become a \
         non-diagnostic baseline for the retry comparison below)",
    );

    // The respawn after a recoverable spawn incident must reproduce the SAME seed
    // — not re-project `z` against the mutated child scope (which now carries the
    // first pass's applied `y`, making `z = <y>` non-null). This is the #1176
    // defect: without preserving the single-pass projection, `z` would become
    // `"seed"` on the retry.
    let respawned = chained_input_child_seed(false);
    assert_eq!(
        respawned.get("z"),
        clean.get("z"),
        "the respawn seed's z must match the clean first-spawn seed \
         (single-pass projection preserved, not re-evaluated against the mutated \
         child scope)",
    );
    assert_eq!(
        respawned.get("y"),
        clean.get("y"),
        "the respawn seed's y must match the clean first-spawn seed",
    );
}

/// Issue #1508 regression — the ad-hoc-container branch: an interrupting
/// boundary firing while the container's OWN agent job is parked on a
/// `JobNoRetries` incident must RESOLVE that incident on the container root,
/// not leave it ACTIVE on the completed container. `terminate_subprocess_scope`
/// resolves only *descendant* incidents, never the scope root's.
#[test]
fn interrupting_boundary_on_adhoc_resolves_the_container_root_incident() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_with_interrupting_message_boundary(),
        ))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("customerId", Value::Str("C1".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // Activate the container's agent job, then fail it with no retries so the
    // container ROOT carries a JobNoRetries incident.
    let agent = engine
        .activate_jobs("probe-agent", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "Host")
        .expect("agent job emitted for the ad-hoc container");
    engine
        .apply_command(Command::fail_job(agent.key, 0, "boom"))
        .unwrap();
    assert_eq!(
        engine.active_incidents().len(),
        1,
        "JobNoRetries parked on the ad-hoc container root"
    );

    // The interrupting message boundary fires while the container carries that
    // incident: the failed agent job is cancelled and the root incident is
    // resolved — not left ACTIVE on the removed container.
    let fired = engine.correlate_message("probe-cancel", "C1", BTreeMap::new(), 0);
    assert!(
        fired
            .iter()
            .any(|e| matches!(e, Event::IncidentResolved { .. })),
        "the boundary resolves the incident on the container root (#1508)"
    );
    assert!(
        engine.active_incidents().is_empty(),
        "no ACTIVE incident remains on the completed container (#1508)"
    );
    assert!(
        engine.is_completed(inst),
        "the instance reaches EndInterrupted and completes"
    );
}

/// Issue #1508 follow-up — the error-catch branch must not RESURRECT the
/// caught container's own FAILED agent job. The agent job fails with zero
/// retries (a `JobNoRetries` incident on the container root), then an
/// externally activated tool throws a BPMN error caught by the container's
/// error boundary. Resolving the root incident used to reset the still-`Failed`
/// agent job to `Created`, leaving it activatable against a completed
/// container; it must be cancelled first.
#[test]
fn error_caught_at_adhoc_cancels_the_failed_agent_job_before_resolving() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="Host">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="probe-agent" />
              <zeebe:adHoc outputCollection="r" outputElement="=toolCallResult" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="Tool">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="probe-tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:boundaryEvent id="Bnd" attachedToRef="Host">
            <bpmn:errorEventDefinition errorRef="E" />
          </bpmn:boundaryEvent>
          <bpmn:endEvent id="EndNormal" />
          <bpmn:endEvent id="EndCaught" />
          <bpmn:sequenceFlow id="F1" sourceRef="s" targetRef="Host" />
          <bpmn:sequenceFlow id="F2" sourceRef="Host" targetRef="EndNormal" />
          <bpmn:sequenceFlow id="F3" sourceRef="Bnd" targetRef="EndCaught" />
        </bpmn:process>
        <bpmn:error id="E" errorCode="TOOL_ERR" />
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance("p"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    let agent = engine
        .activate_jobs("probe-agent", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "Host")
        .expect("agent job emitted for the ad-hoc container");
    engine
        .apply_command(Command::fail_job(agent.key, 0, "boom"))
        .unwrap();
    assert_eq!(engine.active_incidents().len(), 1);

    engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: agent.element_instance_key,
            activate_elements: vec![activate_element("Tool")],
            cancel_remaining: false,
        })
        .unwrap();
    let tool = engine
        .activate_jobs("probe-tool", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "Tool")
        .expect("tool job emitted");
    let events = engine
        .apply_command(Command::throw_job_error(tool.key, "TOOL_ERR", "bad"))
        .unwrap();

    let cancel_pos = events
        .iter()
        .position(|e| matches!(e, Event::JobCanceled { job_key, .. } if *job_key == agent.key))
        .expect("the failed agent job is cancelled when the container is caught");
    let resolve_pos = events
        .iter()
        .position(|e| matches!(e, Event::IncidentResolved { .. }))
        .expect("the root incident is resolved");
    assert!(cancel_pos < resolve_pos, "cancel precedes resolve");
    assert!(
        matches!(
            engine.job(agent.key).map(|j| &j.state),
            Some(crate::state::JobState::Canceled)
        ),
        "the agent job must stay Canceled, not be resurrected to Created"
    );
    assert!(
        engine
            .activate_jobs("probe-agent", "W", 10, 1_000, 0)
            .is_empty(),
        "no agent job is activatable against the completed container"
    );
    assert!(engine.active_incidents().is_empty());
    assert!(engine.is_completed(inst));
}

/// #1193 review: a user-task ad-hoc TOOL whose `versionTag`-bound form is
/// missing parks on a resolvable incident. Leaf tools live only in the
/// container's catalog (pruned from the executable graph), so the generic
/// activation-body retry could not see them: resolving cleared the incident
/// without ever creating the task, stranding the tool child active forever.
/// The catalog-aware retry must resume the SAME child and create its task.
#[test]
fn adhoc_user_task_tool_form_miss_resolution_creates_the_task() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="Host">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="probe-agent" />
            </bpmn:extensionElements>
            <bpmn:userTask id="InnerTask">
              <bpmn:extensionElements>
                <zeebe:userTask />
                <zeebe:formDefinition formId="tool-form" bindingType="versionTag" versionTag="v1" />
              </bpmn:extensionElements>
            </bpmn:userTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="Host" />
          <bpmn:sequenceFlow id="f2" sourceRef="Host" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance_with("p", vars(&[])))
        .unwrap();
    let agent = engine.activate_jobs("probe-agent", "W", 1, 1_000, 0);
    let activated = engine
        .apply_command(Command::complete_job_with_result(
            agent[0].key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("InnerTask")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(
        activated
            .iter()
            .all(|e| !matches!(e, Event::UserTaskCreated { .. })),
        "a form miss creates no task"
    );
    let incidents = engine.active_incidents();
    assert_eq!(incidents.len(), 1, "{incidents:?}");
    let (incident_key, child_key) = (incidents[0].key, incidents[0].element_instance_key);

    engine
        .apply_command(Command::DeployForms(vec![crate::command::FormResource {
            id: "tool-form".to_string(),
            resource_name: "tool-form.form".to_string(),
            schema: r#"{"id":"tool-form","components":[]}"#.to_string(),
            version_tag: Some("v1".to_string()),
        }]))
        .unwrap();
    let form_key = engine.state().forms["tool-form"].key;
    let resolved = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let created = resolved.iter().find_map(|e| match e {
        Event::UserTaskCreated {
            element_instance_key,
            form_key,
            ..
        } => Some((*element_instance_key, *form_key)),
        _ => None,
    });
    assert_eq!(
        created,
        Some((child_key, Some(form_key))),
        "resolution resumes the SAME tool child and creates its task: {resolved:?}"
    );
    assert!(
        resolved
            .iter()
            .all(|e| !matches!(e, Event::ElementActivated { .. })),
        "the parked child is resumed, never re-activated"
    );
    assert!(engine.active_incidents().is_empty());
}

/// #1537 review: an ad-hoc tool's `AdHocToolCompleted` appends to the
/// container's `outputCollection` in the SAME batch as the tool's output
/// mappings. A tool output mapping restoring `results=[]` must not be judged
/// "unchanged" against the committed (pre-append) `[]`: the append makes it
/// `[7]`, so the restoring write must be kept or the collection ends `[7]`.
#[test]
fn adhoc_tool_output_mapping_restoring_collection_after_append_is_kept() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=7" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
                <zeebe:ioMapping>
                  <zeebe:output source="=[]" target="results" />
                </zeebe:ioMapping>
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        container_output_collection(&engine, inst, container, "results"),
        Some(Value::List(vec![])),
        "collection seeded empty"
    );
    let tool = engine.activate_jobs("tool", "W", 10, 1_000, 0).remove(0);
    engine
        .apply_command(Command::complete_job_with(tool.key, BTreeMap::new()))
        .unwrap();
    assert_eq!(
        container_output_collection(&engine, inst, container, "results"),
        Some(Value::List(vec![])),
        "the tool's restoring output mapping must win over the same-batch append"
    );
}

/// #1712 review (r4642693352): a parent whose ONLY call activity is an ad-hoc
/// tool (pruned from `elements` into the `adhoc` catalog) can still own a live
/// child. Cancelling that parent must terminate the tool's child — the
/// post-command cascade's "can this instance own a child?" pruning must see
/// catalog-only call activities, not just `elements`.
#[test]
fn cancelling_a_parent_terminates_its_catalog_only_call_activity_child() {
    let mut engine = Engine::new();
    for def in adhoc_agent_with_call_activity_tool() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance_with(
            "parent",
            vars(&[("askedAbout", Value::Str("a mortgage".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");
    let activated = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("CallSpecialist")],
                ..Default::default()
            },
        ))
        .unwrap();
    let child_key = activated
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated {
                instance_key,
                process_id,
                ..
            } if process_id == "child" => Some(*instance_key),
            _ => None,
        })
        .expect("the call-activity tool spawned a child process instance");

    engine
        .apply_command(Command::cancel_instance(inst))
        .expect("cancel the parent");

    assert_eq!(
        engine.instance(child_key).unwrap().state,
        crate::state::ProcessInstanceState::Terminated,
        "the catalog-only call-activity child is terminated with its parent"
    );
    assert!(
        engine
            .activate_jobs("probe-child", "W", 10, 1_000, 0)
            .is_empty(),
        "no orphaned child job remains activatable"
    );
}

#[test]
fn adhoc_cancel_remaining_terminates_a_two_level_subprocess_tool_depth_first() {
    // #1528 review: a subprocess tool containing ANOTHER subprocess with an
    // active task must terminate depth-first — every element's TERMINATING
    // precedes all of its descendants' termination events and its TERMINATED
    // follows them (#1535), at every nesting level.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:subProcess id="review">
              <bpmn:startEvent id="r_s" />
              <bpmn:subProcess id="inner">
                <bpmn:startEvent id="i_s" />
                <bpmn:userTask id="ask" />
                <bpmn:endEvent id="i_e" />
                <bpmn:sequenceFlow id="if1" sourceRef="i_s" targetRef="ask" />
                <bpmn:sequenceFlow id="if2" sourceRef="ask" targetRef="i_e" />
              </bpmn:subProcess>
              <bpmn:endEvent id="r_e" />
              <bpmn:sequenceFlow id="rf1" sourceRef="r_s" targetRef="inner" />
              <bpmn:sequenceFlow id="rf2" sourceRef="inner" targetRef="r_e" />
            </bpmn:subProcess>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    engine.scope_scan_count.set(0);
    let events = engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        })
        .expect("cancel-remaining completes the container");
    // Scaling guard (#1528 review): the nested teardown builds its
    // parent → children index in ONE scope-map pass, never once per level.
    assert_eq!(
        engine.scope_scan_count.get(),
        1,
        "scope map rescanned per level"
    );
    let pos = |id: &str, terminating: bool| {
        events
            .iter()
            .position(|e| match e {
                Event::ElementTerminating { element_id, .. } if terminating => element_id == id,
                Event::ElementTerminated { element_id, .. } if !terminating => element_id == id,
                _ => false,
            })
            .unwrap_or_else(|| panic!("{id} terminating={terminating} missing; {events:?}"))
    };
    let order = [
        pos("review", true),
        pos("inner", true),
        pos("ask", true),
        pos("ask", false),
        pos("inner", false),
        pos("review", false),
    ];
    assert!(
        order.windows(2).all(|w| w[0] < w[1]),
        "depth-first termination order {order:?}; events: {events:?}"
    );
    assert!(engine.is_completed(inst));
}

/// #2118 review: a journal cut AFTER the ad-hoc call-activity tool bridge
/// seeded the tool child's scope (`ScopedVariablesUpdated`) but BEFORE its
/// `ElementCompleted` must not let the stranded-completion net replay the
/// retained release: re-running the bridge would evaluate the chained output
/// mappings against the already-seeded scope and change the result
/// (`summary` would become the child's summary instead of the healthy
/// single-pass `null`). The seed consumes the retained record, so the net
/// fails closed for this intermediate state.
#[test]
fn a_cut_after_the_adhoc_tool_seed_does_not_replay_the_retained_release() {
    let mut engine = Engine::new();
    let mut journal = Vec::new();
    for def in adhoc_agent_with_chained_output_call_activity_tool() {
        journal.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
    }
    journal.extend(
        engine
            .apply_command(Command::create_instance_with(
                "parent",
                vars(&[("askedAbout", Value::Str("a mortgage".into()))]),
            ))
            .unwrap(),
    );
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    journal.extend(
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    activate_elements: vec![activate_element("CallSpecialist")],
                    ..Default::default()
                },
            ))
            .unwrap(),
    );
    let child_jobs = engine.activate_jobs("probe-child", "W", 10, 1_000, 0);
    journal.extend(
        engine
            .apply_command(Command::complete_job_with(
                child_jobs[0].key,
                vars(&[
                    ("status", Value::Str("resolved".into())),
                    ("summary", Value::Str("Monthly payment is $1,516.".into())),
                ]),
            ))
            .unwrap(),
    );
    let call_eik = journal
        .iter()
        .find_map(|e| match e {
            Event::CallReleaseOutputsRetained {
                call_element_instance_key,
                ..
            } => Some(*call_element_instance_key),
            _ => None,
        })
        .expect("the tool child's output is retained");
    // The LAST write to the tool scope: the bridge's seed (input mappings
    // write it earlier, at activation).
    let cut = journal
        .iter()
        .rposition(|e| {
            matches!(e, Event::ScopedVariablesUpdated { scope_key, .. } if *scope_key == call_eik)
        })
        .expect("the bridge seeds the tool scope");
    assert!(
        journal[cut + 1..].iter().any(|e| matches!(e,
            Event::ElementCompleted { element_instance_key, .. } if *element_instance_key == call_eik)),
        "the cut precedes the tool's completion"
    );
    let mut replica = Engine::new();
    replica.apply_replayed_events(journal[..=cut].to_vec());
    assert_eq!(
        replica.stranded_completion_command(),
        None,
        "the net must not re-run the bridge over the seeded scope"
    );
}

/// #2118 review: an ordinary local variable write to the call activity's
/// scope (`SetVariables` emits `ScopedVariablesUpdated` there too) BEFORE the
/// release begins must not drop the retained child output — it may be the
/// only copy once the child shell is evicted. Only the release-specific
/// `CallReleaseStarted` marker consumes the record.
#[test]
fn a_local_variable_write_before_the_release_keeps_the_retained_output() {
    let mut engine = Engine::new();
    let mut journal = Vec::new();
    for def in adhoc_agent_with_chained_output_call_activity_tool() {
        journal.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
    }
    journal.extend(
        engine
            .apply_command(Command::create_instance_with(
                "parent",
                vars(&[("askedAbout", Value::Str("a mortgage".into()))]),
            ))
            .unwrap(),
    );
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    journal.extend(
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    activate_elements: vec![activate_element("CallSpecialist")],
                    ..Default::default()
                },
            ))
            .unwrap(),
    );
    let child_jobs = engine.activate_jobs("probe-child", "W", 10, 1_000, 0);
    journal.extend(
        engine
            .apply_command(Command::complete_job_with(
                child_jobs[0].key,
                vars(&[("status", Value::Str("resolved".into()))]),
            ))
            .unwrap(),
    );
    let (parent, call_eik) = journal
        .iter()
        .find_map(|e| match e {
            Event::CallReleaseOutputsRetained {
                instance_key,
                call_element_instance_key,
                ..
            } => Some((*instance_key, *call_element_instance_key)),
            _ => None,
        })
        .expect("the tool child's output is retained");
    let started = journal
        .iter()
        .position(|e| {
            matches!(e, Event::CallReleaseStarted { call_element_instance_key, .. }
                if *call_element_instance_key == call_eik)
        })
        .expect("the release marks its start");
    let mut prefix = journal[..started].to_vec();
    prefix.push(Event::ScopedVariablesUpdated {
        instance_key: parent,
        scope_key: call_eik,
        variables: vars(&[("note", Value::Str("operator edit".into()))]),
    });
    let mut replica = Engine::new();
    replica.apply_replayed_events(prefix);
    assert!(
        replica.state.pending_call_releases.contains_key(&call_eik),
        "a local variable write must not consume the retained release"
    );
    replica.apply_replayed_events(vec![Event::CallReleaseStarted {
        instance_key: parent,
        call_element_instance_key: call_eik,
    }]);
    assert!(
        !replica.state.pending_call_releases.contains_key(&call_eik),
        "the release-specific marker consumes it"
    );
}

/// #2390: an ad-hoc `outputElement` is appended one level down, inside the
/// container's `outputCollection`, so a tool result at the stored-depth limit
/// raises an incident instead of composing an unreadable collection; one level
/// shallower is accepted.
#[test]
fn adhoc_output_element_is_bounded_by_the_composed_collection_depth() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="Host">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=[result][1]" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="Host" />
          <bpmn:sequenceFlow id="f2" sourceRef="Host" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    for (extra, expect_incident) in [(0usize, true), (1, false)] {
        let mut deep = Value::Int(1);
        for _ in (1 + extra)..crate::model::MAX_STORED_VALUE_DEPTH {
            deep = Value::List(vec![deep]);
        }
        let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        engine
            .apply_command(Command::create_instance_with("p", vars(&[])))
            .unwrap();
        let agents = engine.activate_jobs("agent-worker", "W", 10, 1_000, 0);
        assert_eq!(agents.len(), 1);
        engine
            .apply_command(Command::complete_job_with_result(
                agents[0].key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    activate_elements: vec![activate_element("toolA")],
                    ..Default::default()
                },
            ))
            .unwrap();
        let tools = engine.activate_jobs("tool", "W", 10, 1_000, 0);
        assert_eq!(tools.len(), 1);
        engine
            .apply_command(Command::complete_job_with(
                tools[0].key,
                BTreeMap::from([("result".to_string(), deep)]),
            ))
            .unwrap();
        let active = engine.active_incidents();
        if expect_incident {
            assert_eq!(active.len(), 1, "{active:?}");
            assert!(
                active[0].reason.contains("maximum stored depth"),
                "{:?}",
                active[0].reason
            );
        } else {
            assert!(active.is_empty(), "{active:?}");
        }
    }
}

/// Issue #632: an ad-hoc tool with an attached boundary event. `interrupting`
/// selects `cancelActivity`. The boundary routes to `fallback`, a service task
/// inside the container (so the boundary path runs under the inner instance).
fn adhoc_tool_with_message_boundary(interrupting: bool, tool_kind: &str) -> ProcessDefinition {
    crate::bpmn::parse_bpmn(&adhoc_tool_with_message_boundary_xml(
        interrupting,
        tool_kind,
    ))
    .unwrap()
    .remove(0)
}

fn adhoc_tool_with_message_boundary_xml(interrupting: bool, tool_kind: &str) -> String {
    let tool = match tool_kind {
        "subprocess" => r#"<bpmn:subProcess id="review">
              <bpmn:startEvent id="r_s" />
              <bpmn:userTask id="ask"><bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements></bpmn:userTask>
              <bpmn:endEvent id="r_e" />
              <bpmn:sequenceFlow id="rf1" sourceRef="r_s" targetRef="ask" />
              <bpmn:sequenceFlow id="rf2" sourceRef="ask" targetRef="r_e" />
            </bpmn:subProcess>"#
            .to_string(),
        "user" => r#"<bpmn:userTask id="review"><bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements></bpmn:userTask>"#
            .to_string(),
        "call" => r#"<bpmn:callActivity id="review">
              <bpmn:extensionElements>
                <zeebe:calledElement processId="tool-child" propagateAllChildVariables="false" />
                <zeebe:ioMapping><zeebe:output source="=result" target="result" /></zeebe:ioMapping>
              </bpmn:extensionElements>
            </bpmn:callActivity>"#
            .to_string(),
        _ => r#"<bpmn:serviceTask id="review">
              <bpmn:extensionElements><zeebe:taskDefinition type="review-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>"#
            .to_string(),
    };
    format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            {tool}
            <bpmn:boundaryEvent id="tmo" attachedToRef="review" cancelActivity="{interrupting}">
              <bpmn:messageEventDefinition messageRef="M" />
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="fallback">
              <bpmn:extensionElements><zeebe:taskDefinition type="fallback-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="bf" sourceRef="tmo" targetRef="fallback" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:process id="tool-child">
          <bpmn:startEvent id="c_s" />
          <bpmn:serviceTask id="c_work">
            <bpmn:extensionElements><zeebe:taskDefinition type="child-type" /></bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="c_e" />
          <bpmn:sequenceFlow id="cf1" sourceRef="c_s" targetRef="c_work" />
          <bpmn:sequenceFlow id="cf2" sourceRef="c_work" targetRef="c_e" />
        </bpmn:process>
        <bpmn:message id="M" name="tool-timeout">
          <bpmn:extensionElements><zeebe:subscription correlationKey="=cid" /></bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#
    )
}

/// The `review` tool's own live work item, per host kind (#632): the user
/// task of a `user` tool, or the called child instance of a `call` tool.
fn tool_user_task(engine: &Engine) -> Option<&state::UserTask> {
    engine
        .state()
        .user_tasks
        .values()
        .find(|t| t.element_id == "review")
}

fn tool_child_instance(engine: &Engine) -> Option<(u64, state::ProcessInstanceState)> {
    engine
        .state()
        .instances
        .values()
        .find(|i| i.process_id == "tool-child")
        .map(|i| (i.key, i.state))
}

/// Drive #632: activate `review`, fire the boundary, run `fallback`, then let
/// the agent finish. Returns `(engine, inst, container)`.
fn run_adhoc_tool_boundary(interrupting: bool, tool_kind: &str) -> (Engine, u64, u64, Vec<Event>) {
    run_adhoc_tool_boundary_at(interrupting, tool_kind, true)
}

/// [`run_adhoc_tool_boundary`] with the #632 tool-boundary semantics on
/// (`CLUSTER_VERSION` 8) or off (an entry below it).
fn run_adhoc_tool_boundary_at(
    interrupting: bool,
    tool_kind: &str,
    adhoc_tool_boundaries: bool,
) -> (Engine, u64, u64, Vec<Event>) {
    let mut engine = Engine::new();
    engine.set_adhoc_tool_boundaries(adhoc_tool_boundaries);
    // Deploy every process (the `call` host's callee included).
    for def in crate::bpmn::parse_bpmn(&adhoc_tool_with_message_boundary_xml(
        interrupting,
        tool_kind,
    ))
    .unwrap()
    {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("cid", Value::Str("C1".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    let fired = engine.correlate_message("tool-timeout", "C1", BTreeMap::new(), 0);
    (engine, inst, container, fired)
}

/// #632 rolling upgrade: below `CLUSTER_VERSION` 8 a leaf tool does not arm
/// its own boundaries (the previous release never armed them), so the
/// message finds no boundary subscription and the tool keeps running, on
/// every tool host kind and for either interrupting flag.
#[test]
fn leaf_tool_boundaries_stay_unarmed_below_cluster_version_8() {
    for kind in ["service", "user", "call"] {
        for interrupting in [true, false] {
            let (engine, inst, container, fired) =
                run_adhoc_tool_boundary_at(interrupting, kind, false);
            assert!(
                !fired.iter().any(|e| matches!(
                    e,
                    Event::ElementActivated { element_id, .. } if element_id == "tmo"
                )),
                "[{kind}/{interrupting}] no boundary fires below version 8: {fired:?}"
            );
            let adhoc = engine
                .instance(inst)
                .unwrap()
                .adhoc_instances
                .get(&container)
                .unwrap();
            assert_eq!(adhoc.active.len(), 1, "[{kind}] the tool keeps running");
            let (_, _, _, fired_v8) = run_adhoc_tool_boundary_at(interrupting, kind, true);
            assert!(
                fired_v8.iter().any(|e| matches!(
                    e,
                    Event::ElementActivated { element_id, .. } if element_id == "tmo"
                )),
                "[{kind}/{interrupting}] the boundary fires at version 8: {fired_v8:?}"
            );
        }
    }
}

fn complete_fallback_job(engine: &mut Engine) {
    let fb = engine
        .activate_jobs("fallback-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("the boundary flow activates the fallback task");
    engine
        .apply_command(Command::complete_job_with_result(
            fb.key,
            vars(&[("result", Value::Str("fallback".into()))]),
            Default::default(),
        ))
        .unwrap();
}

#[test]
fn interrupting_boundary_on_an_adhoc_tool_releases_the_tool_and_lets_the_container_complete() {
    for kind in ["subprocess", "service", "user", "call"] {
        let (mut engine, inst, container, fired) = run_adhoc_tool_boundary(true, kind);
        match kind {
            "user" => assert_eq!(
                tool_user_task(&engine).map(|t| t.state),
                Some(state::UserTaskState::Canceled),
                "[user] the interrupted tool's own user task is cancelled"
            ),
            "call" => {
                assert_eq!(
                    tool_child_instance(&engine).map(|(_, s)| s),
                    Some(state::ProcessInstanceState::Terminated),
                    "[call] the interrupted tool's called child is terminated"
                );
                assert!(
                    engine
                        .activate_jobs("child-type", "W", 10, 1_000, 0)
                        .is_empty(),
                    "[call] no job of the terminated child stays activatable"
                );
            }
            _ => {}
        }
        assert!(
            fired.iter().any(|e| matches!(
                e,
                Event::SequenceFlowTaken { from, to, .. } if from == "tmo" && to == "fallback"
            )),
            "[{kind}] the interrupting boundary fires and takes its flow, got {fired:?}"
        );
        // The interrupted tool appended nothing to the outputCollection.
        assert!(
            !fired.iter().any(|e| matches!(
                e,
                Event::AdHocToolCompleted {
                    output: Some(_),
                    ..
                }
            )),
            "[{kind}] an interrupted tool contributes no output"
        );
        complete_fallback_job(&mut engine);
        let adhoc = engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap();
        assert!(
            adhoc.active.is_empty(),
            "[{kind}] the interrupted tool and its boundary path drained the active set"
        );
        assert_eq!(
            container_output_collection(&engine, inst, container, "results"),
            Some(Value::List(vec![Value::Str("fallback".into())])),
            "[{kind}] only the boundary path's output is collected"
        );
        // The agent is re-driven and can complete the container.
        let agent = engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .into_iter()
            .find(|j| j.element_id == "agent")
            .expect("agent job re-emitted after the boundary path drains");
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    completion_condition_fulfilled: true,
                    ..Default::default()
                },
            ))
            .unwrap();
        assert!(
            engine.is_completed(inst),
            "[{kind}] the container (and instance) completes"
        );
    }
}

#[test]
fn non_interrupting_boundary_on_an_adhoc_tool_spawns_a_path_while_the_tool_continues() {
    for kind in ["subprocess", "service", "user", "call"] {
        let (mut engine, inst, container, fired) = run_adhoc_tool_boundary(false, kind);
        assert!(
            fired.iter().any(|e| matches!(
                e,
                Event::SequenceFlowTaken { from, to, .. } if from == "tmo" && to == "fallback"
            )),
            "[{kind}] the non-interrupting boundary fires, got {fired:?}"
        );
        complete_fallback_job(&mut engine);
        // The tool is still running; finish it.
        if kind == "user" {
            let ut = tool_user_task(&engine)
                .filter(|t| t.state == state::UserTaskState::Created)
                .map(|t| t.key)
                .expect("[user] the tool's user task survives a non-interrupting boundary");
            engine
                .apply_command(Command::complete_user_task_with(
                    ut,
                    vars(&[("result", Value::Str("tool".into()))]),
                ))
                .unwrap();
        } else if kind == "call" {
            let (child, st) = tool_child_instance(&engine).expect("[call] child spawned");
            assert_eq!(
                st,
                state::ProcessInstanceState::Active,
                "[call] the called child survives a non-interrupting boundary"
            );
            let j = engine
                .activate_jobs("child-type", "W", 10, 1_000, 0)
                .into_iter()
                .next()
                .expect("[call] the child's job is still live");
            engine
                .apply_command(Command::complete_job_with_result(
                    j.key,
                    vars(&[("result", Value::Str("tool".into()))]),
                    Default::default(),
                ))
                .unwrap();
            assert!(engine.is_completed(child), "[call] the child completes");
        } else if kind == "subprocess" {
            let ut = engine
                .state()
                .user_tasks
                .values()
                .find(|t| t.element_id == "ask" && t.state == state::UserTaskState::Created)
                .map(|t| t.key)
                .expect("the tool body's user task survives a non-interrupting boundary");
            engine
                .apply_command(Command::complete_user_task_with(
                    ut,
                    vars(&[("result", Value::Str("tool".into()))]),
                ))
                .unwrap();
        } else {
            let j = engine
                .activate_jobs("review-type", "W", 10, 1_000, 0)
                .into_iter()
                .next()
                .expect("the tool job survives a non-interrupting boundary");
            engine
                .apply_command(Command::complete_job_with_result(
                    j.key,
                    vars(&[("result", Value::Str("tool".into()))]),
                    Default::default(),
                ))
                .unwrap();
        }
        let adhoc = engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap();
        assert!(adhoc.active.is_empty(), "[{kind}] everything drained");
        assert!(
            engine.state().message_subscriptions.values().all(|m| {
                m.element_id != "review" || m.state != state::MessageSubscriptionState::Open
            }),
            "[{kind}] completing the tool disarms its boundary subscription"
        );
        let results = container_output_collection(&engine, inst, container, "results");
        match results {
            Some(Value::List(v)) => assert!(
                v.contains(&Value::Str("tool".into())),
                "[{kind}] the tool's own output is collected, got {v:?}"
            ),
            other => panic!("[{kind}] expected an outputCollection, got {other:?}"),
        }
    }
}

/// #632 (triage red test): an interrupting TIMER boundary on an
/// embedded-subProcess tool fires, releases the tool (no output), and — with
/// no outgoing flow — completes the tool's execution path as a leaf, so the
/// agent is re-driven and the container can complete instead of hanging.
#[test]
fn interrupting_timer_boundary_on_a_subprocess_tool_does_not_hang_the_container() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:subProcess id="review">
              <bpmn:startEvent id="r_s" />
              <bpmn:userTask id="ask"><bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements></bpmn:userTask>
              <bpmn:endEvent id="r_e" />
              <bpmn:sequenceFlow id="rf1" sourceRef="r_s" targetRef="ask" />
              <bpmn:sequenceFlow id="rf2" sourceRef="ask" targetRef="r_e" />
            </bpmn:subProcess>
            <bpmn:boundaryEvent id="tmo" attachedToRef="review">
              <bpmn:timerEventDefinition><bpmn:timeDuration>PT1S</bpmn:timeDuration></bpmn:timerEventDefinition>
            </bpmn:boundaryEvent>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    let fired = engine
        .apply_command(Command::TriggerTimers { now: 1_000_000 })
        .unwrap();
    assert!(
        fired
            .iter()
            .any(|e| matches!(e, Event::AdHocToolCompleted { output: None, .. })),
        "the interrupted tool leaves the active set with no output, got {fired:?}"
    );
    assert!(
        engine
            .state()
            .user_tasks
            .values()
            .all(|t| t.element_id != "ask" || t.state != state::UserTaskState::Created),
        "the tool body's user task is cancelled"
    );
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert!(
        adhoc.active.is_empty(),
        "the container's active set drained"
    );
    assert_eq!(adhoc.iterations, 1, "the agent is re-driven");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-emitted");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "the container completes, no hang"
    );
}

/// #632: an ERROR boundary attached to a service-task tool catches the tool's
/// BPMN error (before the error escapes to the container) and routes its inner
/// flow to a follow-up tool.
#[test]
fn error_boundary_on_a_service_tool_catches_the_tool_error() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="tool">
              <bpmn:extensionElements><zeebe:taskDefinition type="tool-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="caught" attachedToRef="tool">
              <bpmn:errorEventDefinition errorRef="E" />
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="recover">
              <bpmn:extensionElements><zeebe:taskDefinition type="recover-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="bf" sourceRef="caught" targetRef="recover" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:error id="E" errorCode="TOOL_ERR" />
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("tool")],
                ..Default::default()
            },
        ))
        .unwrap();
    let tool = engine
        .activate_jobs("tool-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("tool job");
    let events = engine
        .apply_command(Command::throw_job_error(tool.key, "TOOL_ERR", "bad"))
        .unwrap();
    assert!(
        events.iter().any(|e| matches!(
            e,
            Event::SequenceFlowTaken { from, to, .. } if from == "caught" && to == "recover"
        )),
        "the tool's error boundary catches and routes to the follow-up, got {events:?}"
    );
    assert!(!engine.is_completed(inst));
    assert!(engine.active_incidents().is_empty());
    let recover = engine
        .activate_jobs("recover-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("follow-up tool job");
    engine
        .apply_command(Command::complete_job(recover.key))
        .unwrap();
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert!(adhoc.active.is_empty());
    assert_eq!(
        adhoc.iterations, 1,
        "the agent is re-driven once the path drains"
    );
}

/// #632 review: a `tool -> boundary` flow inside an ad-hoc container must be
/// rejected at deploy (pre-pruning), not captured as an inner flow that would
/// run the boundary's handler without its trigger firing.
#[test]
fn flow_into_a_boundary_on_an_adhoc_tool_is_rejected_at_deploy() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="review">
              <bpmn:extensionElements><zeebe:taskDefinition type="review-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="tmo" attachedToRef="review">
              <bpmn:messageEventDefinition messageRef="M" />
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="fallback">
              <bpmn:extensionElements><zeebe:taskDefinition type="fallback-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="bad" sourceRef="review" targetRef="tmo" />
            <bpmn:sequenceFlow id="bf" sourceRef="tmo" targetRef="fallback" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:message id="M" name="m">
          <bpmn:extensionElements><zeebe:subscription correlationKey="=cid" /></bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;
    let err = crate::bpmn::parse_bpmn(xml).unwrap_err();
    assert!(
        err.to_string()
            .contains("tmo must not be the target of a sequenceFlow"),
        "{err}"
    );
}

/// #632 review: a tool boundary's arming expression (here the message
/// correlation key) resolves against the ad-hoc container's local scope, not
/// the process root — a container-local `cid` shadows the root `cid`.
#[test]
fn adhoc_tool_boundary_arms_against_container_local_variables() {
    for kind in ["subprocess", "service"] {
        let mut engine = Engine::new();
        let def = adhoc_tool_with_message_boundary_local_cid(kind);
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        engine
            .apply_command(Command::create_instance_with(
                "p",
                vars(&[("cid", Value::Str("ROOT".into()))]),
            ))
            .unwrap();
        let agent = engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .into_iter()
            .find(|j| j.element_id == "agent")
            .expect("agent job");
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    activate_elements: vec![activate_element("review")],
                    ..Default::default()
                },
            ))
            .unwrap();
        let fired = engine.correlate_message("tool-timeout", "LOCAL", BTreeMap::new(), 0);
        assert!(
            fired.iter().any(|e| matches!(
                e,
                Event::SequenceFlowTaken { from, to, .. } if from == "tmo" && to == "fallback"
            )),
            "[{kind}] the boundary correlates on the container-local key, got {fired:?}"
        );
    }
}

fn adhoc_tool_with_message_boundary_local_cid(tool_kind: &str) -> ProcessDefinition {
    let base = adhoc_tool_with_message_boundary_xml(true, tool_kind);
    let xml = base.replace(
        r#"<zeebe:adHoc outputCollection="results" outputElement="=result" />"#,
        r#"<zeebe:adHoc outputCollection="results" outputElement="=result" />
              <zeebe:ioMapping><zeebe:input source="=&quot;LOCAL&quot;" target="cid" /></zeebe:ioMapping>"#,
    );
    assert_ne!(xml, base);
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

/// #632 review: a tool boundary's outgoing-flow condition is evaluated in the
/// container's local scope (the boundary runs in the tool's `#innerInstance`,
/// which is not itself a variable scope and must be walked through, not fall
/// back to root).
#[test]
fn adhoc_tool_boundary_flow_condition_sees_container_local_variables() {
    // `with_payload`: a nonempty message payload registers the boundary's own
    // scope; its parent must still be the container scope (#632 review).
    for (interrupting, with_payload) in [(true, false), (false, false), (true, true), (false, true)]
    {
        let base = adhoc_tool_with_message_boundary_xml(interrupting, "service");
        let xml = base
            .replace(
                r#"<zeebe:adHoc outputCollection="results" outputElement="=result" />"#,
                r#"<zeebe:adHoc outputCollection="results" outputElement="=result" />
              <zeebe:ioMapping><zeebe:input source="=&quot;LOCAL&quot;" target="flag" /></zeebe:ioMapping>"#,
            )
            .replace(
                r#"<bpmn:sequenceFlow id="bf" sourceRef="tmo" targetRef="fallback" />"#,
                r#"<bpmn:sequenceFlow id="bf" sourceRef="tmo" targetRef="fallback"><bpmn:conditionExpression>=flag = "LOCAL"</bpmn:conditionExpression></bpmn:sequenceFlow>"#,
            );
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(
                crate::bpmn::parse_bpmn(&xml).unwrap().remove(0),
            ))
            .unwrap();
        engine
            .apply_command(Command::create_instance_with(
                "p",
                vars(&[
                    ("cid", Value::Str("C1".into())),
                    ("flag", Value::Str("ROOT".into())),
                ]),
            ))
            .unwrap();
        let agent = engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .into_iter()
            .find(|j| j.element_id == "agent")
            .expect("agent job");
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    activate_elements: vec![activate_element("review")],
                    ..Default::default()
                },
            ))
            .unwrap();
        let payload = if with_payload {
            vars(&[("unrelated", Value::Int(1))])
        } else {
            BTreeMap::new()
        };
        let fired = engine.correlate_message("tool-timeout", "C1", payload, 0);
        assert!(
            fired.iter().any(|e| matches!(
                e,
                Event::SequenceFlowTaken { from, to, .. } if from == "tmo" && to == "fallback"
            )),
            "[interrupting={interrupting}, payload={with_payload}] the guarded flow sees the local flag, got {fired:?}"
        );
    }
}

/// #632 review: one signal interrupts two tools; `a`'s boundary continues
/// into `fallback`, `b`'s boundary is a leaf. Both boundary completions run in
/// the same command before `fallback` activates, so releasing `a` before
/// `fallback` joins the active set would let `b`'s leaf see the container
/// drained and re-emit the agent job early — and `fallback`'s completion would
/// then emit a second one. Exactly one agent job may exist after the signal,
/// and only once `fallback` completes.
#[test]
fn adhoc_broadcast_interrupting_tool_boundaries_count_queued_fallback() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=1" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="a">
              <bpmn:extensionElements><zeebe:taskDefinition type="a-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:serviceTask id="b">
              <bpmn:extensionElements><zeebe:taskDefinition type="b-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="ba" attachedToRef="a">
              <bpmn:signalEventDefinition signalRef="Sig" />
            </bpmn:boundaryEvent>
            <bpmn:boundaryEvent id="bb" attachedToRef="b">
              <bpmn:signalEventDefinition signalRef="Sig" />
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="fallback">
              <bpmn:extensionElements><zeebe:taskDefinition type="fallback-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="bf" sourceRef="ba" targetRef="fallback" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Sig" name="tool-signal" />
      </bpmn:definitions>"#;
    let agent_jobs = |events: &[Event]| {
        events
            .iter()
            .filter(
                |e| matches!(e, Event::JobCreated { job_type, .. } if job_type == "agent-worker"),
            )
            .count()
    };
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    engine
        .apply_command(Command::create_instance_with("p", BTreeMap::new()))
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("a"), activate_element("b")],
                ..Default::default()
            },
        ))
        .unwrap();
    let fired = engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    assert_eq!(
        agent_jobs(&fired),
        0,
        "the queued fallback is outstanding work: no agent job before it completes"
    );
    let fallback = engine
        .activate_jobs("fallback-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("fallback job");
    let drained = engine
        .apply_command(Command::complete_job(fallback.key))
        .unwrap();
    assert_eq!(
        agent_jobs(&drained),
        1,
        "exactly one agent re-drive once drained"
    );
}

/// #632 review: a definition deployed before tool boundaries were captured as
/// inner flows keeps the boundary -> tool flow in the boundary's executable
/// `outgoing` (snapshot restore / deployment replay preserve it). The boundary
/// handler must still run through that legacy representation.
#[test]
fn adhoc_tool_boundary_legacy_outgoing_flow_still_runs_handler() {
    for interrupting in [true, false] {
        let mut def = adhoc_tool_with_message_boundary(interrupting, "subprocess");
        let flow = {
            let ad = def
                .adhoc
                .iter_mut()
                .find(|d| d.container_id == "agent")
                .expect("container catalog");
            let i = ad
                .inner_flows
                .iter()
                .position(|f| f.from == "tmo")
                .expect("boundary inner flow");
            ad.inner_flows.remove(i)
        };
        let tmo = def
            .elements
            .get_mut("tmo")
            .expect("retained boundary element");
        assert!(tmo.outgoing.is_empty());
        tmo.outgoing.push(crate::model::SequenceFlow {
            id: None,
            to: flow.to.clone(),
            condition: flow.condition.clone(),
            is_default: false,
        });
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        engine
            .apply_command(Command::create_instance_with(
                "p",
                vars(&[("cid", Value::Str("C1".into()))]),
            ))
            .unwrap();
        let agent = engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .into_iter()
            .find(|j| j.element_id == "agent")
            .expect("agent job");
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    activate_elements: vec![activate_element("review")],
                    ..Default::default()
                },
            ))
            .unwrap();
        engine.correlate_message("tool-timeout", "C1", BTreeMap::new(), 0);
        assert!(
            engine
                .activate_jobs("fallback-type", "W", 10, 1_000, 0)
                .iter()
                .any(|j| j.element_id == "fallback"),
            "[interrupting={interrupting}] the legacy boundary flow runs the handler"
        );
    }
}

/// Shared driver for the #632 round-4 boundary regressions: deploys `xml`,
/// starts `p`, and has the agent activate `tools` in one turn.
fn start_adhoc_turn(xml: &str, tools: &[&str]) -> (Engine, u64) {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with("p", BTreeMap::new()))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("instance created");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: tools.iter().map(|t| activate_element(t)).collect(),
                ..Default::default()
            },
        ))
        .unwrap();
    (engine, inst)
}

fn agent_job_count(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::JobCreated { job_type, .. } if job_type == "agent-worker"))
        .count()
}

/// #632 review: one signal fires both a non-interrupting boundary (`na`,
/// continuing into `fallback`) and an interrupting leaf boundary (`ib`) on the
/// same tool. Whichever path runs (the interrupting boundary takes precedence
/// for one trigger), the agent is re-driven exactly once — never while a
/// spawned fallback is outstanding.
#[test]
fn adhoc_mixed_tool_boundaries_count_queued_non_interrupting_fallback() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=1" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="a">
              <bpmn:extensionElements><zeebe:taskDefinition type="a-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="na" attachedToRef="a" cancelActivity="false">
              <bpmn:signalEventDefinition signalRef="Sig" />
            </bpmn:boundaryEvent>
            <bpmn:boundaryEvent id="ib" attachedToRef="a">
              <bpmn:signalEventDefinition signalRef="Sig" />
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="fallback">
              <bpmn:extensionElements><zeebe:taskDefinition type="fallback-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="nf" sourceRef="na" targetRef="fallback" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Sig" name="tool-signal" />
      </bpmn:definitions>"#;
    let (mut engine, _inst) = start_adhoc_turn(xml, &["a"]);
    let fired = engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    // Whichever boundary path runs, the turn re-drives the agent exactly once:
    // never early (while a spawned fallback is outstanding) and never twice.
    let mut total = agent_job_count(&fired);
    if let Some(fallback) = engine
        .activate_jobs("fallback-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
    {
        assert_eq!(
            total, 0,
            "no agent job while the fallback is outstanding: {fired:?}"
        );
        total += agent_job_count(
            &engine
                .apply_command(Command::complete_job(fallback.key))
                .unwrap(),
        );
    }
    assert_eq!(total, 1, "exactly one agent re-drive once the turn drains");
}

/// #632 review: an interrupting tool boundary whose completion is parked on an
/// incident (here: a null completion condition) keeps the dead tool in the
/// active set while its scope mapping is gone. A sibling then satisfies the
/// condition with `cancelRemainingInstances=true`: the container's teardown
/// must reach the parked boundary path — the boundary, its `#innerInstance`
/// and its incident — instead of orphaning them.
#[test]
fn adhoc_cancel_remaining_tears_down_incident_parked_tool_boundary() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent" cancelRemainingInstances="true">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=1" />
            </bpmn:extensionElements>
            <bpmn:completionCondition>=done</bpmn:completionCondition>
            <bpmn:serviceTask id="a">
              <bpmn:extensionElements><zeebe:taskDefinition type="a-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:serviceTask id="b">
              <bpmn:extensionElements><zeebe:taskDefinition type="b-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="ib" attachedToRef="a">
              <bpmn:signalEventDefinition signalRef="Sig" />
            </bpmn:boundaryEvent>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Sig" name="tool-signal" />
      </bpmn:definitions>"#;
    let (mut engine, inst) = start_adhoc_turn(xml, &["a", "b"]);
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    assert_eq!(
        engine.active_incidents().len(),
        1,
        "the boundary completion parks on the null completion condition"
    );
    let b = engine
        .activate_jobs("b-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("b job");
    engine
        .apply_command(Command::complete_job_with(
            b.key,
            vars(&[("done", Value::Bool(true))]),
        ))
        .unwrap();
    assert!(
        engine.active_incidents().is_empty(),
        "the parked boundary's incident is resolved by the teardown: {:?}",
        engine.active_incidents()
    );
    let leftover: Vec<String> = engine
        .instance(inst)
        .map(|i| i.active.values().map(|e| e.to_string()).collect())
        .unwrap_or_default();
    assert!(
        leftover.is_empty(),
        "nothing of the parked boundary path survives the container: {leftover:?}"
    );
}

/// #632 review (human): an interrupting tool boundary completes, then the
/// container's evaluation (here: a null completion condition) raises an
/// incident. Resolving it must leave the interrupted tool out of
/// `adhoc.active`, re-activate no stale tool, and let the container complete.
fn adhoc_boundary_incident_resolution_releases_interrupted_tool(tool: &str, done: bool) {
    let tool_xml = match tool {
        "subprocess" => {
            r#"<bpmn:subProcess id="a">
              <bpmn:startEvent id="as" />
              <bpmn:serviceTask id="aw">
                <bpmn:extensionElements><zeebe:taskDefinition type="a-type" /></bpmn:extensionElements>
              </bpmn:serviceTask>
              <bpmn:endEvent id="ae" />
              <bpmn:sequenceFlow id="af1" sourceRef="as" targetRef="aw" />
              <bpmn:sequenceFlow id="af2" sourceRef="aw" targetRef="ae" />
            </bpmn:subProcess>"#
        }
        _ => {
            r#"<bpmn:serviceTask id="a">
              <bpmn:extensionElements><zeebe:taskDefinition type="a-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>"#
        }
    };
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=1" />
            </bpmn:extensionElements>
            <bpmn:completionCondition>=done</bpmn:completionCondition>
            {tool_xml}
            <bpmn:boundaryEvent id="ib" attachedToRef="a">
              <bpmn:signalEventDefinition signalRef="Sig" />
            </bpmn:boundaryEvent>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Sig" name="tool-signal" />
      </bpmn:definitions>"#
    );
    let (mut engine, inst) = start_adhoc_turn(&xml, &["a"]);
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    let incidents = engine.active_incidents();
    assert_eq!(incidents.len(), 1, "the container evaluation parks: {tool}");
    let incident_key = incidents[0].key;
    engine
        .apply_command(Command::SetVariables {
            scope_key: inst,
            variables: vars(&[("done", Value::Bool(done))]),
            local: false,
        })
        .unwrap();
    let resolved = engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();
    assert!(
        !resolved
            .iter()
            .any(|e| matches!(e, Event::JobCreated { job_type, .. } if job_type == "a-type")),
        "no stale tool is re-activated ({tool}): {resolved:?}"
    );
    assert!(
        engine.active_incidents().is_empty(),
        "incident resolved ({tool})"
    );
    let stale: Vec<_> = engine
        .instance(inst)
        .map(|i| {
            i.adhoc_instances
                .values()
                .flat_map(|a| a.active.iter().copied())
                .collect()
        })
        .unwrap_or_default();
    assert!(
        stale.is_empty(),
        "interrupted tool released ({tool}): {stale:?}"
    );
    if !done {
        // The turn drained: the agent is re-driven exactly once, and answering
        // it with completion lets the container complete.
        assert_eq!(agent_job_count(&resolved), 1, "agent re-driven ({tool})");
        engine
            .apply_command(Command::SetVariables {
                scope_key: inst,
                variables: vars(&[("done", Value::Bool(true))]),
                local: false,
            })
            .unwrap();
        let agent = engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .into_iter()
            .next()
            .expect("agent job");
        engine
            .apply_command(Command::complete_job(agent.key))
            .unwrap();
    }
    let leftover: Vec<String> = engine
        .instance(inst)
        .map(|i| i.active.values().map(|e| e.to_string()).collect())
        .unwrap_or_default();
    assert!(
        leftover.is_empty(),
        "the container completes ({tool}, done={done}): {leftover:?}"
    );
}

#[test]
fn adhoc_boundary_incident_resolution_releases_interrupted_service_tool() {
    adhoc_boundary_incident_resolution_releases_interrupted_tool("service", true);
    adhoc_boundary_incident_resolution_releases_interrupted_tool("service", false);
}

#[test]
fn adhoc_boundary_incident_resolution_releases_interrupted_subprocess_tool() {
    adhoc_boundary_incident_resolution_releases_interrupted_tool("subprocess", true);
    adhoc_boundary_incident_resolution_releases_interrupted_tool("subprocess", false);
}

/// #632 review: an interrupting LEAF boundary on an ad-hoc tool whose
/// re-emitted agent job fails to resolve (here its retries expression yields
/// a string) parks the container on an `AdHocAgentJob` incident. That
/// incident comes AFTER the boundary path completed, so the dead tool must be
/// released now: resolving it re-mints only the agent job, and a later turn
/// must find the container drained and let it complete.
#[test]
fn interrupting_leaf_tool_boundary_releases_the_tool_when_the_agent_job_incidents() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" retries="=r" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="review">
              <bpmn:extensionElements><zeebe:taskDefinition type="review-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="tmo" attachedToRef="review" cancelActivity="true">
              <bpmn:messageEventDefinition messageRef="M" />
            </bpmn:boundaryEvent>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:message id="M" name="tool-timeout">
          <bpmn:extensionElements><zeebe:subscription correlationKey="=cid" /></bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine.set_adhoc_tool_boundaries(true);
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("cid", Value::Str("C1".into())), ("r", Value::Int(3))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    // Break the agent job's retries expression before the boundary fires.
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("r".to_string(), Value::Str("bad".into()))]),
        ))
        .unwrap();
    engine.correlate_message("tool-timeout", "C1", BTreeMap::new(), 0);
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "{active:?}");
    assert!(
        matches!(
            active[0].redrive,
            Some(state::IoMappingRedrive::AdHocAgentJob)
        ),
        "{active:?}"
    );
    let incident_key = active[0].key;
    let adhoc_active = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap()
        .active
        .clone();
    assert!(
        adhoc_active.is_empty(),
        "dead tool released: {adhoc_active:?}"
    );

    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("r".to_string(), Value::Int(3))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-minted on resolution");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult::default(),
        ))
        .unwrap();
    assert!(engine.is_completed(inst), "the drained container completes");
}

/// #632 review: a fired NON-interrupting boundary whose own completion is
/// parked on a STEP_BUDGET_EXCEEDED incident still needs its tool's `#innerInstance` to route its
/// handler. Completing the host tool meanwhile must not tear that inner
/// instance down nor let the container drain (re-emitting the agent job while
/// the boundary's path is still outstanding). Resolving the incident then
/// runs the handler, and only once it drains is the agent re-driven. Covers a
/// leaf host (`complete_adhoc_tool`) and a host that chains into a follow-up
/// (`continue_adhoc_inner_flow`).
fn adhoc_parked_non_interrupting_boundary_keeps_its_path(chained: bool) {
    let chain = if chained {
        r#"<bpmn:serviceTask id="next">
              <bpmn:extensionElements><zeebe:taskDefinition type="next-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="nf" sourceRef="review" targetRef="next" />"#
    } else {
        ""
    };
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="review">
              <bpmn:extensionElements><zeebe:taskDefinition type="review-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            {chain}
            <bpmn:boundaryEvent id="na" attachedToRef="review" cancelActivity="false">
              <bpmn:signalEventDefinition signalRef="Sig" />
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="fallback">
              <bpmn:extensionElements><zeebe:taskDefinition type="fallback-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="bf" sourceRef="na" targetRef="fallback" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Sig" name="tool-signal" />
      </bpmn:definitions>"#
    );
    let (mut engine, inst) = start_adhoc_turn(&xml, &["review"]);
    // A spent budget parks the boundary's activation (STEP_BUDGET_EXCEEDED).
    engine.set_activation_budget_for_test(0);
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    let incidents = engine.active_incidents();
    assert_eq!(incidents.len(), 1, "the boundary activation parks");
    let incident_key = incidents[0].key;
    engine.set_activation_budget_for_test(crate::engine::step_budget::MAX_ACTIVATIONS_PER_COMMAND);
    // The host tool completes while its boundary is parked.
    let j = engine
        .activate_jobs("review-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("the tool job survives a non-interrupting boundary");
    let done = engine
        .apply_command(Command::complete_job_with_result(
            j.key,
            vars(&[("result", Value::Str("tool".into()))]),
            Default::default(),
        ))
        .unwrap();
    assert_eq!(
        agent_job_count(&done),
        0,
        "the agent is not re-driven while the boundary path is pending: {done:?}"
    );
    let inner_alive = engine.instance(inst).unwrap().active.values().any(|id| {
        id.ends_with(crate::engine::ADHOC_INNER_INSTANCE_ID_POSTFIX) && id.starts_with("agent")
    });
    assert!(inner_alive, "the parked boundary's inner instance survives");
    if chained {
        let n = engine
            .activate_jobs("next-type", "W", 10, 1_000, 0)
            .into_iter()
            .next()
            .expect("the chain continues");
        let out = engine
            .apply_command(Command::complete_job_with_result(
                n.key,
                vars(&[("result", Value::Str("tool".into()))]),
                Default::default(),
            ))
            .unwrap();
        assert_eq!(agent_job_count(&out), 0, "still pending: {out:?}");
    }
    let resolved = engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();
    assert!(engine.active_incidents().is_empty(), "resolved");
    assert_eq!(agent_job_count(&resolved), 0, "fallback outstanding");
    let fb = engine
        .activate_jobs("fallback-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("resolving routes the boundary's handler");
    let drained = engine
        .apply_command(Command::complete_job_with_result(
            fb.key,
            vars(&[("result", Value::Str("fallback".into()))]),
            Default::default(),
        ))
        .unwrap();
    assert_eq!(agent_job_count(&drained), 1, "agent re-driven once drained");
    let i = engine.instance(inst).unwrap();
    assert!(
        i.adhoc_instances.values().all(|a| a.active.is_empty()),
        "every path drained"
    );
    let inners: Vec<_> = i
        .active
        .values()
        .filter(|id| id.ends_with(crate::engine::ADHOC_INNER_INSTANCE_ID_POSTFIX))
        .collect();
    assert!(inners.is_empty(), "no orphaned inner instance: {inners:?}");
    let container = *i.adhoc_instances.keys().next().expect("container");
    match container_output_collection(&engine, inst, container, "results") {
        Some(Value::List(v)) => {
            assert!(v.contains(&Value::Str("tool".into())), "host output: {v:?}");
            assert!(
                v.contains(&Value::Str("fallback".into())),
                "handler output: {v:?}"
            );
        }
        other => panic!("expected an outputCollection, got {other:?}"),
    }
}

#[test]
fn adhoc_parked_non_interrupting_boundary_keeps_its_leaf_host_path() {
    adhoc_parked_non_interrupting_boundary_keeps_its_path(false);
}

#[test]
fn adhoc_parked_non_interrupting_boundary_keeps_its_chained_host_path() {
    adhoc_parked_non_interrupting_boundary_keeps_its_path(true);
}

/// #632 review: a parked non-interrupting boundary resumed AFTER its host
/// completed, whose handler activation itself fails (an unresolvable job
/// type), raises a container incident instead of `AdHocToolActivated`. That
/// incident is outstanding work in the same batch: the agent must not be
/// re-driven until the repaired handler drains, and then exactly once.
#[test]
fn adhoc_resumed_boundary_failed_handler_does_not_redrive_agent_early() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="review">
              <bpmn:extensionElements><zeebe:taskDefinition type="review-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="na" attachedToRef="review" cancelActivity="false">
              <bpmn:signalEventDefinition signalRef="Sig" />
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="fallback">
              <bpmn:extensionElements><zeebe:taskDefinition type="=fbType" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="bf" sourceRef="na" targetRef="fallback" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Sig" name="tool-signal" />
      </bpmn:definitions>"#;
    let (mut engine, inst) = start_adhoc_turn(xml, &["review"]);
    engine.set_activation_budget_for_test(0);
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    let incident_key = engine.active_incidents()[0].key;
    engine.set_activation_budget_for_test(crate::engine::step_budget::MAX_ACTIVATIONS_PER_COMMAND);
    let j = engine
        .activate_jobs("review-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("tool job");
    let done = engine
        .apply_command(Command::complete_job_with_result(
            j.key,
            vars(&[("result", Value::Str("tool".into()))]),
            Default::default(),
        ))
        .unwrap();
    assert_eq!(agent_job_count(&done), 0, "{done:?}");
    let resolved = engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();
    assert_eq!(
        agent_job_count(&resolved),
        0,
        "a failed handler activation is outstanding work: {resolved:?}"
    );
    let incidents = engine.active_incidents();
    assert_eq!(incidents.len(), 1, "the handler activation parks");
    let handler_incident = incidents[0].key;
    engine
        .apply_command(Command::SetVariables {
            scope_key: inst,
            variables: vars(&[("fbType", Value::Str("fallback-type".into()))]),
            local: false,
        })
        .unwrap();
    let repaired = engine
        .apply_command(Command::ResolveIncident {
            incident_key: handler_incident,
        })
        .unwrap();
    assert_eq!(agent_job_count(&repaired), 0, "{repaired:?}");
    let fb = engine
        .activate_jobs("fallback-type", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("the repaired handler runs");
    let drained = engine
        .apply_command(Command::complete_job_with_result(
            fb.key,
            vars(&[("result", Value::Str("fallback".into()))]),
            Default::default(),
        ))
        .unwrap();
    assert_eq!(agent_job_count(&drained), 1, "agent re-driven exactly once");
}

/// #632 review: `cancelRemainingInstances` while a LIVE host tool's fired
/// non-interrupting boundary is parked on an incident. The boundary is a
/// sibling of the host under the tool's `#innerInstance`, so tearing down only
/// the host's subtree would orphan the boundary and its incident, blocking
/// process completion. The container's teardown must cancel it too.
#[test]
fn cancel_remaining_tears_down_a_live_hosts_parked_boundary_sibling() {
    cancel_remaining_live_host_parked_sibling(true);
}

/// The live-host sibling sweep is #632 semantics: with `adhoc_tool_boundaries`
/// off (a pre-version-8 entry) the teardown must emit exactly what a
/// previous-release replica does — no boundary termination, no incident
/// resolution — or upgraded and old replicas diverge (#632 review).
#[test]
fn cancel_remaining_live_host_sibling_sweep_is_gated_in_legacy_mode() {
    cancel_remaining_live_host_parked_sibling(false);
}

fn cancel_remaining_live_host_parked_sibling(adhoc_tool_boundaries: bool) {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="review">
              <bpmn:extensionElements><zeebe:taskDefinition type="review-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="na" attachedToRef="review" cancelActivity="false">
              <bpmn:signalEventDefinition signalRef="Sig" />
            </bpmn:boundaryEvent>
            <bpmn:serviceTask id="fallback">
              <bpmn:extensionElements><zeebe:taskDefinition type="fallback-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="bf" sourceRef="na" targetRef="fallback" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Sig" name="tool-signal" />
      </bpmn:definitions>"#;
    let (mut engine, inst) = start_adhoc_turn(xml, &["review"]);
    engine.set_adhoc_tool_boundaries(adhoc_tool_boundaries);
    engine.set_activation_budget_for_test(0);
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    assert_eq!(engine.active_incidents().len(), 1, "the boundary parks");
    engine.set_activation_budget_for_test(crate::engine::step_budget::MAX_ACTIVATIONS_PER_COMMAND);
    let container = *engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .keys()
        .next()
        .expect("container");
    engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        })
        .expect("cancel-remaining completes the container");
    if !adhoc_tool_boundaries {
        // Previous-release behaviour: the sibling is not swept.
        assert_eq!(
            engine.active_incidents().len(),
            1,
            "legacy: no sibling sweep"
        );
        return;
    }
    assert!(
        engine.active_incidents().is_empty(),
        "the parked boundary's incident is resolved by the teardown"
    );
    assert!(engine.is_completed(inst), "the instance completes");
}

/// #2881 (the #2871 reviewer's exact case): an interrupting boundary on an
/// ad-hoc tool completes — either as a leaf boundary or after its handler path
/// (`fallback`) drains — and only THEN the container's next agent-job creation
/// raises an incident (its retries expression yields a string). Resolving it
/// must leave the interrupted tool out of `adhoc.active`, re-activate no stale
/// tool, and let the container drain and complete. Covers every tool host kind
/// (leaf service/user/call and the subprocess body).
fn agent_job_incident_after_tool_boundary_releases_the_tool(tool_kind: &str, with_path: bool) {
    let label = format!("{tool_kind}, with_path={with_path}");
    let mut xml = adhoc_tool_with_message_boundary_xml(true, tool_kind).replace(
        r#"<zeebe:taskDefinition type="agent-worker" />"#,
        r#"<zeebe:taskDefinition type="agent-worker" retries="=r" />"#,
    );
    assert!(
        xml.contains(r#"retries="=r""#),
        "[{label}] retries injected"
    );
    if !with_path {
        xml = xml.replace(
            r#"<bpmn:sequenceFlow id="bf" sourceRef="tmo" targetRef="fallback" />"#,
            "",
        );
    }
    let mut engine = Engine::new();
    engine.set_adhoc_tool_boundaries(true);
    for def in crate::bpmn::parse_bpmn(&xml).unwrap() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("cid", Value::Str("C1".into())), ("r", Value::Int(3))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    // Break the agent job's retries expression before the boundary fires.
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("r".to_string(), Value::Str("bad".into()))]),
        ))
        .unwrap();
    let fired = engine.correlate_message("tool-timeout", "C1", BTreeMap::new(), 0);
    assert!(
        fired.iter().any(|e| matches!(
            e,
            Event::ElementActivated { element_id, .. } if element_id == "tmo"
        )),
        "[{label}] the interrupting boundary fires: {fired:?}"
    );
    if with_path {
        assert!(
            engine.active_incidents().is_empty(),
            "[{label}] no agent job (nor incident) while the handler is outstanding"
        );
        complete_fallback_job(&mut engine);
    }
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "[{label}] {active:?}");
    assert!(
        matches!(
            active[0].redrive,
            Some(state::IoMappingRedrive::AdHocAgentJob)
        ),
        "[{label}] the agent-job creation parks: {active:?}"
    );
    let incident_key = active[0].key;
    let adhoc_active = |engine: &Engine| {
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .get(&container)
            .unwrap()
            .active
            .clone()
    };
    assert!(
        adhoc_active(&engine).is_empty(),
        "[{label}] interrupted tool released before resolution: {:?}",
        adhoc_active(&engine)
    );

    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("r".to_string(), Value::Int(3))]),
        ))
        .unwrap();
    let resolved = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(
        !resolved.iter().any(|e| matches!(
            e,
            Event::ElementActivated { element_id, .. } if element_id == "review"
        )),
        "[{label}] no stale tool is re-activated: {resolved:?}"
    );
    assert_eq!(
        agent_job_count(&resolved),
        1,
        "[{label}] resolution re-mints exactly the agent job"
    );
    assert!(
        engine.active_incidents().is_empty(),
        "[{label}] incident resolved"
    );
    assert!(
        adhoc_active(&engine).is_empty(),
        "[{label}] interrupted tool stays released after resolution: {:?}",
        adhoc_active(&engine)
    );
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-minted on resolution");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "[{label}] the drained container (and instance) completes"
    );
}

#[test]
fn agent_job_incident_after_an_interrupting_tool_boundary_releases_the_tool() {
    for kind in ["service", "subprocess", "user", "call"] {
        for with_path in [false, true] {
            agent_job_incident_after_tool_boundary_releases_the_tool(kind, with_path);
        }
    }
}

/// The AI Agent (ad-hoc, job-worker) shape of #2906: an inline-FEEL script-task
/// tool and a job-based service-task tool, both reporting through
/// `outputElement` the `toolCallResult` the agent seeds empty per tool call.
fn ai_agent_tool_process(script_outputs: &str) -> ProcessDefinition {
    ai_agent_tool_process_with(script_outputs, "")
}

/// [`ai_agent_tool_process`] with `job_io` placed in the service tool
/// `JobTool`'s extension elements (e.g. a `<zeebe:ioMapping>`).
fn ai_agent_tool_process_with(script_outputs: &str, job_io: &str) -> ProcessDefinition {
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="AI_Agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent" />
              <zeebe:adHoc outputCollection="toolCallResults"
                           outputElement="={{id: toolCall.id, content: toolCallResult}}" />
            </bpmn:extensionElements>
            <bpmn:scriptTask id="SuperfluxProduct">
              <bpmn:extensionElements>
                <zeebe:script expression="=3 * (inputA + inputB)" resultVariable="toolCallResult" />
                <zeebe:ioMapping>
                  <zeebe:input source="=toolCall.a" target="inputA" />
                  <zeebe:input source="=toolCall.b" target="inputB" />
                  {script_outputs}
                </zeebe:ioMapping>
              </bpmn:extensionElements>
            </bpmn:scriptTask>
            <bpmn:serviceTask id="JobTool">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
                {job_io}
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="AI_Agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#
    );
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

fn tool_call(id: &str, a: i64, b: i64) -> Value {
    Value::Map(BTreeMap::from([
        ("id".to_string(), Value::Str(id.into())),
        ("a".to_string(), Value::Int(a)),
        ("b".to_string(), Value::Int(b)),
    ]))
}

fn tool_result_entry(id: &str, content: Value) -> Value {
    Value::Map(BTreeMap::from([
        ("id".to_string(), Value::Str(id.into())),
        ("content".to_string(), content),
    ]))
}

/// Runs one agent turn activating `tool` with the AI Agent's per-call seed
/// (`toolCall`, `toolCallResult: ""`), returning the instance key.
fn start_ai_agent_turn(engine: &mut Engine, def: ProcessDefinition, tool: &str) -> Key {
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = create_instance_key(engine, "p");
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    tool,
                    &[
                        ("toolCall", tool_call("call-1", 3, 5)),
                        ("toolCallResult", Value::Str(String::new())),
                    ],
                )],
                ..Default::default()
            },
        ))
        .unwrap();
    inst
}

/// #2906 defect 1: a script-task tool activated by the agent evaluates its
/// inline FEEL script (Zeebe parity) instead of becoming a job, and its result
/// reaches `outputElement` in the re-emitted agent job's `toolCallResults`.
#[test]
fn adhoc_script_task_tool_evaluates_inline_and_feeds_output_element() {
    let mut engine = Engine::new();
    let inst = start_ai_agent_turn(&mut engine, ai_agent_tool_process(""), "SuperfluxProduct");

    assert!(
        engine
            .activate_jobs("SuperfluxProduct", "W", 10, 1_000, 0)
            .is_empty(),
        "a script-task tool must not become a job"
    );
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("the agent job is re-emitted once the script tool completes");
    assert_eq!(
        agent.variables.get("toolCallResults"),
        Some(&Value::List(vec![tool_result_entry(
            "call-1",
            Value::Int(24)
        )])),
        "outputElement reads the script result"
    );
    assert_eq!(
        io_var(&engine, inst, "toolCallResult"),
        None,
        "the result lands in the tool's inner scope that declares it, not the root"
    );
}

/// A script-task tool whose result variable no scope declares propagates it to
/// the root (Zeebe `mergeDocument`), like an ordinary script task.
#[test]
fn adhoc_script_task_tool_undeclared_result_propagates_to_root() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(ai_agent_tool_process("")))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .unwrap();
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    "SuperfluxProduct",
                    &[("toolCall", tool_call("call-1", 1, 1))],
                )],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(io_var(&engine, inst, "toolCallResult"), Some(Value::Int(6)));
}

/// Review of #2911: two script-tool calls in ONE turn whose shared result
/// variable no scope declares both propagate upward before either queued
/// completion evaluates `outputElement`. Each call must still collect its OWN
/// result (24 and 30), not the last propagated value twice.
#[test]
fn adhoc_script_task_tools_in_one_turn_each_collect_their_own_result() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(ai_agent_tool_process("")))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .unwrap();
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![
                    activate_element_with(
                        "SuperfluxProduct",
                        &[("toolCall", tool_call("call-1", 3, 5))],
                    ),
                    activate_element_with(
                        "SuperfluxProduct",
                        &[("toolCall", tool_call("call-2", 4, 6))],
                    ),
                ],
                ..Default::default()
            },
        ))
        .unwrap();
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("the agent job is re-emitted once both script tools complete");
    assert_eq!(
        agent.variables.get("toolCallResults"),
        Some(&Value::List(vec![
            tool_result_entry("call-1", Value::Int(24)),
            tool_result_entry("call-2", Value::Int(30)),
        ])),
        "each tool call collects its own result"
    );
    assert!(
        io_var(&engine, inst, "toolCallResult").is_some(),
        "the undeclared result still propagates upward"
    );
}

/// A script-task tool with output mappings projects through them only.
#[test]
fn adhoc_script_task_tool_with_output_mapping_projects_the_result() {
    let mut engine = Engine::new();
    let def =
        ai_agent_tool_process(r#"<zeebe:output source="=toolCallResult" target="product" />"#);
    let inst = start_ai_agent_turn(&mut engine, def, "SuperfluxProduct");
    assert_eq!(io_var(&engine, inst, "product"), Some(Value::Int(24)));
    assert_eq!(io_var(&engine, inst, "toolCallResult"), None);
}

/// #2906 defect 2: a job tool's completion variable lands in the scope that
/// declares it — the tool's inner instance seeded by the agent — so
/// `outputElement` reads it, instead of bypassing it to the process root.
#[test]
fn adhoc_job_tool_result_reaches_output_element_through_the_seeded_scope() {
    let mut engine = Engine::new();
    let inst = start_ai_agent_turn(&mut engine, ai_agent_tool_process(""), "JobTool");
    let job = engine
        .activate_jobs("tool", "W", 10, 1_000, 0)
        .pop()
        .unwrap();
    engine
        .apply_command(Command::complete_job_with(
            job.key,
            vars(&[("toolCallResult", Value::Int(24))]),
        ))
        .unwrap();
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent job re-emitted");
    assert_eq!(
        agent.variables.get("toolCallResults"),
        Some(&Value::List(vec![tool_result_entry(
            "call-1",
            Value::Int(24)
        )])),
    );
    assert_eq!(io_var(&engine, inst, "toolCallResult"), None);
}

/// Review of #2906: a seed holding the result name with an EQUAL value does not
/// capture the script write (canonical `propagate_variables`, #1711), so the
/// result keeps propagating and a stale root value is refreshed — the same
/// outcome as the equivalent job completion.
#[test]
fn adhoc_script_task_tool_equal_seed_still_propagates_to_root() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(ai_agent_tool_process("")))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("toolCallResult", Value::Int(0))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .unwrap();
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    "SuperfluxProduct",
                    &[
                        ("toolCall", tool_call("call-1", 3, 5)),
                        ("toolCallResult", Value::Int(24)),
                    ],
                )],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        io_var(&engine, inst, "toolCallResult"),
        Some(Value::Int(24))
    );
}

/// Review of #2906: a captured script result is its own scoped variable write
/// on the tool scope (not folded into the activation seed), so the read model —
/// which projects `ScopedVariablesUpdated`, not `AdHocToolActivated` seeds —
/// sees it, and replay reproduces it.
#[test]
fn adhoc_script_task_tool_captured_result_is_a_scoped_write() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(ai_agent_tool_process("")))
        .unwrap();
    create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .unwrap();
    let events = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    "SuperfluxProduct",
                    &[
                        ("toolCall", tool_call("call-1", 3, 5)),
                        ("toolCallResult", Value::Str(String::new())),
                    ],
                )],
                ..Default::default()
            },
        ))
        .unwrap();
    let child = events
        .iter()
        .find_map(|e| match e {
            Event::AdHocToolActivated {
                child_key,
                local_variables,
                ..
            } => {
                assert_eq!(
                    local_variables.get("toolCallResult"),
                    Some(&Value::Str(String::new())),
                    "the activation carries only the seed"
                );
                Some(*child_key)
            }
            _ => None,
        })
        .expect("tool activated");
    assert!(
        events.iter().any(|e| matches!(e,
            Event::ScopedVariablesUpdated { scope_key, variables, .. }
                if *scope_key == child
                    && variables.get("toolCallResult") == Some(&Value::Int(24)))),
        "the result is a scoped write on the tool scope: {events:#?}"
    );
}

/// Review of #2906: a script-task tool keeps its attached boundary events in
/// the deployed model (they arm like any other leaf tool's).
#[test]
fn adhoc_script_task_tool_keeps_its_boundary_events() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="AI_Agent">
            <bpmn:extensionElements><zeebe:taskDefinition type="agent" /></bpmn:extensionElements>
            <bpmn:scriptTask id="Script">
              <bpmn:extensionElements>
                <zeebe:script expression="=1" resultVariable="r" />
              </bpmn:extensionElements>
            </bpmn:scriptTask>
            <bpmn:boundaryEvent id="ScriptTimeout" attachedToRef="Script">
              <bpmn:timerEventDefinition><bpmn:timeDuration>PT1M</bpmn:timeDuration></bpmn:timerEventDefinition>
            </bpmn:boundaryEvent>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="AI_Agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    assert!(
        def.elements.contains_key("ScriptTimeout"),
        "the script tool's boundary is preserved"
    );
}

/// #2906 rolling-upgrade boundary: an entry NOT marked `adhoc-script-tools-v1`
/// keeps the previous release's job-result routing (the container's flow
/// scope, here the root) on every replica, so a mixed-version cluster applying
/// the same `CompleteJob` reaches the same state; a marked entry routes into
/// the tool's seeded scope.
#[test]
fn adhoc_job_tool_result_routing_follows_the_script_tools_mark() {
    for marked in [false, true] {
        let mut engine = Engine::new();
        let inst = start_ai_agent_turn(&mut engine, ai_agent_tool_process(""), "JobTool");
        let job = engine
            .activate_jobs("tool", "W", 10, 1_000, 0)
            .pop()
            .unwrap();
        engine.set_adhoc_script_tools(marked);
        engine
            .apply_command(Command::complete_job_with(
                job.key,
                vars(&[("toolCallResult", Value::Int(24))]),
            ))
            .unwrap();
        engine.set_adhoc_script_tools(true);
        let expected_root = if marked { None } else { Some(Value::Int(24)) };
        assert_eq!(
            io_var(&engine, inst, "toolCallResult"),
            expected_root,
            "marked={marked}"
        );
        let agent = engine
            .activate_jobs("agent", "W", 10, 1_000, 0)
            .pop()
            .expect("agent job re-emitted");
        let expected_content = if marked {
            Value::Int(24)
        } else {
            Value::Str(String::new())
        };
        assert_eq!(
            agent.variables.get("toolCallResults"),
            Some(&Value::List(vec![tool_result_entry(
                "call-1",
                expected_content
            )])),
            "marked={marked}"
        );
    }
}

/// #2906 review: `outputElement` reads the tool's output-mapping projection
/// only under a marked `adhoc-script-tools-v1` entry. An unmarked entry keeps
/// the previous release's order and scope (`outputElement` on the bare tool
/// scope, mappings after), so mixed-version replicas applying the same
/// unmarked `CompleteJob` collect the same entry.
#[test]
fn adhoc_output_element_projection_overlay_follows_the_script_tools_mark() {
    let job_io = r#"<zeebe:ioMapping>
                  <zeebe:output source="=toolCallResult * 2" target="toolCallResult" />
                </zeebe:ioMapping>"#;
    for marked in [false, true] {
        let mut engine = Engine::new();
        start_ai_agent_turn(
            &mut engine,
            ai_agent_tool_process_with("", job_io),
            "JobTool",
        );
        let job = engine
            .activate_jobs("tool", "W", 10, 1_000, 0)
            .pop()
            .unwrap();
        engine.set_adhoc_script_tools(marked);
        engine
            .apply_command(Command::complete_job_with(
                job.key,
                vars(&[("toolCallResult", Value::Int(24))]),
            ))
            .unwrap();
        engine.set_adhoc_script_tools(true);
        let agent = engine
            .activate_jobs("agent", "W", 10, 1_000, 0)
            .pop()
            .expect("agent job re-emitted");
        let expected_content = if marked {
            Value::Int(48)
        } else {
            // Legacy: the bare tool scope (the job's result), before any mapping.
            Value::Int(24)
        };
        assert_eq!(
            agent.variables.get("toolCallResults"),
            Some(&Value::List(vec![tool_result_entry(
                "call-1",
                expected_content
            )])),
            "marked={marked}"
        );
    }
}

/// #2906 rolling-upgrade boundary: a definition carrying a script-task ad-hoc
/// tool deploys only under a marked entry (a pre-#2906 member cannot decode
/// it); every deploy command shape is refused atomically when unmarked, and a
/// definition without one is unaffected.
#[test]
fn script_tool_deploy_requires_the_script_tools_mark() {
    let script = ai_agent_tool_process("");
    assert!(script.has_adhoc_script_tools());
    let plain = phase_process("plain", "j");
    assert!(!plain.has_adhoc_script_tools());
    let commands = [
        Command::DeployProcess(script.clone()),
        Command::DeployResources(vec![plain.clone(), script.clone()]),
        Command::DeployBundle(crate::command::DeploymentBundle {
            processes: vec![plain.clone(), script.clone()],
            ..Default::default()
        }),
    ];
    for command in commands {
        assert!(command.carries_adhoc_script_tools());
        let mut engine = Engine::new();
        engine.set_adhoc_script_tools(false);
        let err = engine.apply_command(command.clone()).unwrap_err();
        assert!(
            matches!(err, EngineError::InvalidProcessModel { ref process_id, .. } if process_id == "p"),
            "{err:?}"
        );
        assert!(
            engine.state().processes.is_empty(),
            "atomic: nothing installed"
        );
        assert!(!engine.adhoc_script_tools_required());
        engine.set_adhoc_script_tools(true);
        engine.apply_command(command).unwrap();
        assert!(engine.adhoc_script_tools_required(), "the latch is set");
        assert_eq!(
            engine.state().snapshot_format_version(),
            crate::PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION
        );
    }
    let plain_cmd = Command::DeployProcess(plain);
    assert!(!plain_cmd.carries_adhoc_script_tools());
    let mut engine = Engine::new();
    engine.set_adhoc_script_tools(false);
    engine.apply_command(plain_cmd).unwrap();
    assert!(!engine.adhoc_script_tools_required());
    assert!(
        engine.state().snapshot_format_version()
            < crate::PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION
    );
}

/// Review of #2911: a seeded chain `head -> JobB`. `head` captures its result
/// into its own (seeded) scope; the hand-off tears that scope down, so the
/// follow-up must be seeded with the path-local variables or it loses them.
fn ai_agent_seeded_chain_process(head: &str) -> ProcessDefinition {
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="AI_Agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent" />
              <zeebe:adHoc outputCollection="toolCallResults"
                           outputElement="={{id: toolCall.id, content: toolCallResult}}" />
            </bpmn:extensionElements>
            {head}
            <bpmn:serviceTask id="JobB">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="toolB" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:sequenceFlow id="inner" sourceRef="Head" targetRef="JobB" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="AI_Agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#
    );
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

fn assert_seeded_chain_follow_up_sees_result(engine: &mut Engine) {
    let job_b = engine
        .activate_jobs("toolB", "W", 10, 1_000, 0)
        .pop()
        .expect("JobB chained from Head");
    assert_eq!(
        job_b.variables.get("toolCallResult"),
        Some(&Value::Int(24)),
        "the follow-up tool keeps the path-local result across the hand-off"
    );
    engine
        .apply_command(Command::complete_job(job_b.key))
        .unwrap();
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent re-emits after the chain drains");
    assert_eq!(
        agent.variables.get("toolCallResults"),
        Some(&Value::List(vec![tool_result_entry(
            "call-1",
            Value::Int(24)
        )])),
    );
}

#[test]
fn adhoc_seeded_job_tool_chain_preserves_result_across_handoff() {
    let mut engine = Engine::new();
    let def = ai_agent_seeded_chain_process(
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" /></bpmn:extensionElements></bpmn:serviceTask>"#,
    );
    start_ai_agent_turn(&mut engine, def, "Head");
    let job_a = engine
        .activate_jobs("toolA", "W", 10, 1_000, 0)
        .pop()
        .expect("Head job");
    engine
        .apply_command(Command::complete_job_with(
            job_a.key,
            BTreeMap::from([("toolCallResult".to_string(), Value::Int(24))]),
        ))
        .unwrap();
    assert_seeded_chain_follow_up_sees_result(&mut engine);
}

#[test]
fn adhoc_seeded_script_tool_chain_preserves_result_across_handoff() {
    let mut engine = Engine::new();
    let def = ai_agent_seeded_chain_process(
        r#"<bpmn:scriptTask id="Head"><bpmn:extensionElements>
             <zeebe:script expression="=3 * (toolCall.a + toolCall.b)" resultVariable="toolCallResult" />
           </bpmn:extensionElements></bpmn:scriptTask>"#,
    );
    start_ai_agent_turn(&mut engine, def, "Head");
    assert_seeded_chain_follow_up_sees_result(&mut engine);
}

/// Review of #2911 (adversarial): the hand-off carries only path-local
/// variables, never the completing tool's own input-mapped locals — in Zeebe a
/// task's input-mapped locals die with the task, so a follow-up must not see
/// them (they would shadow the container's value).
#[test]
fn adhoc_chain_handoff_drops_the_completing_tools_input_mapped_locals() {
    let mut engine = Engine::new();
    let def = ai_agent_seeded_chain_process(
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" />
             <zeebe:ioMapping>
               <zeebe:input source="=&quot;head-local&quot;" target="scratch" />
               <zeebe:input source="=1" target="nested.deep" />
             </zeebe:ioMapping></bpmn:extensionElements></bpmn:serviceTask>"#,
    );
    start_ai_agent_turn(&mut engine, def, "Head");
    let job_a = engine
        .activate_jobs("toolA", "W", 10, 1_000, 0)
        .pop()
        .expect("Head job");
    assert_eq!(
        job_a.variables.get("scratch"),
        Some(&Value::Str("head-local".into()))
    );
    engine
        .apply_command(Command::complete_job_with(
            job_a.key,
            BTreeMap::from([("toolCallResult".to_string(), Value::Int(24))]),
        ))
        .unwrap();
    let job_b = engine
        .activate_jobs("toolB", "W", 10, 1_000, 0)
        .pop()
        .expect("JobB chained from Head");
    assert_eq!(
        job_b.variables.get("scratch"),
        None,
        "Head's input local died with Head"
    );
    assert_eq!(
        job_b.variables.get("nested"),
        None,
        "dotted input root died with Head"
    );
    assert_eq!(job_b.variables.get("toolCallResult"), Some(&Value::Int(24)));
}

fn complete_head_job(engine: &mut Engine, vars: &[(&str, Value)]) {
    let job_a = engine
        .activate_jobs("toolA", "W", 10, 1_000, 0)
        .pop()
        .expect("Head job");
    engine
        .apply_command(Command::complete_job_with(
            job_a.key,
            vars.iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        ))
        .unwrap();
}

fn job_b_variables(engine: &mut Engine) -> BTreeMap<String, Value> {
    engine
        .activate_jobs("toolB", "W", 10, 1_000, 0)
        .pop()
        .expect("JobB chained from Head")
        .variables
        .as_ref()
        .clone()
}

/// Review of #2911: below the `adhoc-script-tools-v1` gate the hand-off seeds
/// nothing, exactly as the previous release — the follow-up reads the result
/// the completion wrote upward, never the stale seed.
#[test]
fn adhoc_unmarked_chain_handoff_carries_nothing() {
    let mut engine = Engine::new();
    engine.set_adhoc_script_tools(false);
    let def = ai_agent_seeded_chain_process(
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" /></bpmn:extensionElements></bpmn:serviceTask>"#,
    );
    start_ai_agent_turn(&mut engine, def, "Head");
    complete_head_job(&mut engine, &[("toolCallResult", Value::Int(24))]);
    let vars = job_b_variables(&mut engine);
    assert_eq!(vars.get("toolCallResult"), Some(&Value::Int(24)));
}

/// Review of #2911: a dotted input target overlapping a seeded object leaves
/// the path seed intact — the follow-up keeps the call's correlation data.
#[test]
fn adhoc_chain_handoff_keeps_seed_beneath_dotted_input_mapping() {
    // The leading-dot alias segments canonically (`resolve::io_target_segments`).
    for target in ["toolCall.a", ".toolCall.a"] {
        let mut engine = Engine::new();
        let def = ai_agent_seeded_chain_process(&format!(
            r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" />
             <zeebe:ioMapping><zeebe:input source="=99" target="{target}" /></zeebe:ioMapping>
           </bpmn:extensionElements></bpmn:serviceTask>"#
        ));
        start_ai_agent_turn(&mut engine, def, "Head");
        complete_head_job(&mut engine, &[("toolCallResult", Value::Int(24))]);
        let vars = job_b_variables(&mut engine);
        assert_eq!(
            vars.get("toolCall"),
            Some(&tool_call("call-1", 3, 5)),
            "{target}"
        );
        assert_eq!(
            vars.get("toolCallResult"),
            Some(&Value::Int(24)),
            "{target}"
        );
    }
}

/// Review of #2911: a service-only seeded chain (no script tool deployed)
/// still records path seeds, so the activation latches the script-tools
/// fence: the snapshot carries the current format and a replay re-latches.
#[test]
fn adhoc_seeded_service_only_activation_latches_the_fence() {
    let mut engine = Engine::new();
    let def = ai_agent_seeded_chain_process(
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" /></bpmn:extensionElements></bpmn:serviceTask>"#,
    );
    assert!(!def.has_adhoc_script_tools());
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    create_instance_key(&mut engine, "p");
    let before = engine.state().snapshot_format_version();
    assert!(before < crate::PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION);
    assert!(!engine.adhoc_script_tools_required());
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent job");
    let events = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    "Head",
                    &[("toolCall", tool_call("call-1", 3, 5))],
                )],
                ..Default::default()
            },
        ))
        .unwrap();
    let seeded: Vec<&Event> = events
        .iter()
        .filter(
            |e| matches!(e, Event::AdHocToolActivated { path_seed, .. } if !path_seed.is_empty()),
        )
        .collect();
    assert!(
        !seeded.is_empty(),
        "the marked activation records a path seed"
    );
    assert!(seeded.iter().all(|e| e.carries_adhoc_script_tools()));
    assert!(engine.adhoc_script_tools_required(), "seeded state latches");
    assert_eq!(
        engine.state().snapshot_format_version(),
        crate::PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION
    );
    // An empty seed (unmarked engine, legacy record) does not latch.
    let empty = Event::AdHocToolActivated {
        instance_key: 1,
        container_key: 2,
        child_key: 3,
        local_variables: BTreeMap::new(),
        path_seed: BTreeMap::new(),
        path_root: None,
    };
    assert!(!empty.carries_adhoc_script_tools());
}

/// Review of #2911: a tool with output mappings hands off the PROJECTED value
/// for a seeded name; its raw (transformed or renamed) result and unmapped
/// completion fields stay task-local and never reach the follow-up.
#[test]
fn adhoc_chain_handoff_applies_output_projection() {
    for (head, raw) in [
        (
            r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
                 <zeebe:taskDefinition type="toolA" />
                 <zeebe:ioMapping><zeebe:output source="=r * 2" target="toolCallResult" /></zeebe:ioMapping>
               </bpmn:extensionElements></bpmn:serviceTask>"#,
            true,
        ),
        (
            r#"<bpmn:scriptTask id="Head"><bpmn:extensionElements>
                 <zeebe:script expression="=24" resultVariable="r" />
                 <zeebe:ioMapping><zeebe:output source="=r * 2" target="toolCallResult" /></zeebe:ioMapping>
               </bpmn:extensionElements></bpmn:scriptTask>"#,
            false,
        ),
    ] {
        let mut engine = Engine::new();
        start_ai_agent_turn(&mut engine, ai_agent_seeded_chain_process(head), "Head");
        if raw {
            complete_head_job(
                &mut engine,
                &[
                    ("r", Value::Int(24)),
                    ("toolCallResult", Value::Int(1)),
                    ("extra", Value::Int(7)),
                ],
            );
        }
        let vars = job_b_variables(&mut engine);
        assert_eq!(vars.get("toolCallResult"), Some(&Value::Int(48)), "{head}");
        assert_eq!(vars.get("r"), None, "raw result stays task-local: {head}");
        assert_eq!(vars.get("extra"), None, "unmapped field stays task-local");
    }
}

/// Review of #2911: the same-name transform (`r := r * 2`) of a SEEDED name
/// hands off the projection, not the raw result.
#[test]
fn adhoc_chain_handoff_same_name_transform_is_projected() {
    let mut engine = Engine::new();
    let def = ai_agent_seeded_chain_process(
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" />
             <zeebe:ioMapping><zeebe:output source="=toolCallResult * 2" target="toolCallResult" /></zeebe:ioMapping>
           </bpmn:extensionElements></bpmn:serviceTask>"#,
    );
    start_ai_agent_turn(&mut engine, def, "Head");
    complete_head_job(&mut engine, &[("toolCallResult", Value::Int(24))]);
    let vars = job_b_variables(&mut engine);
    assert_eq!(vars.get("toolCallResult"), Some(&Value::Int(48)));
}

/// An AI-agent container whose only tool is `tools` (one or more tool/flow
/// elements, verbatim), collecting `{id: toolCall.id, content: toolCallResult}`.
fn ai_agent_process_with(tools: &str) -> ProcessDefinition {
    ai_agent_process_with_container("", tools)
}

/// [`ai_agent_process_with`] with extra `adHocSubProcess` attributes and
/// child elements (`container`: e.g. `cancelRemainingInstances="false"` and
/// a `<bpmn:completionCondition>`), split at the first `>`.
fn ai_agent_process_with_container(container: &str, tools: &str) -> ProcessDefinition {
    let (attrs, children) = container.split_once('>').unwrap_or((container, ""));
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="AI_Agent" {attrs}>
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent" />
              <zeebe:adHoc outputCollection="toolCallResults"
                           outputElement="={{id: toolCall.id, content: toolCallResult}}" />
            </bpmn:extensionElements>
            {children}
            {tools}
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="AI_Agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="e" />
        </bpmn:process>
        <bpmn:signal id="Sig" name="tool-signal" />
      </bpmn:definitions>"#
    );
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

/// Review of #2911 (dotted output seed leak): a dotted OUTPUT target applies
/// only its own path onto the seed; an overlapping dotted INPUT (`toolCall.a`)
/// is task-local and must not ride along in the projected root object.
#[test]
fn adhoc_chain_handoff_dotted_output_does_not_leak_dotted_input() {
    let mut engine = Engine::new();
    let def = ai_agent_seeded_chain_process(
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" />
             <zeebe:ioMapping>
               <zeebe:input source="=99" target="toolCall.a" />
               <zeebe:output source="=r" target="toolCall.result" />
             </zeebe:ioMapping></bpmn:extensionElements></bpmn:serviceTask>"#,
    );
    start_ai_agent_turn(&mut engine, def, "Head");
    complete_head_job(&mut engine, &[("r", Value::Int(7))]);
    let vars = job_b_variables(&mut engine);
    let Some(Value::Map(mut expected)) = Some(tool_call("call-1", 3, 5)) else {
        unreachable!()
    };
    expected.insert("result".into(), Value::Int(7));
    assert_eq!(vars.get("toolCall"), Some(&Value::Map(expected)));
}

/// Review of #2911 (input-mapped chain capture): an input-only binding (`r`,
/// not seeded) never captures the completion result — it propagates to the
/// root as before #2906, so the follow-up reads it. Job and script heads.
#[test]
fn adhoc_chain_input_only_binding_does_not_capture_the_result() {
    for head in [
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" />
             <zeebe:ioMapping><zeebe:input source="=0" target="r" /></zeebe:ioMapping>
           </bpmn:extensionElements></bpmn:serviceTask>"#,
        r#"<bpmn:scriptTask id="Head"><bpmn:extensionElements>
             <zeebe:script expression="=24" resultVariable="r" />
             <zeebe:ioMapping><zeebe:input source="=0" target="r" /></zeebe:ioMapping>
           </bpmn:extensionElements></bpmn:scriptTask>"#,
    ] {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(ai_agent_seeded_chain_process(head)))
            .unwrap();
        let inst = create_instance_with_vars(&mut engine, "p", vars(&[("r", Value::Int(10))]));
        let agent = engine
            .activate_jobs("agent", "W", 10, 1_000, 0)
            .pop()
            .expect("agent job");
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    activate_elements: vec![activate_element_with(
                        "Head",
                        &[("toolCall", tool_call("call-1", 3, 5))],
                    )],
                    ..Default::default()
                },
            ))
            .unwrap();
        if head.contains("serviceTask") {
            complete_head_job(&mut engine, &[("r", Value::Int(24))]);
        }
        let b = job_b_variables(&mut engine);
        assert_eq!(b.get("r"), Some(&Value::Int(24)), "{head}");
        assert_eq!(io_var(&engine, inst, "r"), Some(Value::Int(24)), "{head}");
    }
}

/// Review of #2911 (leaf-script outputElement before output mapping): a leaf
/// script tool's `outputElement` reads its output-mapped value.
#[test]
fn adhoc_leaf_script_tool_output_element_reads_the_output_mapping() {
    let mut engine = Engine::new();
    let def = ai_agent_process_with(
        r#"<bpmn:scriptTask id="Leaf"><bpmn:extensionElements>
             <zeebe:script expression="=24" resultVariable="r" />
             <zeebe:ioMapping><zeebe:output source="=r * 2" target="toolCallResult" /></zeebe:ioMapping>
           </bpmn:extensionElements></bpmn:scriptTask>"#,
    );
    start_ai_agent_turn(&mut engine, def, "Leaf");
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent re-emitted");
    assert_eq!(
        agent.variables.get("toolCallResults"),
        Some(&Value::List(vec![tool_result_entry(
            "call-1",
            Value::Int(48)
        )])),
    );
}

/// Review of #2911 (spurious equal write): a script result equal to its seed
/// still propagates upward but records no equal `ScopedVariablesUpdated` on
/// the tool scope.
#[test]
fn adhoc_script_tool_equal_seed_emits_no_local_record() {
    let mut engine = Engine::new();
    let def = ai_agent_process_with(
        r#"<bpmn:scriptTask id="Leaf"><bpmn:extensionElements>
             <zeebe:script expression="=24" resultVariable="r" />
           </bpmn:extensionElements></bpmn:scriptTask>"#,
    );
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent job");
    let events = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    "Leaf",
                    &[
                        ("toolCall", tool_call("call-1", 3, 5)),
                        ("r", Value::Int(24)),
                    ],
                )],
                ..Default::default()
            },
        ))
        .unwrap();
    let child = events
        .iter()
        .find_map(|e| match e {
            Event::AdHocToolActivated { child_key, .. } => Some(*child_key),
            _ => None,
        })
        .expect("tool activated");
    let local: Vec<&Event> = events
        .iter()
        .filter(|e| {
            matches!(e, Event::ScopedVariablesUpdated { scope_key, variables, .. }
                if *scope_key == child && variables.contains_key("r"))
        })
        .collect();
    assert!(local.is_empty(), "no equal local record: {local:?}");
    assert_eq!(io_var(&engine, inst, "r"), Some(Value::Int(24)));
}

/// Review of #2911 (stale boundary-handler seed): a non-interrupting boundary
/// on a still-running seeded tool hands its handler the boundary payload for a
/// seeded name, not the stale original seed.
#[test]
fn adhoc_non_interrupting_boundary_handler_sees_its_payload_over_the_seed() {
    let mut engine = Engine::new();
    let def = ai_agent_process_with(
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" /></bpmn:extensionElements></bpmn:serviceTask>
           <bpmn:boundaryEvent id="nb" attachedToRef="Head" cancelActivity="false">
             <bpmn:signalEventDefinition signalRef="Sig" />
           </bpmn:boundaryEvent>
           <bpmn:serviceTask id="JobB"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolB" /></bpmn:extensionElements></bpmn:serviceTask>
           <bpmn:sequenceFlow id="bf" sourceRef="nb" targetRef="JobB" />"#,
    );
    start_ai_agent_turn(&mut engine, def, "Head");
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: vars(&[("toolCallResult", Value::Int(24))]),
        })
        .unwrap();
    assert_eq!(
        engine.activate_jobs("toolA", "W", 10, 1_000, 0).len(),
        1,
        "the host stays active"
    );
    let b = job_b_variables(&mut engine);
    assert_eq!(b.get("toolCallResult"), Some(&Value::Int(24)));
    assert_eq!(b.get("toolCall"), Some(&tool_call("call-1", 3, 5)));
}

/// Review of #2911: a non-interrupting boundary fanning out to two unseeded
/// script tools activates both INLINE before applying either's events. With
/// root `r = 0`, the first returns `1` and the second `0`; the second's
/// restoring write must not be suppressed against the stale committed `0`,
/// so the root ends at `0` (the last write), not `1`.
#[test]
fn adhoc_boundary_fanout_script_writes_see_earlier_sibling_writes() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=r" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="review">
              <bpmn:extensionElements><zeebe:taskDefinition type="review-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="tmo" attachedToRef="review" cancelActivity="false">
              <bpmn:messageEventDefinition messageRef="M" />
            </bpmn:boundaryEvent>
            <bpmn:scriptTask id="one"><bpmn:extensionElements>
              <zeebe:script expression="=1" resultVariable="r" />
            </bpmn:extensionElements></bpmn:scriptTask>
            <bpmn:scriptTask id="zero"><bpmn:extensionElements>
              <zeebe:script expression="=0" resultVariable="r" />
            </bpmn:extensionElements></bpmn:scriptTask>
            <bpmn:sequenceFlow id="b1" sourceRef="tmo" targetRef="one" />
            <bpmn:sequenceFlow id="b2" sourceRef="tmo" targetRef="zero" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:message id="M" name="tool-timeout">
          <bpmn:extensionElements><zeebe:subscription correlationKey="=cid" /></bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine.set_adhoc_tool_boundaries(true);
    engine.set_adhoc_script_tools(true);
    for def in crate::bpmn::parse_bpmn(xml).unwrap() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("cid", Value::Str("C1".into())), ("r", Value::Int(0))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    let fired = engine.correlate_message("tool-timeout", "C1", BTreeMap::new(), 0);
    assert!(
        fired.iter().any(|e| matches!(
            e,
            Event::ElementActivated { element_id, .. } if element_id == "zero"
        )),
        "the boundary fans out to both scripts: {fired:?}"
    );
    assert_eq!(
        engine.instance(inst).unwrap().variables.get("r"),
        Some(&Value::Int(0)),
        "the second sibling's restoring write lands on the root"
    );
}

/// Review of #2911: siblings activated inline by one boundary fan-out evaluate
/// their scripts against the view WITH earlier siblings' buffered writes.
/// Two `r + 1` scripts from root `r = 0` must give `2`, not `1`.
#[test]
fn adhoc_boundary_fanout_scripts_evaluate_against_earlier_sibling_writes() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=r" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="review">
              <bpmn:extensionElements><zeebe:taskDefinition type="review-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="tmo" attachedToRef="review" cancelActivity="false">
              <bpmn:messageEventDefinition messageRef="M" />
            </bpmn:boundaryEvent>
            <bpmn:scriptTask id="one"><bpmn:extensionElements>
              <zeebe:script expression="=r + 1" resultVariable="r" />
            </bpmn:extensionElements></bpmn:scriptTask>
            <bpmn:scriptTask id="zero"><bpmn:extensionElements>
              <zeebe:script expression="=r + 1" resultVariable="r" />
            </bpmn:extensionElements></bpmn:scriptTask>
            <bpmn:sequenceFlow id="b1" sourceRef="tmo" targetRef="one" />
            <bpmn:sequenceFlow id="b2" sourceRef="tmo" targetRef="zero" />
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
        <bpmn:message id="M" name="tool-timeout">
          <bpmn:extensionElements><zeebe:subscription correlationKey="=cid" /></bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine.set_adhoc_tool_boundaries(true);
    engine.set_adhoc_script_tools(true);
    for def in crate::bpmn::parse_bpmn(xml).unwrap() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let inst = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("cid", Value::Str("C1".into())), ("r", Value::Int(0))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("review")],
                ..Default::default()
            },
        ))
        .unwrap();
    let fired = engine.correlate_message("tool-timeout", "C1", BTreeMap::new(), 0);
    assert!(
        fired.iter().any(|e| matches!(
            e,
            Event::ElementActivated { element_id, .. } if element_id == "zero"
        )),
        "the boundary fans out to both scripts: {fired:?}"
    );
    assert_eq!(
        engine.instance(inst).unwrap().variables.get("r"),
        Some(&Value::Int(2)),
        "the second sibling reads the first sibling's write"
    );
}

/// Review of #2911: a LEAF tool's `outputElement` reads the same inner view a
/// hand-off carries. Seeded `toolCall.a = 3`, an input mapping setting
/// `toolCall.a = 99` and an output mapping targeting only `toolCall.result`:
/// the collected `toolCall` keeps `a = 3` (the task-local `99` dies with the
/// task) and gains the mapped `result`.
#[test]
fn adhoc_leaf_output_element_applies_only_mapped_output_paths() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="AI_Agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent" />
              <zeebe:adHoc outputCollection="toolCallResults" outputElement="=toolCall" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="Leaf"><bpmn:extensionElements>
              <zeebe:taskDefinition type="leaf" />
              <zeebe:ioMapping>
                <zeebe:input source="=99" target="toolCall.a" />
                <zeebe:output source="=done" target="toolCall.result" />
              </zeebe:ioMapping></bpmn:extensionElements></bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="AI_Agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine.set_adhoc_script_tools(true);
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    start_ai_agent_turn(&mut engine, def, "Leaf");
    let job = engine
        .activate_jobs("leaf", "W", 10, 1_000, 0)
        .pop()
        .expect("Leaf job");
    engine
        .apply_command(Command::complete_job_with(
            job.key,
            BTreeMap::from([("done".to_string(), Value::Int(7))]),
        ))
        .unwrap();
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent re-emitted");
    let Some(Value::List(results)) = agent.variables.get("toolCallResults") else {
        panic!("toolCallResults: {:?}", agent.variables);
    };
    let Some(Value::Map(collected)) = results.first() else {
        panic!("collected entry: {results:?}");
    };
    assert_eq!(collected.get("a"), Some(&Value::Int(3)), "{collected:?}");
    assert_eq!(
        collected.get("result"),
        Some(&Value::Int(7)),
        "{collected:?}"
    );
}

/// A single-container agent process whose `outputElement` is `=r`, with the
/// given inner `tools` and extra top-level `processes` (#2911 review).
fn leaf_r_processes(tools: &str, processes: &str) -> Vec<ProcessDefinition> {
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="AI_Agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent" />
              <zeebe:adHoc outputCollection="results" outputElement="=r" />
            </bpmn:extensionElements>
            {tools}
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="AI_Agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="e" />
        </bpmn:process>
        {processes}
      </bpmn:definitions>"#
    );
    crate::bpmn::parse_bpmn(&xml).unwrap()
}

/// Deploys `defs`, starts `p` and has the agent activate `tool` seeded with
/// `r = ""`.
fn start_seeded_r_turn(engine: &mut Engine, defs: Vec<ProcessDefinition>, tool: &str) {
    engine.set_adhoc_script_tools(true);
    for def in defs {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    create_instance_key(engine, "p");
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    tool,
                    &[("r", Value::Str(String::new()))],
                )],
                ..Default::default()
            },
        ))
        .unwrap();
}

/// The `results` collection handed to the re-emitted agent job.
fn collected_results(engine: &mut Engine) -> Vec<Value> {
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent re-emitted");
    match agent.variables.get("results") {
        Some(Value::List(results)) => results.clone(),
        other => panic!("results: {other:?}"),
    }
}

/// Review of #2911: a leaf JOB tool with no output mappings collects what the
/// hand-off would carry: seeded `r = ""`, input `r := 0` makes `r`
/// task-local, so the job's `r = 24` dies with the task and `""` is collected.
#[test]
fn adhoc_leaf_job_without_outputs_collects_the_inner_seed_over_a_task_local() {
    let mut engine = Engine::new();
    let defs = leaf_r_processes(
        r#"<bpmn:serviceTask id="Leaf"><bpmn:extensionElements>
             <zeebe:taskDefinition type="leaf" />
             <zeebe:ioMapping><zeebe:input source="=0" target="r" /></zeebe:ioMapping>
           </bpmn:extensionElements></bpmn:serviceTask>"#,
        "",
    );
    start_seeded_r_turn(&mut engine, defs, "Leaf");
    let job = engine
        .activate_jobs("leaf", "W", 10, 1_000, 0)
        .pop()
        .expect("leaf job");
    engine
        .apply_command(Command::complete_job_with(
            job.key,
            vars(&[("r", Value::Int(24))]),
        ))
        .unwrap();
    assert_eq!(
        collected_results(&mut engine),
        vec![Value::Str(String::new())]
    );
}

/// Review of #2911: the SCRIPT leaf counterpart of the job case above.
#[test]
fn adhoc_leaf_script_without_outputs_collects_the_inner_seed_over_a_task_local() {
    let mut engine = Engine::new();
    let defs = leaf_r_processes(
        r#"<bpmn:scriptTask id="Leaf"><bpmn:extensionElements>
             <zeebe:script expression="=24" resultVariable="r" />
             <zeebe:ioMapping><zeebe:input source="=0" target="r" /></zeebe:ioMapping>
           </bpmn:extensionElements></bpmn:scriptTask>"#,
        "",
    );
    start_seeded_r_turn(&mut engine, defs, "Leaf");
    assert_eq!(
        collected_results(&mut engine),
        vec![Value::Str(String::new())]
    );
}

/// Review of #2911: a seeded leaf CALL-ACTIVITY tool whose output mapping
/// targets an unrelated `x` keeps the bridge's projected view: the child's
/// `r = 24` is collected, not the stale `""` seed.
#[test]
fn adhoc_leaf_call_activity_keeps_the_bridge_view_with_unrelated_outputs() {
    let mut engine = Engine::new();
    let defs = leaf_r_processes(
        r#"<bpmn:callActivity id="Leaf"><bpmn:extensionElements>
             <zeebe:calledElement processId="child" propagateAllChildVariables="true" />
             <zeebe:ioMapping><zeebe:output source="=1" target="x" /></zeebe:ioMapping>
           </bpmn:extensionElements></bpmn:callActivity>"#,
        r#"<bpmn:process id="child">
             <bpmn:startEvent id="cs" />
             <bpmn:serviceTask id="cw"><bpmn:extensionElements>
               <zeebe:taskDefinition type="child-work" /></bpmn:extensionElements></bpmn:serviceTask>
             <bpmn:endEvent id="ce" />
             <bpmn:sequenceFlow id="c1" sourceRef="cs" targetRef="cw" />
             <bpmn:sequenceFlow id="c2" sourceRef="cw" targetRef="ce" />
           </bpmn:process>"#,
    );
    start_seeded_r_turn(&mut engine, defs, "Leaf");
    let job = engine
        .activate_jobs("child-work", "W", 10, 1_000, 0)
        .pop()
        .expect("child job");
    engine
        .apply_command(Command::complete_job_with(
            job.key,
            vars(&[("r", Value::Int(24))]),
        ))
        .unwrap();
    assert_eq!(collected_results(&mut engine), vec![Value::Int(24)]);
}

/// Operator review of #2911 (Zeebe parity, camunda/camunda#55491): a tool with
/// no output mappings completes via `mergeDocumentWithPropagationOfUnmodifiedVariable`.
/// When the seeded root `toolCallResult` (`""` on the `#innerInstance`) is
/// input-mapped to `24` and the result is the UNCHANGED `24`, the task scope
/// does not consume it: it propagates to the inner instance, whose distinct
/// seed `""` takes `24`. The follow-up and the leaf `outputElement` read `24`.
const INPUT_MAPPED_24_JOB: &str = r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
     <zeebe:taskDefinition type="toolA" />
     <zeebe:ioMapping><zeebe:input source="=24" target="toolCallResult" /></zeebe:ioMapping>
   </bpmn:extensionElements></bpmn:serviceTask>"#;
const INPUT_MAPPED_24_SCRIPT: &str = r#"<bpmn:scriptTask id="Head"><bpmn:extensionElements>
     <zeebe:script expression="=24" resultVariable="toolCallResult" />
     <zeebe:ioMapping><zeebe:input source="=24" target="toolCallResult" /></zeebe:ioMapping>
   </bpmn:extensionElements></bpmn:scriptTask>"#;

#[test]
fn adhoc_job_unchanged_input_mapped_result_reaches_inner_seed() {
    let mut engine = Engine::new();
    start_ai_agent_turn(
        &mut engine,
        ai_agent_seeded_chain_process(INPUT_MAPPED_24_JOB),
        "Head",
    );
    complete_head_job(&mut engine, &[("toolCallResult", Value::Int(24))]);
    assert_seeded_chain_follow_up_sees_result(&mut engine);
}

#[test]
fn adhoc_script_unchanged_input_mapped_result_reaches_inner_seed() {
    let mut engine = Engine::new();
    start_ai_agent_turn(
        &mut engine,
        ai_agent_seeded_chain_process(INPUT_MAPPED_24_SCRIPT),
        "Head",
    );
    assert_seeded_chain_follow_up_sees_result(&mut engine);
}

fn ai_agent_seeded_leaf_process(head: &str) -> ProcessDefinition {
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="AI_Agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent" />
              <zeebe:adHoc outputCollection="toolCallResults"
                           outputElement="={{id: toolCall.id, content: toolCallResult}}" />
            </bpmn:extensionElements>
            {head}
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="AI_Agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#
    );
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

fn assert_leaf_output_element_reads_24(engine: &mut Engine) {
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent re-emits after the leaf completes");
    assert_eq!(
        agent.variables.get("toolCallResults"),
        Some(&Value::List(vec![tool_result_entry(
            "call-1",
            Value::Int(24)
        )])),
    );
}

#[test]
fn adhoc_leaf_job_unchanged_input_mapped_result_feeds_output_element() {
    let mut engine = Engine::new();
    start_ai_agent_turn(
        &mut engine,
        ai_agent_seeded_leaf_process(INPUT_MAPPED_24_JOB),
        "Head",
    );
    complete_head_job(&mut engine, &[("toolCallResult", Value::Int(24))]);
    assert_leaf_output_element_reads_24(&mut engine);
}

#[test]
fn adhoc_leaf_script_unchanged_input_mapped_result_feeds_output_element() {
    let mut engine = Engine::new();
    start_ai_agent_turn(
        &mut engine,
        ai_agent_seeded_leaf_process(INPUT_MAPPED_24_SCRIPT),
        "Head",
    );
    assert_leaf_output_element_reads_24(&mut engine);
}

/// #3099: how a script-task tool is activated. Agent job completion, the
/// external `ActivateAdHocActivities` command and a declarative
/// `activeElementsCollection` all reach `activate_adhoc_tool`, but through
/// different callers (and different pending-event buffers).
#[derive(Clone, Copy, Debug)]
enum ScriptToolPath {
    AgentJob,
    ExternalCommand,
    Declarative,
}

/// An ad-hoc container whose script tool `Inc` reads and rewrites the same
/// leaf `r` (`r := r + 1`). `agentic` selects a job-worker container; else a
/// declarative one activating `tools`.
fn script_tool_parity_process(agentic: bool) -> ProcessDefinition {
    let head = if agentic {
        r#"<zeebe:taskDefinition type="agent" />
           <zeebe:adHoc outputCollection="results" outputElement="=r" />"#
    } else {
        r#"<zeebe:adHoc activeElementsCollection="=tools" outputCollection="results" outputElement="=r" />"#
    };
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="AI_Agent">
            <bpmn:extensionElements>{head}</bpmn:extensionElements>
            <bpmn:scriptTask id="Inc">
              <bpmn:extensionElements>
                <zeebe:script expression="=r + 1" resultVariable="r" />
              </bpmn:extensionElements>
            </bpmn:scriptTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="AI_Agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#
    );
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

/// Runs `calls` script-tool activations of `Inc` in ONE batch through `path`
/// and returns the observable outcome: the last `outputCollection` written
/// (the `outputElement` per call, in order) and the root value of `r`.
fn run_script_tool_path(
    path: ScriptToolPath,
    seeds: &[Option<i64>],
) -> (Option<Value>, Option<Value>) {
    let calls = seeds.len();
    let mut engine = Engine::new();
    let agentic = !matches!(path, ScriptToolPath::Declarative);
    engine
        .apply_command(Command::DeployProcess(script_tool_parity_process(agentic)))
        .unwrap();
    let mut root = BTreeMap::from([("r".to_string(), Value::Int(0))]);
    if !agentic {
        root.insert(
            "tools".to_string(),
            Value::List(vec![Value::Str("Inc".into()); calls]),
        );
    }
    let mut events = engine
        .apply_command(Command::create_instance_with("p", root))
        .unwrap();
    let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
    let activations: Vec<_> = seeds
        .iter()
        .map(|seed| match seed {
            Some(v) => activate_element_with("Inc", &[("r", Value::Int(*v))]),
            None => activate_element("Inc"),
        })
        .collect();
    match path {
        ScriptToolPath::AgentJob => {
            let agent = engine
                .activate_jobs("agent", "W", 10, 1_000, 0)
                .pop()
                .unwrap();
            events.extend(
                engine
                    .apply_command(Command::complete_job_with_result(
                        agent.key,
                        BTreeMap::new(),
                        crate::model::AdHocJobResult {
                            activate_elements: activations,
                            ..Default::default()
                        },
                    ))
                    .unwrap(),
            );
        }
        ScriptToolPath::ExternalCommand => {
            let agent = engine
                .activate_jobs("agent", "W", 10, 1_000, 0)
                .pop()
                .unwrap();
            events.extend(
                engine
                    .apply_command(Command::ActivateAdHocActivities {
                        ad_hoc_instance_key: agent.element_instance_key,
                        activate_elements: activations,
                        cancel_remaining: false,
                    })
                    .unwrap(),
            );
        }
        ScriptToolPath::Declarative => {}
    }
    let container = *engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .keys()
        .next()
        .unwrap_or(&0);
    // An agentic container awaits the next turn (collection read live); a
    // declarative one completed and propagated its collection to the root.
    let results = container_output_collection(&engine, inst, container, "results")
        .or_else(|| io_var(&engine, inst, "results"))
        .or_else(|| merged_var(&events, "results"));
    let r = io_var(&engine, inst, "r").or_else(|| merged_var(&events, "r"));
    (results, r)
}

/// #3099: the same script-tool set yields an identical `outputElement`
/// sequence and identical variables whichever path activates it, including
/// siblings in one batch that read and write the SAME leaf (each must see the
/// earlier sibling's still-pending write).
#[test]
fn adhoc_script_tool_outputs_are_identical_across_activation_paths() {
    for calls in 1..=3usize {
        let seeds = vec![None; calls];
        let expected = (
            Some(Value::List((1..=calls as i64).map(Value::Int).collect())),
            Some(Value::Int(calls as i64)),
        );
        for path in [
            ScriptToolPath::AgentJob,
            ScriptToolPath::ExternalCommand,
            ScriptToolPath::Declarative,
        ] {
            assert_eq!(
                run_script_tool_path(path, &seeds),
                expected,
                "{path:?} with {calls} sibling call(s)"
            );
        }
    }
}

/// #3099: a per-call seed of the leaf `r` is captured by that call's own
/// scope, while an unseeded sibling in the same batch reads the earlier
/// siblings' pending root write — identically for both per-call-seed paths
/// (a declarative collection carries no per-call seed).
/// `(per-call seeds of r, expected outputs, expected root r)`.
type SeededCase = (&'static [Option<i64>], Vec<i64>, i64);

#[test]
fn adhoc_seeded_script_tool_outputs_are_identical_across_activation_paths() {
    let cases: [SeededCase; 4] = [
        (&[Some(10)], vec![11], 0),
        (&[Some(10), None], vec![11, 1], 1),
        (&[None, Some(10), None], vec![1, 11, 2], 2),
        (&[None, Some(0)], vec![1, 1], 1),
    ];
    for (seeds, outputs, root) in cases {
        let expected = (
            Some(Value::List(outputs.into_iter().map(Value::Int).collect())),
            Some(Value::Int(root)),
        );
        for path in [ScriptToolPath::AgentJob, ScriptToolPath::ExternalCommand] {
            assert_eq!(
                run_script_tool_path(path, seeds),
                expected,
                "{path:?} with seeds {seeds:?}"
            );
        }
    }
}

/// #3099 review: the inline boundary fan-out path activates `calls` sibling
/// `r := r + 1` scripts BEFORE applying any of their events, so each reads
/// the earlier siblings' still-pending (buffered) writes. Returns the same
/// observable outcome as `run_script_tool_path`.
fn run_boundary_fanout_script_tools(calls: usize) -> (Option<Value>, Option<Value>) {
    let mut scripts = String::new();
    let mut flows = String::new();
    for i in 0..calls {
        scripts.push_str(&format!(
            r#"<bpmn:scriptTask id="Inc{i}"><bpmn:extensionElements>
              <zeebe:script expression="=r + 1" resultVariable="r" />
            </bpmn:extensionElements></bpmn:scriptTask>
            <bpmn:sequenceFlow id="b{i}" sourceRef="tmo" targetRef="Inc{i}" />"#
        ));
    }
    flows.push_str(
        r#"<bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
           <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />"#,
    );
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=r" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="review">
              <bpmn:extensionElements><zeebe:taskDefinition type="review-type" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:boundaryEvent id="tmo" attachedToRef="review" cancelActivity="false">
              <bpmn:messageEventDefinition messageRef="M" />
            </bpmn:boundaryEvent>
            {scripts}
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          {flows}
        </bpmn:process>
        <bpmn:message id="M" name="tool-timeout">
          <bpmn:extensionElements><zeebe:subscription correlationKey="=cid" /></bpmn:extensionElements>
        </bpmn:message>
      </bpmn:definitions>"#
    );
    let mut engine = Engine::new();
    engine.set_adhoc_tool_boundaries(true);
    engine.set_adhoc_script_tools(true);
    for def in crate::bpmn::parse_bpmn(&xml).unwrap() {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let mut events = engine
        .apply_command(Command::create_instance_with(
            "p",
            vars(&[("cid", Value::Str("C1".into())), ("r", Value::Int(0))]),
        ))
        .unwrap();
    let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    events.extend(
        engine
            .apply_command(Command::complete_job_with_result(
                agent.key,
                BTreeMap::new(),
                crate::model::AdHocJobResult {
                    activate_elements: vec![activate_element("review")],
                    ..Default::default()
                },
            ))
            .unwrap(),
    );
    events.extend(engine.correlate_message("tool-timeout", "C1", BTreeMap::new(), 0));
    let container = agent.element_instance_key;
    let results = container_output_collection(&engine, inst, container, "results")
        .or_else(|| io_var(&engine, inst, "results"))
        .or_else(|| merged_var(&events, "results"));
    let r = io_var(&engine, inst, "r").or_else(|| merged_var(&events, "r"));
    (results, r)
}

/// #3099 review: the inline boundary fan-out (the one path that passes a
/// NON-empty pending-event buffer) yields the same ordered `outputElement`
/// collection and root `r` as the other activation paths.
#[test]
fn adhoc_boundary_fanout_script_tool_outputs_match_other_activation_paths() {
    for calls in 1..=3usize {
        let expected = (
            Some(Value::List((1..=calls as i64).map(Value::Int).collect())),
            Some(Value::Int(calls as i64)),
        );
        assert_eq!(
            run_script_tool_path(ScriptToolPath::AgentJob, &vec![None; calls]),
            expected,
            "AgentJob reference with {calls} call(s)"
        );
        assert_eq!(
            run_boundary_fanout_script_tools(calls),
            expected,
            "boundary fan-out with {calls} sibling call(s)"
        );
    }
}

/// #3082: a tool's path seed is dropped when its `#innerInstance` ends, not
/// by an O(n) sweep of every seed on each `AdHocToolCompleted`; draining n
/// seeded tools therefore costs O(n log n), and the teardown alone clears it.
#[test]
fn adhoc_path_seed_dropped_at_inner_instance_teardown() {
    let mut engine = Engine::new();
    let inst = start_ai_agent_turn(
        &mut engine,
        ai_agent_seeded_chain_process(
            r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
                 <zeebe:taskDefinition type="toolA" /></bpmn:extensionElements></bpmn:serviceTask>"#,
        ),
        "Head",
    );
    let seeds = |e: &Engine| -> Vec<Key> {
        e.state().instances[&inst]
            .adhoc_instances
            .values()
            .flat_map(|a| a.path_seeds.keys().copied())
            .collect()
    };
    let inner = seeds(&engine);
    assert_eq!(inner.len(), 1, "the seeded tool records one path seed");
    let element_id = engine.state().instances[&inst]
        .active
        .get(&inner[0])
        .cloned()
        .expect("inner instance is live");
    crate::state::apply(
        engine.state_mut(),
        &Event::ElementCompleted {
            instance_key: inst,
            element_instance_key: inner[0],
            element_id,
            ended_at: 0,
        },
    );
    assert!(
        seeds(&engine).is_empty(),
        "the inner instance's teardown drops its seed"
    );
}

/// #2980: a non-interrupting boundary parked (STEP_BUDGET_EXCEEDED) while its
/// unmapped host completes with an updated seeded value. The host's scope is
/// torn down at completion, so the update must reach the `#innerInstance`
/// seed first, or resuming the boundary seeds its handler with the stale
/// original (`toolCallResult = ""` instead of `24`).
/// Covers a leaf host and a host chaining into a follow-up, and (`deferred`)
/// a chained host whose satisfied completion condition defers container
/// completion (`cancelRemainingInstances="false"`) behind the parked boundary.
fn parked_boundary_handler_sees_updated_seed(chained: bool, deferred: bool) {
    let container = if deferred {
        r#"cancelRemainingInstances="false"><bpmn:completionCondition>=true</bpmn:completionCondition>"#
    } else {
        ""
    };
    let chain = if chained {
        r#"<bpmn:serviceTask id="Next"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolN" /></bpmn:extensionElements></bpmn:serviceTask>
           <bpmn:sequenceFlow id="nf" sourceRef="Head" targetRef="Next" />"#
    } else {
        ""
    };
    let mut engine = Engine::new();
    engine.set_adhoc_tool_boundaries(true);
    let def = ai_agent_process_with_container(
        container,
        &format!(
            r#"{chain}<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" /></bpmn:extensionElements></bpmn:serviceTask>
           <bpmn:boundaryEvent id="nb" attachedToRef="Head" cancelActivity="false">
             <bpmn:signalEventDefinition signalRef="Sig" />
           </bpmn:boundaryEvent>
           <bpmn:serviceTask id="JobB"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolB" /></bpmn:extensionElements></bpmn:serviceTask>
           <bpmn:sequenceFlow id="bf" sourceRef="nb" targetRef="JobB" />"#
        ),
    );
    start_ai_agent_turn(&mut engine, def, "Head");
    engine.set_activation_budget_for_test(0);
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "tool-signal".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    let incidents = engine.active_incidents();
    assert_eq!(incidents.len(), 1, "the boundary activation parks");
    let incident_key = incidents[0].key;
    engine.set_activation_budget_for_test(crate::engine::step_budget::MAX_ACTIVATIONS_PER_COMMAND);
    complete_head_job(&mut engine, &[("toolCallResult", Value::Int(24))]);
    engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();
    let b = job_b_variables(&mut engine);
    assert_eq!(
        b.get("toolCallResult"),
        Some(&Value::Int(24)),
        "the resumed handler sees the host's update, not the stale seed"
    );
    assert_eq!(b.get("toolCall"), Some(&tool_call("call-1", 3, 5)));
}

#[test]
fn adhoc_parked_boundary_handler_sees_the_leaf_hosts_updated_seed() {
    parked_boundary_handler_sees_updated_seed(false, false);
}

#[test]
fn adhoc_parked_boundary_handler_sees_the_chained_hosts_updated_seed() {
    parked_boundary_handler_sees_updated_seed(true, false);
}

#[test]
fn adhoc_parked_boundary_handler_sees_the_deferred_chained_hosts_updated_seed() {
    parked_boundary_handler_sees_updated_seed(true, true);
}

/// #2981: a seeded chain `Head (callActivity, no outputs) -> Next (job)` with
/// `r = ""` seeded. The child returns `r = 24`. `propagate` sets the call
/// activity's `propagateAllChildVariables`; returns the `r` the follow-up sees.
fn seeded_call_activity_chain_follow_up_r(propagate: bool) -> Option<Value> {
    let mut engine = Engine::new();
    let head = format!(
        r#"<bpmn:callActivity id="Head"><bpmn:extensionElements>
             <zeebe:calledElement processId="child" propagateAllChildVariables="{propagate}" />
           </bpmn:extensionElements></bpmn:callActivity>
           <bpmn:serviceTask id="Next"><bpmn:extensionElements>
             <zeebe:taskDefinition type="next" /></bpmn:extensionElements></bpmn:serviceTask>
           <bpmn:sequenceFlow id="inner" sourceRef="Head" targetRef="Next" />"#
    );
    let defs = leaf_r_processes(
        &head,
        r#"<bpmn:process id="child">
             <bpmn:startEvent id="cs" />
             <bpmn:serviceTask id="cw"><bpmn:extensionElements>
               <zeebe:taskDefinition type="child-work" /></bpmn:extensionElements></bpmn:serviceTask>
             <bpmn:endEvent id="ce" />
             <bpmn:sequenceFlow id="c1" sourceRef="cs" targetRef="cw" />
             <bpmn:sequenceFlow id="c2" sourceRef="cw" targetRef="ce" />
           </bpmn:process>"#,
    );
    start_seeded_r_turn(&mut engine, defs, "Head");
    let job = engine
        .activate_jobs("child-work", "W", 10, 1_000, 0)
        .pop()
        .expect("child job");
    engine
        .apply_command(Command::complete_job_with(
            job.key,
            vars(&[("r", Value::Int(24))]),
        ))
        .unwrap();
    let next = engine
        .activate_jobs("next", "W", 10, 1_000, 0)
        .pop()
        .expect("Next chained from Head");
    next.variables.get("r").cloned()
}

#[test]
fn adhoc_seeded_call_activity_chain_propagates_child_value_to_follow_up() {
    assert_eq!(
        seeded_call_activity_chain_follow_up_r(true),
        Some(Value::Int(24)),
        "propagateAllChildVariables=true: the child's value replaces the seed"
    );
}

#[test]
fn adhoc_seeded_call_activity_chain_without_propagation_keeps_the_seed() {
    assert_eq!(
        seeded_call_activity_chain_follow_up_r(false),
        Some(Value::Str(String::new())),
        "propagateAllChildVariables=false: nothing crosses back, the seed stays"
    );
}

/// The observable outcome of a `Head -> JobB` chain: what JobB sees and the
/// `toolCallResults` the re-emitted agent job reads.
fn seeded_chain_outcome(
    head: &str,
    marked_completion: bool,
    recover: bool,
) -> (BTreeMap<String, Value>, Option<Value>) {
    let mut engine = Engine::new();
    engine.set_adhoc_script_tools(false);
    start_ai_agent_turn(&mut engine, ai_agent_seeded_chain_process(head), "Head");
    let seeded: usize = engine
        .state()
        .instances
        .values()
        .flat_map(|i| i.adhoc_instances.values())
        .map(|a| a.path_seeds.len())
        .sum();
    assert_eq!(seeded, 0, "the unmarked activation records no path seed");
    if recover {
        #[cfg(feature = "serde")]
        {
            engine = Engine::from_snapshot(engine.snapshot());
        }
    }
    // The gate (possibly) opens while Head is in flight.
    engine.set_adhoc_script_tools(marked_completion);
    complete_head_job(
        &mut engine,
        &[("toolCallResult", Value::Int(24)), ("r", Value::Int(24))],
    );
    let job_b = engine
        .activate_jobs("toolB", "W", 10, 1_000, 0)
        .pop()
        .expect("JobB chained from Head");
    let job_b_vars = job_b.variables.as_ref().clone();
    engine
        .apply_command(Command::complete_job(job_b.key))
        .unwrap();
    let agent = engine
        .activate_jobs("agent", "W", 10, 1_000, 0)
        .pop()
        .expect("agent re-emits after the chain drains");
    (job_b_vars, agent.variables.get("toolCallResults").cloned())
}

/// #2979 (review of #2911): a seeded tool activated under an UNMARKED entry
/// records no path seed. If it completes after the `adhoc-script-tools-v1`
/// gate opens, its in-flight path must keep the previous release's routing:
/// the result is not captured into a tool-local scope that the (seedless)
/// hand-off never carries, so neither the follow-up nor `outputElement` loses
/// it. Pinned as an equivalence against an all-unmarked run, over plain,
/// output-mapped and input-mapped tools, with and without a snapshot recovery
/// between the activation and the completion.
#[test]
fn adhoc_unmarked_activation_marked_completion_keeps_legacy_routing() {
    let heads = [
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" /></bpmn:extensionElements></bpmn:serviceTask>"#,
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" /><zeebe:ioMapping>
               <zeebe:output source="=r" target="toolCallResult" />
             </zeebe:ioMapping></bpmn:extensionElements></bpmn:serviceTask>"#,
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" /><zeebe:ioMapping>
               <zeebe:input source="=toolCallResult" target="toolCallResult" />
             </zeebe:ioMapping></bpmn:extensionElements></bpmn:serviceTask>"#,
        r#"<bpmn:serviceTask id="Head"><bpmn:extensionElements>
             <zeebe:taskDefinition type="toolA" /><zeebe:ioMapping>
               <zeebe:input source="=1" target="r" />
             </zeebe:ioMapping></bpmn:extensionElements></bpmn:serviceTask>"#,
    ];
    for head in heads {
        let legacy = seeded_chain_outcome(head, false, false);
        assert_eq!(
            legacy.0.get("toolCallResult"),
            Some(&Value::Int(24)),
            "{head}"
        );
        // Snapshot recovery needs the `serde` feature; default builds still
        // pin the in-memory gate transition.
        let recovers: &[bool] = if cfg!(feature = "serde") {
            &[false, true]
        } else {
            &[false]
        };
        for &recover in recovers {
            let mixed = seeded_chain_outcome(head, true, recover);
            assert_eq!(mixed, legacy, "recover={recover}: {head}");
        }
    }
}

/// #3383: a user-task ad-hoc TOOL lives only in its container's catalog (it
/// is pruned from the executable graph), so listener resolution through
/// `ProcessDefinition.elements` never saw it and global task listeners
/// silently skipped it — the tool's `UserTaskCreated` ran no creating chain.
/// A global listener must fire on it exactly as on an ordinary user task:
/// the creating chain gates the task, the initial assignee is routed through
/// the assigning chain, and completing still drains the tool.
#[test]
fn global_task_listeners_fire_on_user_task_tools() {
    use crate::global_listeners::{
        GlobalListenerSource, GlobalTaskListener, GlobalTaskListenerEventType as G,
    };
    let mut engine = Engine::new();
    engine
        .apply_command(Command::CreateGlobalTaskListener {
            listener: GlobalTaskListener {
                id: "audit".to_string(),
                job_type: "global-audit".to_string(),
                event_types: vec![G::Creating, G::Assigning, G::Completing],
                retries: 3,
                after_non_global: false,
                priority: 0,
                source: GlobalListenerSource::Api,
            },
            distributed: false,
            revision: 0,
        })
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_with_user_task_tool()))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    let activated = engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("ask")],
                ..Default::default()
            },
        ))
        .unwrap();
    let (user_task_key, created_assignee) = activated
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated {
                user_task_key,
                element_id,
                assignee,
                ..
            } if element_id == "ask" => Some((*user_task_key, assignee.clone())),
            _ => None,
        })
        .expect("user task created");
    assert_eq!(
        created_assignee, None,
        "the initial assignee is deferred to the assigning chain"
    );
    let creating: Vec<_> = activated
        .iter()
        .filter_map(|e| match e {
            Event::TaskListenerJobCreated {
                job_type,
                event_type,
                user_task_key: k,
                ..
            } if *k == user_task_key => Some((job_type.clone(), *event_type)),
            _ => None,
        })
        .collect();
    assert_eq!(
        creating,
        vec![(
            "global-audit".to_string(),
            crate::model::TaskListenerEventType::Creating
        )],
        "the global creating listener fires on the tool's user task"
    );
    // Creating drains → assigning chain for the initial assignee.
    let after_creating = complete_one(&mut engine, "global-audit");
    assert!(
        after_creating.iter().any(|e| matches!(
            e,
            Event::TaskListenerJobCreated {
                event_type: crate::model::TaskListenerEventType::Assigning,
                ..
            }
        )),
        "the initial assignee routes through the global assigning listener"
    );
    complete_one(&mut engine, "global-audit");
    assert_eq!(
        engine
            .state
            .user_tasks
            .get(&user_task_key)
            .and_then(|t| t.assignee.clone())
            .as_deref(),
        Some("alice")
    );
    // Completing fires the global completing listener, then drains the tool.
    let completing = engine
        .apply_command(Command::complete_user_task_with(
            user_task_key,
            BTreeMap::from([("result".to_string(), Value::Str("ok".to_string()))]),
        ))
        .unwrap();
    assert!(completing.iter().any(|e| matches!(
        e,
        Event::TaskListenerJobCreated {
            event_type: crate::model::TaskListenerEventType::Completing,
            ..
        }
    )));
    complete_one(&mut engine, "global-audit");
    assert!(
        engine
            .instance(inst)
            .unwrap()
            .adhoc_instances
            .values()
            .all(|a| a.active.is_empty()),
        "the tool drains after the completing chain"
    );
}
