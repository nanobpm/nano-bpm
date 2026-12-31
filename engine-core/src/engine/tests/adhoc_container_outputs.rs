//! #4222: an ad-hoc sub-process applies its own `zeebe:output` mappings when
//! it completes (Zeebe `AdHocSubProcessProcessor#onComplete`: propagate the
//! output collection, then apply the output mappings), on every way a
//! container can complete. The Camunda AI Agent connector returns its answer
//! exactly this way (`<zeebe:output source="=agent" target="agent" />`).
use super::*;

/// How the container under test is shaped.
#[derive(Clone, Copy, Default)]
struct Shape {
    /// `None`: no `<completionCondition>`; `Some(cancel)`: `=done = true`
    /// with `cancelRemainingInstances=cancel`.
    condition: Option<bool>,
    /// A declarative (BPMN_TASK) container driven by `=tools`, no agent job.
    declarative: bool,
    /// An `end` execution listener (`end-listener`) on the container.
    end_listener: bool,
    /// A multi-instance container over `=items`.
    multi_instance: bool,
    /// An output mapping that fails until `base` is defined.
    failing: bool,
    /// Two `end` listeners, and a container-local `toolCount` (input-mapped
    /// to `-1`) that the `toolCount` output mapping changes.
    shadowed: bool,
}

/// The container's own output mappings: the connector's `agent -> agent`,
/// plus one that reads the accumulated output collection (proves the
/// collection is visible to the mappings).
fn outputs_xml(failing: bool) -> &'static str {
    if failing {
        r#"<zeebe:output source="=agent" target="agent" />
                <zeebe:output source="=assert(base, base instance of number) + 1" target="fixed" />"#
    } else {
        r#"<zeebe:output source="=agent" target="agent" />
                <zeebe:output source="=count(results)" target="toolCount" />"#
    }
}

fn container_process(shape: Shape) -> ProcessDefinition {
    let cancel_attr = match shape.condition {
        Some(false) => r#" cancelRemainingInstances="false""#,
        _ => "",
    };
    let condition = match shape.condition {
        Some(_) => "<bpmn:completionCondition>=done = true</bpmn:completionCondition>",
        None => "",
    };
    let worker = if shape.declarative {
        r#"<zeebe:adHoc activeElementsCollection="=tools" outputCollection="results" outputElement="=result" />"#
    } else {
        r#"<zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />"#
    };
    let listener = if shape.shadowed {
        r#"<zeebe:executionListeners>
                <zeebe:executionListener eventType="end" type="end-listener" />
                <zeebe:executionListener eventType="end" type="end-listener-2" />
              </zeebe:executionListeners>"#
    } else if shape.end_listener {
        r#"<zeebe:executionListeners>
                <zeebe:executionListener eventType="end" type="end-listener" />
              </zeebe:executionListeners>"#
    } else {
        ""
    };
    let mi = if shape.multi_instance {
        r#"<bpmn:multiInstanceLoopCharacteristics>
              <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" />
            </bpmn:multiInstanceLoopCharacteristics>"#
    } else {
        ""
    };
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent"{cancel_attr}>
            <bpmn:extensionElements>
              {worker}
              {listener}
              <zeebe:ioMapping>
                <zeebe:input source="={{responseText: null}}" target="agent" />
                {shadow_input}
                {outputs}
              </zeebe:ioMapping>
            </bpmn:extensionElements>
            {mi}
            {condition}
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:serviceTask id="toolB">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:serviceTask id="after">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="after" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="after" />
          <bpmn:sequenceFlow id="f3" sourceRef="after" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#,
        outputs = outputs_xml(shape.failing),
        shadow_input = if shape.shadowed {
            r#"<zeebe:input source="=-1" target="toolCount" />"#
        } else {
            ""
        },
    );
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

fn start(shape: Shape, legacy: bool) -> (Engine, Key) {
    let mut engine = Engine::new();
    engine.set_adhoc_container_outputs(!legacy);
    engine
        .apply_command(Command::DeployProcess(container_process(shape)))
        .unwrap();
    let mut variables = BTreeMap::new();
    if shape.declarative {
        variables.insert(
            "tools".to_string(),
            Value::List(vec![Value::Str("toolA".into()), Value::Str("toolB".into())]),
        );
    }
    if shape.multi_instance {
        variables.insert("items".to_string(), Value::List(vec![Value::Int(1)]));
    }
    let inst = create_instance_with_vars(&mut engine, "p", variables);
    (engine, inst)
}

/// The pending agent job (locking it; an already-locked one stays locked).
fn agent_job(engine: &mut Engine) -> (Key, Key) {
    engine.activate_jobs("agent-worker", "W", 10, 60_000, 0);
    engine
        .state
        .jobs
        .values()
        .find(|j| j.job_type == "agent-worker")
        .map(|j| (j.key, j.element_instance_key))
        .expect("agent job")
}

fn answer() -> Value {
    Value::Map(BTreeMap::from([(
        "responseText".to_string(),
        Value::Str("the answer".into()),
    )]))
}

/// The agent's turn: return `agent.responseText` (local to the container, as
/// the connector does) and either activate `tools` or report completion.
fn agent_turn(engine: &mut Engine, tools: &[&str], done: bool) -> Vec<Event> {
    let (job_key, _) = agent_job(engine);
    engine
        .apply_command(Command::complete_job_with_result(
            job_key,
            BTreeMap::from([("agent".to_string(), answer())]),
            crate::model::AdHocJobResult {
                activate_elements: tools.iter().map(|t| activate_element(t)).collect(),
                completion_condition_fulfilled: done,
                ..Default::default()
            },
        ))
        .unwrap()
}

fn complete_tool(engine: &mut Engine, element_id: &str, done: bool) -> Vec<Event> {
    // Lock every pending tool job (an already-locked one stays locked).
    engine.activate_jobs("tool", "W", 10, 60_000, 0);
    let job_key = engine
        .state
        .jobs
        .values()
        .find(|j| j.job_type == "tool" && j.element_id == element_id)
        .unwrap_or_else(|| panic!("{element_id} job"))
        .key;
    engine
        .apply_command(Command::complete_job_with(
            job_key,
            BTreeMap::from([
                ("result".to_string(), Value::Str(element_id.into())),
                ("done".to_string(), Value::Bool(done)),
            ]),
        ))
        .unwrap()
}

fn root(engine: &Engine, inst: Key, name: &str) -> Option<Value> {
    engine.instance(inst).unwrap().variables.get(name).cloned()
}

/// The process continued past the container: `after` holds a job.
fn reached_after(engine: &Engine) -> bool {
    engine.state.jobs.values().any(|j| j.job_type == "after")
}

fn assert_outputs_applied(engine: &Engine, inst: Key, tools: i64) {
    assert!(
        reached_after(engine),
        "the container completed and flowed on"
    );
    assert_eq!(
        root(engine, inst, "toolCount"),
        Some(Value::Int(tools)),
        "the output mapping reads the propagated output collection"
    );
}

#[test]
fn agent_reported_completion_applies_the_container_output_mappings() {
    let (mut engine, inst) = start(Shape::default(), false);
    agent_turn(&mut engine, &[], true);
    assert_outputs_applied(&engine, inst, 0);
    assert_eq!(
        root(&engine, inst, "agent"),
        Some(answer()),
        "the agent's answer leaves the container through `agent -> agent`"
    );
}

#[test]
fn an_unmarked_entry_keeps_the_previous_release_completion() {
    // The cluster-version gate: an entry written before every member supports
    // #4222 applies exactly as the previous release did.
    let (mut engine, inst) = start(Shape::default(), true);
    agent_turn(&mut engine, &[], true);
    assert!(reached_after(&engine));
    assert_eq!(root(&engine, inst, "agent"), None);
    assert_eq!(root(&engine, inst, "toolCount"), None);
}

#[test]
fn completion_condition_with_cancel_remaining_applies_the_output_mappings() {
    let shape = Shape {
        condition: Some(true),
        ..Shape::default()
    };
    let (mut engine, inst) = start(shape, false);
    agent_turn(&mut engine, &["toolA", "toolB"], false);
    complete_tool(&mut engine, "toolA", true);
    assert_outputs_applied(&engine, inst, 1);
    assert_eq!(root(&engine, inst, "agent"), Some(answer()));
}

#[test]
fn completion_condition_without_cancel_remaining_applies_the_output_mappings() {
    let shape = Shape {
        condition: Some(false),
        ..Shape::default()
    };
    let (mut engine, inst) = start(shape, false);
    agent_turn(&mut engine, &["toolA", "toolB"], false);
    complete_tool(&mut engine, "toolA", true);
    assert!(!reached_after(&engine), "deferred while toolB runs");
    complete_tool(&mut engine, "toolB", false);
    assert_outputs_applied(&engine, inst, 2);
    assert_eq!(root(&engine, inst, "agent"), Some(answer()));
}

#[test]
fn tools_draining_with_no_agent_turn_apply_the_output_mappings() {
    let shape = Shape {
        declarative: true,
        ..Shape::default()
    };
    let (mut engine, inst) = start(shape, false);
    complete_tool(&mut engine, "toolA", false);
    complete_tool(&mut engine, "toolB", false);
    assert_outputs_applied(&engine, inst, 2);
    // The input-mapped `agent` is local to the container until the output
    // mapping carries it out.
    assert_eq!(
        root(&engine, inst, "agent"),
        Some(Value::Map(BTreeMap::from([(
            "responseText".to_string(),
            Value::Null
        )])))
    );
}

#[test]
fn an_end_listener_sees_the_mapped_outputs_and_the_container_completes() {
    let shape = Shape {
        end_listener: true,
        ..Shape::default()
    };
    let (mut engine, inst) = start(shape, false);
    // A turn with no activations completes the container naturally (the
    // `end` gate covers only a natural completion).
    agent_turn(&mut engine, &[], false);
    // Output mappings are applied before the end listeners run (Zeebe).
    assert_eq!(root(&engine, inst, "agent"), Some(answer()));
    let listener = engine
        .activate_jobs("end-listener", "W", 10, 60_000, 0)
        .into_iter()
        .next()
        .expect("end listener job");
    assert_eq!(listener.variables.get("agent"), Some(&answer()));
    assert!(!reached_after(&engine), "parked on the end listener");
    engine
        .apply_command(Command::complete_job(listener.key))
        .unwrap();
    assert_outputs_applied(&engine, inst, 0);
}

#[test]
fn every_end_listener_sees_a_mapped_output_that_changes_a_container_local() {
    let shape = Shape {
        shadowed: true,
        ..Shape::default()
    };
    let (mut engine, inst) = start(shape, false);
    agent_turn(&mut engine, &[], false);
    for job_type in ["end-listener", "end-listener-2"] {
        let listener = engine
            .activate_jobs(job_type, "W", 10, 60_000, 0)
            .into_iter()
            .next()
            .unwrap_or_else(|| panic!("{job_type} job"));
        // The mapped value (0 tools), not the stale container local (-1).
        assert_eq!(
            listener.variables.get("toolCount"),
            Some(&Value::Int(0)),
            "{job_type}"
        );
        assert!(!reached_after(&engine), "parked on {job_type}");
        engine
            .apply_command(Command::complete_job(listener.key))
            .unwrap();
    }
    assert_outputs_applied(&engine, inst, 0);
}

#[test]
fn a_multi_instance_container_applies_its_output_mappings_per_child() {
    let shape = Shape {
        multi_instance: true,
        ..Shape::default()
    };
    let (mut engine, inst) = start(shape, false);
    let (_, child) = agent_job(&mut engine);
    let events = agent_turn(&mut engine, &[], true);
    assert_outputs_applied(&engine, inst, 0);
    // `agent` is input-mapped, so the body scope defines it and the child's
    // mapped answer lands there (the multi-instance write-through, #1982);
    // it must leave the child either way, exactly once.
    let answered = events
        .iter()
        .filter(|e| match e {
            Event::ScopedVariablesUpdated {
                scope_key,
                variables,
                ..
            } => *scope_key != child && variables.get("agent") == Some(&answer()),
            Event::VariablesUpdated { variables, .. } => variables.get("agent") == Some(&answer()),
            _ => false,
        })
        .count();
    assert_eq!(
        answered, 1,
        "the child's answer leaves it once: {events:#?}"
    );
}

#[test]
fn a_failing_output_mapping_parks_the_container_and_resolves_once() {
    let shape = Shape {
        condition: Some(true),
        failing: true,
        ..Shape::default()
    };
    let (mut engine, inst) = start(shape, false);
    let mut all = agent_turn(&mut engine, &["toolA", "toolB"], false);
    all.extend(complete_tool(&mut engine, "toolA", true));

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "one incident: {active:?}");
    assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
    assert_eq!(active[0].element_id, "agent");
    assert!(matches!(
        active[0].redrive,
        Some(state::IoMappingRedrive::AdHocContainerCompletion { cancel: true })
    ));
    let incident_key = active[0].key;
    // Nothing moved: no teardown, no propagation, the container is resumable.
    assert!(!reached_after(&engine));
    assert_eq!(root(&engine, inst, "results"), None);
    assert_eq!(root(&engine, inst, "agent"), None);
    assert_eq!(
        engine.instance(inst).unwrap().adhoc_instances.len(),
        1,
        "the container's runtime state is intact"
    );
    let terminated_b = |events: &[Event]| {
        events
            .iter()
            .filter(|e| {
                matches!(e, Event::ElementTerminated { element_id, .. } if element_id.as_str() == "toolB")
            })
            .count()
    };
    assert_eq!(terminated_b(&all), 0, "toolB is not torn down yet");

    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("base".to_string(), Value::Int(1))]),
        ))
        .unwrap();
    let resolved = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(engine.active_incidents().is_empty());
    assert!(reached_after(&engine), "the redriven completion flowed on");
    assert_eq!(terminated_b(&resolved), 1, "toolB torn down exactly once");
    let results_writes = resolved
        .iter()
        .filter(|e| match e {
            Event::VariablesUpdated { variables, .. } => variables.contains_key("results"),
            _ => false,
        })
        .count();
    assert_eq!(results_writes, 1, "the collection propagated exactly once");
    assert_eq!(root(&engine, inst, "fixed"), Some(Value::Int(2)));
    assert_eq!(root(&engine, inst, "agent"), Some(answer()));
    assert_eq!(
        root(&engine, inst, "results"),
        Some(Value::List(vec![Value::Str("toolA".into())]))
    );
}

/// A container nested as a tool of another ad-hoc sub-process: its own output
/// mappings project into the parent container's scope as its tool result.
#[test]
fn a_nested_container_applies_its_output_mappings_into_the_parent() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="outer">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="outer-worker" />
              <zeebe:adHoc outputCollection="outerResults" outputElement="=agent" />
            </bpmn:extensionElements>
            <bpmn:adHocSubProcess id="agent">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="agent-worker" />
                <zeebe:adHoc outputCollection="results" outputElement="=result" />
                <zeebe:ioMapping>
                  <zeebe:input source="={responseText: null}" target="agent" />
                  <zeebe:output source="=agent" target="agent" />
                </zeebe:ioMapping>
              </bpmn:extensionElements>
              <bpmn:serviceTask id="toolA">
                <bpmn:extensionElements>
                  <zeebe:taskDefinition type="tool" />
                </bpmn:extensionElements>
              </bpmn:serviceTask>
            </bpmn:adHocSubProcess>
          </bpmn:adHocSubProcess>
          <bpmn:serviceTask id="after">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="after" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="outer" />
          <bpmn:sequenceFlow id="f2" sourceRef="outer" targetRef="after" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let outer = engine
        .activate_jobs("outer-worker", "W", 10, 60_000, 0)
        .into_iter()
        .next()
        .expect("outer agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            outer.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("agent")],
                ..Default::default()
            },
        ))
        .unwrap();
    agent_turn(&mut engine, &[], true);
    // The nested container's answer reached the outer container's collection
    // through its output mapping.
    let outer_job = engine
        .activate_jobs("outer-worker", "W", 10, 60_000, 0)
        .into_iter()
        .next()
        .expect("outer agent re-emitted after the nested tool drained");
    assert_eq!(
        outer_job.variables.get("outerResults"),
        Some(&Value::List(vec![answer()]))
    );
    engine
        .apply_command(Command::complete_job_with_result(
            outer_job.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(reached_after(&engine));
    assert_eq!(
        root(&engine, inst, "outerResults"),
        Some(Value::List(vec![answer()]))
    );
}

// --- #4222: the replicated one-way activation latch -------------------------
//
// A Raft entry is marked only while the leader sees EVERY member support
// `adhoc-container-outputs-v1`. A member restart (or a new leader that has not
// yet learnt its peers) leaves later entries unmarked, so the semantics must
// not hang off the per-entry mark alone: the first marked entry records a
// durable latch, and from then on every completion applies the mappings.

/// Starts the shape under the REPLICATED envelope: deploy (and so the latch,
/// when `marked`) under `marked`, then every later command unmarked, as a
/// leader that lost sight of a voter would propose them.
fn start_replicated(shape: Shape, marked: bool) -> (Engine, Key, Vec<Event>) {
    let mut engine = Engine::new();
    engine.set_adhoc_container_outputs_envelope(marked);
    let log = engine
        .apply_command(Command::DeployProcess(container_process(shape)))
        .unwrap();
    engine.set_adhoc_container_outputs_envelope(false);
    let mut variables = BTreeMap::new();
    if shape.declarative {
        variables.insert(
            "tools".to_string(),
            Value::List(vec![Value::Str("toolA".into()), Value::Str("toolB".into())]),
        );
    }
    let inst = create_instance_with_vars(&mut engine, "p", variables);
    (engine, inst, log)
}

fn activations(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::AdhocContainerOutputsActivated { .. }))
        .count()
}

#[test]
fn the_first_marked_entry_records_the_latch_without_an_adhoc_completion() {
    let mut engine = Engine::new();
    engine.set_adhoc_container_outputs_envelope(true);
    let first = engine
        .apply_command(Command::DeployProcess(container_process(Shape::default())))
        .unwrap();
    assert_eq!(
        activations(&first),
        1,
        "activated on the first marked entry"
    );
    assert!(engine.adhoc_container_outputs_latched());
    let second = engine
        .apply_command(Command::DeployProcess(container_process(Shape::default())))
        .unwrap();
    assert_eq!(activations(&second), 0, "recorded once");
}

#[test]
fn a_local_setting_never_records_the_latch() {
    let mut engine = Engine::new();
    engine.set_adhoc_container_outputs(true);
    let events = engine
        .apply_command(Command::DeployProcess(container_process(Shape::default())))
        .unwrap();
    assert_eq!(activations(&events), 0);
    assert!(!engine.adhoc_container_outputs_latched());
}

/// (i) With a voter unavailable (every entry after activation unmarked), an
/// ad-hoc completion still applies its output mappings.
#[test]
fn after_activation_an_unmarked_entry_applies_the_output_mappings() {
    let (mut engine, inst, _) = start_replicated(Shape::default(), true);
    engine.set_adhoc_container_outputs_envelope(false);
    agent_turn(&mut engine, &[], true);
    assert_outputs_applied(&engine, inst, 0);
    assert_eq!(root(&engine, inst, "agent"), Some(answer()));
}

/// (iv) A mixed-version cluster never marks an entry: no latch is recorded
/// and the completion stays the previous release's, bit-for-bit.
#[test]
fn a_never_marked_partition_stays_unactivated() {
    let (mut engine, inst, log) = start_replicated(Shape::default(), false);
    let turn = agent_turn(&mut engine, &[], true);
    assert_eq!(activations(&log) + activations(&turn), 0);
    assert!(!engine.adhoc_container_outputs_latched());
    assert!(engine.state.snapshot_format_version() < crate::SNAPSHOT_FORMAT_VERSION);
    assert!(reached_after(&engine));
    assert_eq!(root(&engine, inst, "agent"), None);
}

/// (ii) An `IO_MAPPING_ERROR` raised after activation is resolved under an
/// unmarked entry: the redriven completion re-runs the mapping instead of
/// bypassing it.
#[test]
fn after_activation_resolving_a_mapping_incident_reruns_the_mapping() {
    let shape = Shape {
        condition: Some(true),
        failing: true,
        ..Shape::default()
    };
    let (mut engine, inst, _) = start_replicated(shape, true);
    agent_turn(&mut engine, &["toolA", "toolB"], false);
    complete_tool(&mut engine, "toolA", true);
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "{active:?}");
    let incident_key = active[0].key;
    // An unresolvable mapping still parks the container on resolution.
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(
        !reached_after(&engine),
        "the mapping ran again and failed again"
    );
    assert_eq!(engine.active_incidents().len(), 1);
    let incident_key = engine.active_incidents()[0].key;
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("base".to_string(), Value::Int(1))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(reached_after(&engine));
    assert_eq!(root(&engine, inst, "fixed"), Some(Value::Int(2)));
    assert_eq!(root(&engine, inst, "agent"), Some(answer()));
}

/// (iii) The latch survives a snapshot install and journal replay, and a
/// latched snapshot is written at the format a pre-#4222 build refuses.
#[cfg(feature = "serde")]
#[test]
fn the_latch_survives_snapshot_install_and_replay() {
    let mut engine = Engine::new();
    engine.set_adhoc_container_outputs_envelope(true);
    let log = engine
        .apply_command(Command::DeployProcess(container_process(Shape::default())))
        .unwrap();
    // #4237: the ad-hoc latch alone selects the format just below the
    // generic capability latch's.
    assert_eq!(
        engine.state.snapshot_format_version(),
        crate::PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION
    );
    const {
        assert!(
            crate::PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION
                < crate::PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION
        );
    }

    let mut restored = Engine::from_snapshot(engine.snapshot());
    restored.set_adhoc_container_outputs_envelope(false);
    assert!(restored.adhoc_container_outputs_latched());
    assert!(restored.adhoc_container_outputs());

    let mut replayed = Engine::new();
    replayed.apply_replayed_events(log);
    replayed.set_adhoc_container_outputs_envelope(false);
    assert!(replayed.adhoc_container_outputs_latched());
    assert!(replayed.adhoc_container_outputs());

    // And the restored replica completes a container with its mappings.
    let mut variables = BTreeMap::new();
    variables.insert("unused".to_string(), Value::Int(0));
    let inst = create_instance_with_vars(&mut restored, "p", variables);
    agent_turn(&mut restored, &[], true);
    assert_eq!(root(&restored, inst, "agent"), Some(answer()));
}
