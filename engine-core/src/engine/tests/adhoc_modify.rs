//! #4761: a modification that terminates an ad-hoc tool releases it from its
//! container, so the container drains once its other tools finish. Zeebe has no
//! separate bookkeeping to release: its container counts its active children,
//! and a terminated path is no longer one.
use super::adhoc_compensation::{activating, model, task, Run};
use super::*;

const AGENT: &str =
    r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" /></bpmn:extensionElements>"#;

fn declarative(tools: &str, inner: &str) -> Run {
    Run::start(model("p", &activating(tools), inner, ""))
}

/// An agent container whose first turn activated `tools`.
fn agent(tools: &[&str], inner: &str) -> Run {
    let mut run = Run::start(model("p", AGENT, inner, ""));
    agent_turn(&mut run, tools);
    run
}

fn agent_turn(run: &mut Run, tools: &[&str]) {
    let job = run.open("agent")[0];
    run.engine.activate_jobs("agent", "w", 1, 60_000, 0);
    run.apply(Command::complete_job_with_result(
        job,
        BTreeMap::new(),
        crate::model::AdHocJobResult {
            activate_elements: tools
                .iter()
                .map(|t| crate::model::AdHocActivateElement {
                    element_id: t.to_string(),
                    variables: BTreeMap::new(),
                })
                .collect(),
            ..Default::default()
        },
    ));
}

fn modify(run: &mut Run, activate: &[&str], keys: &[Key], ids: &[&str]) -> Vec<Event> {
    run.apply(Command::ModifyInstance {
        instance_key: run.inst,
        activate_instructions: activate
            .iter()
            .map(|id| crate::ActivateElementInstruction {
                element_id: id.to_string(),
                ..Default::default()
            })
            .collect(),
        terminate_instructions: keys.to_vec(),
        terminate_element_ids: ids.iter().map(|id| id.to_string()).collect(),
        move_instructions: Vec::new(),
    })
}

fn eik(run: &Run, element: &str) -> Key {
    let active = &run.engine.instance(run.inst).unwrap().active;
    let keys: Vec<Key> = active
        .iter()
        .filter(|(_, id)| *id == element)
        .map(|(k, _)| *k)
        .collect();
    assert_eq!(keys.len(), 1, "one active {element}: {active:?}");
    keys[0]
}

fn scope(run: &Run, key: Key) -> Key {
    run.engine.instance(run.inst).unwrap().scopes[&key]
}

/// Every member the containers wait for is a live element instance.
fn assert_only_live_members(run: &Run) {
    let instance = run.engine.instance(run.inst).unwrap();
    for adhoc in instance.adhoc_instances.values() {
        for member in &adhoc.active {
            assert!(
                instance.active.contains_key(member),
                "{} waits for {member}, which is gone",
                adhoc.element_id
            );
        }
    }
}

fn assert_container_completed(run: &Run) {
    let instance = run.engine.instance(run.inst).unwrap();
    assert!(instance.adhoc_instances.is_empty(), "the container is done");
    assert_eq!(run.open("next").len(), 1, "its outgoing flow is taken");
}

fn two_tasks() -> String {
    task("B", "") + &task("C", "")
}

/// The issue's case, terminating by element id, by tool key and by the key of
/// the tool's `#innerInstance`.
#[test]
fn a_container_completes_after_a_modification_terminated_one_of_its_tools() {
    for by in ["id", "key", "inner"] {
        let mut run = declarative(r#"["B","C"]"#, &two_tasks());
        let tool = eik(&run, "C");
        let inner = scope(&run, tool);
        match by {
            "id" => modify(&mut run, &[], &[], &["C"]),
            "key" => modify(&mut run, &[], &[tool], &[]),
            _ => modify(&mut run, &[], &[inner], &[]),
        };
        let instance = run.engine.instance(run.inst).unwrap();
        assert!(!instance.active.contains_key(&tool), "{by}: tool gone");
        assert!(!instance.active.contains_key(&inner), "{by}: inner gone");
        assert!(run.open("C").is_empty(), "{by}: its job is cancelled");
        assert_only_live_members(&run);
        assert!(run.open("next").is_empty(), "{by}: B still runs");
        run.complete("B");
        assert_container_completed(&run);
    }
}

/// The agent is asked for its next turn when the surviving tool finishes, not
/// by the termination (Zeebe re-creates the job after a completed path only).
#[test]
fn an_agent_container_takes_its_next_turn_after_a_tool_was_terminated() {
    let mut run = agent(&["B", "C"], &two_tasks());
    modify(&mut run, &[], &[], &["C"]);
    assert_only_live_members(&run);
    assert!(run.open("agent").is_empty(), "B still runs");
    run.complete("B");
    assert_eq!(run.open("agent").len(), 1);
    agent_turn(&mut run, &[]);
    assert_container_completed(&run);
}

const SUB: &str = r#"<bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="work" /></bpmn:extensionElements></bpmn:serviceTask>
    <bpmn:sequenceFlow id="sf" sourceRef="ss" targetRef="work" /></bpmn:subProcess>"#;

/// Terminating the last element inside an embedded sub-process tool terminates
/// the tool with it (`terminateFlowScopes`), which releases it too.
#[test]
fn a_subprocess_tool_emptied_by_a_modification_is_released() {
    let mut run = declarative(r#"["B","sub"]"#, &(task("B", "") + SUB));
    modify(&mut run, &[], &[], &["work"]);
    assert_only_live_members(&run);
    run.complete("B");
    assert_container_completed(&run);
}

/// The same for a nested ad-hoc container that is a tool of the outer one.
#[test]
fn a_nested_container_emptied_by_a_modification_is_released() {
    let nested = format!(
        r#"<bpmn:adHocSubProcess id="nested">{}{}</bpmn:adHocSubProcess>"#,
        activating(r#"["N"]"#),
        task("N", "")
    );
    let mut run = declarative(r#"["B","nested"]"#, &(task("B", "") + &nested));
    modify(&mut run, &[], &[], &["N"]);
    assert_only_live_members(&run);
    run.complete("B");
    assert_container_completed(&run);
}

/// The container's last tool is terminated while an activation of the same
/// command keeps the container alive, naming a tool or an element inside it.
#[test]
fn a_container_kept_alive_by_an_activation_finishes_with_it() {
    let inner = task("C", "") + SUB;
    for target in ["sub", "work"] {
        let mut run = declarative(r#"["C"]"#, &inner);
        modify(&mut run, &[target], &[], &["C"]);
        assert_only_live_members(&run);
        run.complete("work");
        assert_container_completed(&run);

        let mut run = agent(&["C"], &inner);
        modify(&mut run, &[target], &[], &["C"]);
        assert_only_live_members(&run);
        assert!(run.open("agent").is_empty(), "{target}: sub still runs");
        run.complete("work");
        assert_eq!(run.open("agent").len(), 1, "{target}: the next turn");
        agent_turn(&mut run, &[]);
        assert_container_completed(&run);
    }
}

/// A tool a modification activates is waited for like any other: the
/// container does not complete under it when its sibling finishes first.
#[test]
fn a_container_waits_for_a_tool_a_modification_activated() {
    for target in ["sub", "work"] {
        let mut run = declarative(r#"["B"]"#, &(task("B", "") + SUB));
        modify(&mut run, &[target], &[], &[]);
        run.complete("B");
        assert_eq!(run.open("work").len(), 1, "{target}: still running");
        assert!(run.open("next").is_empty(), "{target}: not completed early");
        run.complete("work");
        assert_container_completed(&run);
    }
}

/// Tool `C` with a non-interrupting boundary parked on the activation budget.
fn parked_boundary() -> Run {
    let inner = two_tasks()
        + &task("late", "")
        + r#"<bpmn:boundaryEvent id="nb" attachedToRef="C" cancelActivity="false"><bpmn:signalEventDefinition signalRef="Sig" /></bpmn:boundaryEvent>
             <bpmn:sequenceFlow id="bf" sourceRef="nb" targetRef="late" />"#;
    let def = crate::bpmn::parse_bpmn(&format!(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
          <bpmn:signal id="Sig" name="sig" />
          <bpmn:process id="p"><bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="host">{AGENT}{inner}</bpmn:adHocSubProcess>{}
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="host" />
          <bpmn:sequenceFlow id="f2" sourceRef="host" targetRef="next" />
          </bpmn:process></bpmn:definitions>"#,
        task("next", "")
    ))
    .unwrap()
    .remove(0);
    let mut run = Run::start(def);
    agent_turn(&mut run, &["B", "C"]);
    run.engine.set_activation_budget_for_test(0);
    run.apply(Command::BroadcastSignal {
        signal_key: None,
        signal_name: "sig".into(),
        variables: BTreeMap::new(),
    });
    run.engine
        .set_activation_budget_for_test(crate::engine::step_budget::MAX_ACTIVATIONS_PER_COMMAND);
    assert_eq!(run.engine.active_incidents().len(), 1, "nb is parked");
    run
}

/// Terminating a tool whose boundary is still parked leaves its path
/// outstanding: the container drains only once the boundary's handler is done.
#[test]
fn a_parked_boundary_keeps_the_path_of_its_terminated_tool() {
    let mut run = parked_boundary();
    modify(&mut run, &[], &[], &["C"]);
    run.complete("B");
    assert!(run.open("agent").is_empty(), "nb's path is outstanding");
    let incident_key = run.engine.active_incidents()[0].key;
    run.apply(Command::ResolveIncident { incident_key });
    assert_only_live_members(&run);
    run.complete("late");
    assert_eq!(run.open("agent").len(), 1);
}

/// Terminating that parked boundary ends the path, and with it the finished
/// (or terminated) tool the container still counted.
#[test]
fn terminating_a_parked_boundary_releases_its_finished_tool() {
    for finish in [true, false] {
        let mut run = parked_boundary();
        if finish {
            run.complete("C");
        } else {
            modify(&mut run, &[], &[], &["C"]);
        }
        modify(&mut run, &[], &[], &["nb"]);
        assert_only_live_members(&run);
        run.complete("B");
        assert_eq!(run.open("agent").len(), 1);
    }
}

/// A replicated host releases terminated tools only once the partition
/// activated the capability, so a mixed-version group never diverges.
#[test]
fn a_replicated_host_releases_terminated_tools_only_once_activated() {
    for activated in [false, true] {
        let mut run = declarative(r#"["B","C"]"#, &two_tasks());
        run.engine.set_adhoc_terminated_tool_release(false);
        if activated {
            run.engine.set_capability_activation_envelope(vec![
                crate::ADHOC_TERMINATED_TOOL_RELEASE_CAPABILITY.into(),
            ]);
            // Any entry carries the activation; it applies from the next one.
            run.apply(Command::set_variables(run.inst, BTreeMap::new()));
        }
        let events = modify(&mut run, &[], &[], &["C"]);
        let released = events
            .iter()
            .any(|e| matches!(e, Event::AdHocToolCompleted { .. }));
        assert_eq!(released, activated, "{events:?}");
    }
}
