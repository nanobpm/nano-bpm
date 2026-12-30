//! #4761: a modification that terminates an ad-hoc tool releases it from its
//! container, so the container drains once its other tools finish. Zeebe has no
//! separate bookkeeping to release: its container counts its active children,
//! and a terminated path is no longer one.
use super::adhoc_compensation::{activating, compensable_task, model, task, Run};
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

/// Ending an `#innerInstance` by key nests its tool's termination, and all that
/// is inside the tool, in its own TERMINATING/TERMINATED pair (depth-first).
#[test]
fn terminating_an_inner_instance_terminates_parent_before_child() {
    let mut run = declarative(r#"["B","sub"]"#, &(task("B", "") + SUB));
    let work = eik(&run, "work");
    let tool = scope(&run, work);
    let inner = scope(&run, tool);
    let order: Vec<(bool, Key)> = modify(&mut run, &[], &[inner], &[])
        .iter()
        .filter_map(|e| match e {
            Event::ElementTerminating {
                element_instance_key,
                ..
            } => Some((true, *element_instance_key)),
            Event::ElementTerminated {
                element_instance_key,
                ..
            } => Some((false, *element_instance_key)),
            _ => None,
        })
        .collect();
    assert_eq!(
        order,
        [
            (true, inner),
            (true, tool),
            (true, work),
            (false, work),
            (false, tool),
            (false, inner),
        ]
    );
}

/// `sub`: compensable `A`, then `work`.
fn compensable_sub() -> String {
    format!(
        r#"<bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />{}{}
             <bpmn:sequenceFlow id="i1" sourceRef="ss" targetRef="A" />
             <bpmn:sequenceFlow id="i2" sourceRef="A" targetRef="work" /></bpmn:subProcess>"#,
        compensable_task("A"),
        task("work", "")
    )
}

/// The activities whose completion can still be compensated.
fn compensable(run: &Run) -> Vec<String> {
    let instance = run.engine.instance(run.inst).unwrap();
    let ids = instance.compensable.iter();
    ids.map(|s| s.element_id.to_string()).collect()
}

/// A terminated sub-process tool takes the compensation of its completed
/// activities with it, however the modification names it.
#[test]
fn a_terminated_subprocess_tool_is_not_compensable() {
    for by in ["work", "tool", "inner"] {
        let mut run = declarative(r#"["B","sub"]"#, &(task("B", "") + &compensable_sub()));
        run.complete("A");
        assert_eq!(compensable(&run), ["A"]);
        let work = eik(&run, "work");
        let tool = scope(&run, work);
        let key = match by {
            "work" => work,
            "tool" => tool,
            _ => scope(&run, tool),
        };
        modify(&mut run, &[], &[key], &[]);
        assert!(compensable(&run).is_empty(), "{by}: A's scope is gone");
        run.complete("B");
        run.complete("next");
        assert!(run.done(), "{by}: nothing is compensated");
    }
}

/// Ending the inner instance an execution path started in clears what is inside
/// it, not what the path's still running branch completed.
#[test]
fn a_terminated_inner_instance_keeps_the_compensation_of_its_running_path() {
    let inner = compensable_sub()
        + &signal_boundary("sub")
        + &compensable_task("late")
        + &task("D", "")
        + r#"<bpmn:sequenceFlow id="lf" sourceRef="late" targetRef="D" />"#;
    let mut run = Run::start(signal_model(&inner));
    agent_turn(&mut run, &["sub"]);
    run.complete("A");
    broadcast(&mut run);
    run.complete("late");
    assert_eq!(compensable(&run), ["A", "late"]);
    let path_start = scope(&run, scope(&run, eik(&run, "work")));
    modify(&mut run, &[], &[path_start], &[]);
    assert_eq!(compensable(&run), ["late"], "D's path is still running");
    assert_only_live_members(&run);
    run.complete("D");
    assert_eq!(run.open("agent").len(), 1);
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

/// `sub`, running `work` once per item of `[1,2]`, collecting `r` into `rs`.
fn multi_instance_sub(extra: &str) -> String {
    SUB.replace(
        r#"<bpmn:startEvent id="ss" />"#,
        &format!(
            r#"<bpmn:multiInstanceLoopCharacteristics>
                 <bpmn:extensionElements><zeebe:loopCharacteristics inputCollection="=[1,2]" inputElement="item" outputCollection="rs" outputElement="=item * 10" /></bpmn:extensionElements>{extra}
               </bpmn:multiInstanceLoopCharacteristics><bpmn:startEvent id="ss" />"#
        ),
    )
}

/// Completes one of the open jobs of `job_type`.
fn complete_one(run: &mut Run, job_type: &str) {
    let job = run.open(job_type)[0];
    run.engine.activate_jobs(job_type, "w", 1, 60_000, 0);
    run.apply(Command::complete_job(job));
}

/// Activating a multi-instance sub-process tool runs it once per item, and the
/// container waits for the whole loop, whether it is kept alive by the tool or
/// a sibling finishes first.
#[test]
fn a_multi_instance_tool_a_modification_activates_runs_once_per_item() {
    let inner = task("C", "") + &multi_instance_sub("");
    for agentic in [false, true] {
        for terminate in [&["C"][..], &[]] {
            let mut run = if agentic {
                agent(&["C"], &inner)
            } else {
                declarative(r#"["C"]"#, &inner)
            };
            modify(&mut run, &["sub"], &[], terminate);
            if terminate.is_empty() {
                run.complete("C");
            }
            assert_only_live_members(&run);
            let instance = run.engine.instance(run.inst).unwrap();
            let items: Vec<_> = run
                .open("work")
                .iter()
                .map(|j| {
                    let work = run.engine.state().jobs[j].element_instance_key;
                    instance.scope_variables[&scope(&run, work)]["item"].clone()
                })
                .collect();
            assert_eq!(items, [Value::Int(1), Value::Int(2)]);
            complete_one(&mut run, "work");
            assert!(run.open("next").is_empty() && run.open("agent").is_empty());
            complete_one(&mut run, "work");
            if agentic {
                assert_eq!(run.open("agent").len(), 1, "the next turn");
                agent_turn(&mut run, &[]);
            }
            assert_container_completed(&run);
            let instance = run.engine.instance(run.inst).unwrap();
            assert!(instance.multi_instances.is_empty());
            assert_eq!(
                instance.variables["rs"],
                Value::List(vec![Value::Int(10), Value::Int(20)])
            );
        }
    }
}

/// A variable instruction on the multi-instance tool lands on its body.
#[test]
fn a_multi_instance_tool_sees_the_variables_of_its_activation() {
    let sub = multi_instance_sub("").replace("=[1,2]", "=xs");
    let mut run = declarative(r#"["C"]"#, &(task("C", "") + &sub));
    run.apply(Command::ModifyInstance {
        instance_key: run.inst,
        activate_instructions: vec![crate::ActivateElementInstruction {
            element_id: "sub".into(),
            variable_instructions: vec![crate::command::VariableInstruction {
                variables: BTreeMap::from([(
                    "xs".into(),
                    Value::List(vec![Value::Int(7), Value::Int(8)]),
                )]),
                scope_id: Some("sub".into()),
            }],
            ..Default::default()
        }],
        terminate_instructions: Vec::new(),
        terminate_element_ids: vec!["C".into()],
        move_instructions: Vec::new(),
    });
    assert_eq!(run.open("work").len(), 2);
    complete_one(&mut run, "work");
    complete_one(&mut run, "work");
    assert_container_completed(&run);
}

/// The other ways the loop ends release the tool too: an empty collection, an
/// early completion condition, and a termination of one or all of its children.
#[test]
fn a_multi_instance_tool_leaves_its_container_however_its_loop_ends() {
    let early = r#"<bpmn:completionCondition>=true</bpmn:completionCondition>"#;
    for how in ["empty", "early", "child", "children", "body", "inner"] {
        let mut sub = multi_instance_sub(if how == "early" { early } else { "" });
        if how == "empty" {
            sub = sub.replace("=[1,2]", "=[]");
        }
        let mut run = declarative(r#"["B"]"#, &(task("B", "") + &sub));
        modify(&mut run, &["sub"], &[], &[]);
        if how == "early" {
            complete_one(&mut run, "work");
        } else if how != "empty" {
            let work = run.engine.state().jobs[&run.open("work")[0]].element_instance_key;
            let child = scope(&run, work);
            let body = scope(&run, child);
            let inner = scope(&run, body);
            match how {
                "child" => modify(&mut run, &[], &[child], &[]),
                "children" => modify(&mut run, &[], &[], &["work"]),
                "body" => modify(&mut run, &[], &[body], &[]),
                _ => modify(&mut run, &[], &[inner], &[]),
            };
            if how == "child" {
                run.complete("work");
            }
        }
        assert!(run.open("work").is_empty(), "{how}");
        assert_only_live_members(&run);
        let instance = run.engine.instance(run.inst).unwrap();
        assert!(instance.multi_instances.is_empty(), "{how}");
        assert_eq!(instance.active.len(), 3, "{how}: host, its inner, B");
        run.complete("B");
        assert_container_completed(&run);
    }
}

/// A boundary on the multi-instance tool is armed on its body, for the loop.
#[test]
fn a_boundary_of_a_multi_instance_tool_runs_in_its_path() {
    for interrupting in [false, true] {
        let boundary = signal_boundary("sub").replace(
            r#"cancelActivity="false""#,
            &format!(r#"cancelActivity="{interrupting}""#),
        );
        let inner = task("C", "") + &multi_instance_sub("") + &task("late", "") + &boundary;
        let mut run = Run::start(signal_model(&inner));
        agent_turn(&mut run, &["C"]);
        modify(&mut run, &["sub"], &[], &["C"]);
        broadcast(&mut run);
        assert_eq!(run.open("work").len(), if interrupting { 0 } else { 2 });
        if !interrupting {
            complete_one(&mut run, "work");
            complete_one(&mut run, "work");
        }
        assert_only_live_members(&run);
        assert!(run.open("agent").is_empty(), "late still runs");
        run.complete("late");
        assert_eq!(run.open("agent").len(), 1);
    }
}

/// A completing multi-instance tool whose result cannot be collected parks on
/// an incident; resolving it completes the tool.
#[test]
fn a_multi_instance_tool_resumes_from_its_completion_incident() {
    let adhoc = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["C"]' outputCollection="out" outputElement="=rs[1] + 1" /></bpmn:extensionElements>"#;
    let inner = task("C", "") + &multi_instance_sub("");
    let mut run = Run::start(model("p", adhoc, &inner, ""));
    let host = eik(&run, "host");
    modify(&mut run, &["sub"], &[], &["C"]);
    let write = |run: &mut Run, value| {
        run.apply(Command::SetVariables {
            scope_key: host,
            variables: BTreeMap::from([("out".to_string(), value)]),
            local: true,
        });
    };
    write(&mut run, Value::Int(1));
    complete_one(&mut run, "work");
    complete_one(&mut run, "work");
    let incident_key = run.engine.active_incidents()[0].key;
    write(&mut run, Value::List(Vec::new()));
    run.apply(Command::ResolveIncident { incident_key });
    assert_container_completed(&run);
    let instance = run.engine.instance(run.inst).unwrap();
    assert!(instance.multi_instances.is_empty());
    assert_eq!(instance.variables["out"], Value::List(vec![Value::Int(11)]));
}

/// An agent container in a model that declares the signal `sig`.
fn signal_model(inner: &str) -> ProcessDefinition {
    crate::bpmn::parse_bpmn(&format!(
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
    .remove(0)
}

/// Non-interrupting signal boundary `nb` on tool `host`, handled by `late`.
fn signal_boundary(host: &str) -> String {
    format!(
        r#"<bpmn:boundaryEvent id="nb" attachedToRef="{host}" cancelActivity="false"><bpmn:signalEventDefinition signalRef="Sig" /></bpmn:boundaryEvent>
           <bpmn:sequenceFlow id="bf" sourceRef="nb" targetRef="late" />"#
    )
}

fn broadcast(run: &mut Run) {
    run.apply(Command::BroadcastSignal {
        signal_key: None,
        signal_name: "sig".into(),
        variables: BTreeMap::new(),
    });
}

/// Tool `C` with a non-interrupting boundary parked on the activation budget.
fn parked_boundary() -> Run {
    let def = signal_model(&(two_tasks() + &task("late", "") + &signal_boundary("C")));
    let mut run = Run::start(def);
    agent_turn(&mut run, &["B", "C"]);
    run.engine.set_activation_budget_for_test(0);
    broadcast(&mut run);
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

/// #4801: `host` activates `tools`; its tool `sub` leads to `C` by an inner flow.
fn sub_leading_to_c(tools: &str) -> Run {
    let collecting = format!(
        r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='={tools}' outputCollection="results" outputElement="=1" /></bpmn:extensionElements>"#
    );
    let after = r#"<bpmn:sequenceFlow id="toC" sourceRef="sub" targetRef="C" />"#;
    let inner = two_tasks() + SUB + after;
    Run::start(model("p", &collecting, &inner, ""))
}

/// Makes `run` a replicated host whose partition has not activated the
/// capability.
fn unactivated(run: &mut Run) {
    run.engine.set_adhoc_terminated_tool_release(false);
}

/// Replicates the entry that activates the capability; it applies from the
/// next one.
fn activate_capability(run: &mut Run) {
    run.engine.set_capability_activation_envelope(vec![
        crate::ADHOC_TERMINATED_TOOL_RELEASE_CAPABILITY.into(),
    ]);
    run.apply(Command::set_variables(run.inst, BTreeMap::new()));
}

fn collected(run: &Run) -> usize {
    match run
        .engine
        .instance(run.inst)
        .unwrap()
        .variables
        .get("results")
    {
        Some(Value::List(items)) => items.len(),
        other => panic!("the container publishes its results: {other:?}"),
    }
}

/// #4801: a tool a modification activates, directly or through an element
/// inside it, takes its container's inner flow and feeds its output collection
/// like one the container activated itself, on a local host and on a replicated
/// one once activated.
#[test]
fn a_tool_a_modification_activated_takes_its_inner_flow_and_is_collected() {
    let finish = |run: &mut Run, target: &str| {
        run.complete("work");
        assert_eq!(run.open("C").len(), 1, "{target}: the inner flow is taken");
        run.complete("B");
        assert!(run.open("next").is_empty(), "{target}: C still runs");
        run.complete("C");
        assert_container_completed(run);
        collected(run)
    };
    let mut by_container = sub_leading_to_c(r#"["B","sub"]"#);
    let expected = finish(&mut by_container, "container");
    assert_eq!(expected, 2, "one item per execution path: sub to C, and B");
    for replicated in [false, true] {
        for target in ["sub", "work"] {
            let mut run = sub_leading_to_c(r#"["B"]"#);
            if replicated {
                unactivated(&mut run);
                activate_capability(&mut run);
            }
            modify(&mut run, &[target], &[], &[]);
            assert_only_live_members(&run);
            assert_eq!(finish(&mut run, target), expected, "{target}");
        }
    }
}

/// #4801: an entry retained from before the activation is decided as the
/// previous release decided it, and so is the rest of that tool's run when the
/// capability is activated under it. The container still completes.
#[test]
fn a_tool_activated_before_the_capability_stays_unregistered() {
    for activated_midway in [false, true] {
        for target in ["sub", "work"] {
            let mut run = sub_leading_to_c(r#"["B"]"#);
            unactivated(&mut run);
            let events = modify(&mut run, &[target], &[], &[]);
            assert!(
                !events
                    .iter()
                    .any(|e| matches!(e, Event::AdHocToolActivated { .. })),
                "{target}: {events:?}"
            );
            if activated_midway {
                activate_capability(&mut run);
            }
            run.complete("work");
            assert!(run.open("C").is_empty(), "{target}: as before");
            run.complete("B");
            assert_container_completed(&run);
            assert_eq!(collected(&run), 1, "{target}: only B");
        }
    }
}
