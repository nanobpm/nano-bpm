//! #4729: an embedded sub-process as a tool of a *nested* ad-hoc sub-process.
//! The nested container is pruned from the executable graph while the tool
//! stays in it, so the tool's flow scope is known from the catalog only.
use super::adhoc_compensation::{activating, compensable_task, model, task, Run};
use super::*;

/// `sub`: `ss -> body -> se`, with `body` given by the caller.
fn sub_process(id: &str, body_id: &str, body: &str) -> String {
    format!(
        r#"<bpmn:subProcess id="{id}"><bpmn:startEvent id="{id}-s" />{body}<bpmn:endEvent id="{id}-e" />
           <bpmn:sequenceFlow id="{id}-1" sourceRef="{id}-s" targetRef="{body_id}" />
           <bpmn:sequenceFlow id="{id}-2" sourceRef="{body_id}" targetRef="{id}-e" />
           </bpmn:subProcess>"#
    )
}

/// An ad-hoc sub-process `id` that activates `tools`.
fn container(id: &str, tools: &str, inner: &str) -> String {
    format!(
        r#"<bpmn:adHocSubProcess id="{id}">{}{inner}</bpmn:adHocSubProcess>"#,
        activating(tools)
    )
}

/// `host` (ad-hoc) > `in1` (ad-hoc) > `sub` (embedded) > `A`.
fn nested(process: &str) -> ProcessDefinition {
    let sub = sub_process("sub", "A", &task("A", ""));
    let in1 = container("in1", r#"["sub"]"#, &sub);
    model(process, &activating(r#"["in1"]"#), &in1, "")
}

fn active(run: &Run, element_id: &str) -> Vec<Key> {
    let instance = run.engine.instance(run.inst).unwrap();
    instance
        .active
        .iter()
        .filter(|(_, id)| id.as_str() == element_id)
        .map(|(k, _)| *k)
        .collect()
}

fn deploy(run: &mut Run, def: ProcessDefinition) -> Key {
    run.apply(Command::DeployProcess(def))
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .unwrap()
}

/// The issue's case: the model deploys and the body runs by token flow inside
/// the nested container, whose completion then completes the outer one.
#[test]
fn the_tool_runs_by_token_flow_in_the_nested_container() {
    let mut run = Run::start(nested("p"));
    let (in1, sub) = (active(&run, "in1"), active(&run, "sub"));
    assert_eq!((in1.len(), sub.len()), (1, 1));
    let inner = run.engine.scope_of(run.inst, sub[0]);
    assert_eq!(run.engine.scope_of(run.inst, inner), in1[0]);
    let body = active(&run, "A");
    assert_eq!(run.engine.scope_of(run.inst, body[0]), sub[0]);

    run.complete("A");
    assert!(active(&run, "in1").is_empty() && active(&run, "host").is_empty());
    run.complete("next");
    assert!(run.done());
}

/// The parent lookup skips every pruned container, however deep, and the tool
/// takes part in its own container's inner flows.
#[test]
fn a_deeper_nested_tool_follows_its_containers_inner_flows() {
    let inner = sub_process("sub", "A", &task("A", ""))
        + &sub_process("sub2", "B", &task("B", ""))
        + &task("C", "")
        + r#"<bpmn:sequenceFlow id="i1" sourceRef="sub" targetRef="sub2" />
             <bpmn:sequenceFlow id="i2" sourceRef="sub2" targetRef="C" />"#;
    let in2 = container("in2", r#"["sub"]"#, &inner);
    let in1 = container("in1", r#"["in2"]"#, &in2);
    let mut run = Run::start(model("p", &activating(r#"["in1"]"#), &in1, ""));
    for job in ["A", "B", "C"] {
        assert_eq!(active(&run, "in2").len(), 1);
        run.complete(job);
    }
    assert!(active(&run, "in2").is_empty());
    run.complete("next");
    assert!(run.done());
}

/// An interrupting boundary event on the tool ends its body and frees the
/// nested container.
#[test]
fn an_interrupting_boundary_on_the_tool_releases_the_nested_container() {
    let inner = sub_process("sub", "A", &task("A", ""))
        + &task("late", "")
        + r#"<bpmn:boundaryEvent id="stop" attachedToRef="sub"><bpmn:timerEventDefinition><bpmn:timeDuration>PT1M</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:boundaryEvent>
             <bpmn:sequenceFlow id="i1" sourceRef="stop" targetRef="late" />"#;
    let in1 = container("in1", r#"["sub"]"#, &inner);
    let mut run = Run::start(model("p", &activating(r#"["in1"]"#), &in1, ""));
    run.apply(Command::TriggerTimers { now: 10_000_000 });
    assert!(run.open("A").is_empty(), "the body is cancelled");
    run.complete("late");
    run.complete("next");
    assert!(run.done());
}

/// Interrupting the outer container tears the body down with it.
#[test]
fn interrupting_the_outer_container_cancels_the_tool_body() {
    let sub = sub_process("sub", "A", &task("A", ""));
    let in1 = container("in1", r#"["sub"]"#, &sub);
    let outer = r#"<bpmn:boundaryEvent id="stop" attachedToRef="host"><bpmn:timerEventDefinition><bpmn:timeDuration>PT1M</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:boundaryEvent>
                   <bpmn:sequenceFlow id="o1" sourceRef="stop" targetRef="next" />"#;
    let mut run = Run::start(model("p", &activating(r#"["in1"]"#), &in1, outer));
    run.apply(Command::TriggerTimers { now: 10_000_000 });
    for id in ["A", "sub", "in1", "host"] {
        assert!(active(&run, id).is_empty(), "{id} is gone");
    }
    assert!(run.open("A").is_empty());
    run.complete("next");
    assert!(run.done());
}

/// A modification resolves the body's flow scope to the nested container: it
/// reuses the live tool, and never opens the tool directly in `host`.
#[test]
fn a_modification_never_places_the_tool_in_the_outer_container() {
    let mut run = Run::start(nested("p"));
    run.apply(activate(run.inst, "A", &[]));
    assert_eq!(active(&run, "A").len(), 2);
    assert_eq!(active(&run, "sub").len(), 1);

    // `host` is active but `in1` is not: there is no scope to put `sub` in.
    let sub = sub_process("sub", "A", &task("A", ""));
    let inner = task("B", "") + &container("in1", r#"["sub"]"#, &sub);
    let mut run = Run::start(model("p", &activating(r#"["B"]"#), &inner, ""));
    match run.engine.apply_command(activate(run.inst, "A", &[])) {
        Err(EngineError::ElementNotActivatable { reason, .. }) => {
            assert!(reason.contains("ad-hoc sub-process 'in1'"), "{reason}")
        }
        other => panic!("expected ElementNotActivatable, got {other:?}"),
    }
}

fn activate(inst: Key, element_id: &str, scoped: &[(&str, &str)]) -> Command {
    Command::modify_instance(
        inst,
        vec![crate::command::ActivateElementInstruction {
            element_id: element_id.into(),
            variable_instructions: scoped
                .iter()
                .map(|(scope, name)| crate::command::VariableInstruction {
                    variables: vars(&[(*name, Value::Int(1))]),
                    scope_id: Some((*scope).into()),
                })
                .collect(),
            ..Default::default()
        }],
        vec![],
    )
}

/// A modification cannot register a tool with its container, so it refuses to
/// create one, as the target or on the way to its body, in every container
/// whose shape no older replica can hold.
#[test]
fn a_modification_cannot_create_a_tool_in_an_active_container() {
    let inner = task("B", "")
        + &compensable_task("D")
        + &sub_process("sub", "A", &task("A", ""))
        + &task("C", "")
        + r#"<bpmn:sequenceFlow id="i1" sourceRef="sub" targetRef="C" />"#;
    let tools = activating(r#"["B"]"#);
    let in1 = container("in1", r#"["B"]"#, &inner);
    for (def, scope) in [
        (model("p", &activating(r#"["in1"]"#), &in1, ""), "in1"),
        (model("p", &tools, &inner, ""), "host"),
    ] {
        assert!(!def.required_model_capabilities().is_empty(), "{scope}");
        let mut run = Run::start(def);
        assert_eq!(active(&run, scope).len(), 1);
        for target in ["sub", "A", "undo-D"] {
            match run.engine.apply_command(activate(run.inst, target, &[])) {
                Err(EngineError::ElementNotActivatable { reason, .. }) => {
                    assert!(reason.contains("directly inside the ad-hoc"), "{reason}")
                }
                other => panic!("{target} in {scope}: {other:?}"),
            }
        }
        // The rejected commands left the container able to finish.
        run.complete("B");
        run.complete("next");
        assert!(run.done());
    }
}

/// A definition that needs no capability may run on an older replica, or be
/// modified by a retained Raft entry. Those accept the modification, so this
/// build must too: rejecting it would make the replicas diverge.
/// A replicated host registers the tool only once the partition activated
/// `ADHOC_TERMINATED_TOOL_RELEASE_CAPABILITY` (#4761, #4801, see `adhoc_modify`).
#[test]
fn a_modification_of_a_released_container_shape_is_decided_as_before() {
    let inner = task("B", "") + &sub_process("sub", "A", &task("A", ""));
    for target in ["sub", "A"] {
        let def = model("p", &activating(r#"["B"]"#), &inner, "");
        assert!(def.required_model_capabilities().is_empty());
        let mut run = Run::start(def);
        run.engine.set_adhoc_terminated_tool_release(false);
        run.apply(activate(run.inst, target, &[]));
        let (host, sub) = (active(&run, "host"), active(&run, "sub"));
        assert_eq!(sub.len(), 1, "{target}");
        assert_eq!(run.engine.scope_of(run.inst, sub[0]), host[0], "{target}");
        assert_eq!(run.open("A").len(), 1, "{target}");
    }
}

/// Every scope enclosing the target takes a variable instruction, including the
/// nested container, which only the catalog knows.
#[test]
fn a_modification_writes_variables_to_the_nested_container() {
    let mut run = Run::start(nested("p"));
    run.apply(activate(
        run.inst,
        "A",
        &[("host", "h"), ("in1", "i"), ("sub", "s")],
    ));
    for (scope, name) in [("host", "h"), ("in1", "i"), ("sub", "s")] {
        let key = active(&run, scope)[0];
        let instance = run.engine.instance(run.inst).unwrap();
        assert_eq!(
            instance.scope_variables[&key].get(name),
            Some(&Value::Int(1)),
            "{name} is local to {scope}"
        );
        assert!(!instance.variables.contains_key(name));
    }

    // A known element outside the chain is not reported as missing.
    let inner = container(
        "in1",
        r#"["sub"]"#,
        &sub_process("sub", "A", &task("A", "")),
    ) + &container("in2", "[]", &task("B", ""));
    let mut run = Run::start(model("p", &activating(r#"["in1"]"#), &inner, ""));
    for (scope, expected) in [("in2", "doesn't belong"), ("nope", "could not be found")] {
        let error = run
            .engine
            .apply_command(activate(run.inst, "A", &[(scope, "x")]))
            .unwrap_err();
        assert!(
            matches!(&error, EngineError::ModificationInstructionInvalid { reason, .. }
                if reason.contains(expected)),
            "{scope}: {error:?}"
        );
    }
}

/// A running tool body migrates, and one that would change container does not.
#[test]
fn a_running_tool_body_migrates_within_its_container_only() {
    let ids = ["host", "in1", "sub", "A"];
    let mapping = || ids.map(|i| (i.to_string(), i.to_string())).to_vec();
    let mut run = Run::start(nested("p"));
    let target = deploy(&mut run, nested("p2"));
    run.apply(Command::migrate_instance(run.inst, target, mapping()));
    run.complete("A");
    run.complete("next");
    assert!(run.done());

    let mut run = Run::start(nested("p"));
    let moved = sub_process("sub", "A", &task("A", "")) + &container("in1", "[]", &task("B", ""));
    let target = deploy(&mut run, model("p3", &activating(r#"["in1"]"#), &moved, ""));
    let rejected = run
        .engine
        .apply_command(Command::migrate_instance(run.inst, target, mapping()));
    assert!(rejected.is_err(), "`sub` would move from in1 to host");
}

/// A targeted throw next to the tool finds it: both are in `in1`'s scope.
#[test]
fn a_targeted_throw_in_the_nested_container_compensates_the_tool() {
    let throw = r#"<bpmn:intermediateThrowEvent id="T"><bpmn:compensateEventDefinition activityRef="sub" /></bpmn:intermediateThrowEvent>"#;
    let sub = sub_process("sub", "A", &compensable_task("A"));
    let flow = task("C", "")
        + r#"<bpmn:sequenceFlow id="i1" sourceRef="sub" targetRef="C" />
             <bpmn:sequenceFlow id="i2" sourceRef="C" targetRef="T" />"#;
    let in1 = container("in1", r#"["sub"]"#, &format!("{sub}{throw}{flow}"));
    let def = model("p", &activating(r#"["in1"]"#), &in1, "");
    let mut run = Run::start(def.clone());
    run.complete("A");
    // Subscriptions follow the nested container through a migration.
    let target = deploy(
        &mut run,
        ProcessDefinition {
            id: "p2".into(),
            ..def
        },
    );
    run.apply(Command::migrate_instance(
        run.inst,
        target,
        ["host", "in1", "C", "A-comp"]
            .map(|i| (i.to_string(), i.to_string()))
            .to_vec(),
    ));
    run.complete("C");
    run.complete("undo-A");
    run.complete("next");
    assert!(run.done());
}

/// `activityRef` cannot reach into the nested container from the outer one.
#[test]
fn a_targeted_throw_in_the_outer_container_cannot_name_the_tool() {
    let throw = r#"<bpmn:intermediateThrowEvent id="T"><bpmn:compensateEventDefinition activityRef="sub" /></bpmn:intermediateThrowEvent>"#;
    let sub = sub_process("sub", "A", &compensable_task("A"));
    let inner = container("in1", r#"["sub"]"#, &sub) + throw;
    let xml = super::adhoc_compensation::model_xml("p", &activating(r#"["in1"]"#), &inner, "");
    let error = crate::bpmn::parse_bpmn(&xml).unwrap_err().to_string();
    assert!(error.contains("must be in the same scope"), "{error}");
}

/// Only a definition with this shape demands the capability.
#[test]
fn only_a_nested_subprocess_tool_requires_the_capability() {
    let cap = crate::model_capability::NESTED_ADHOC_SUBPROCESS_CAPABILITY;
    let requires = |def: ProcessDefinition| def.required_model_capabilities().contains(&cap);
    assert!(requires(nested("p")));
    let sub = sub_process("sub", "A", &task("A", ""));
    assert!(!requires(model("p", &activating(r#"["sub"]"#), &sub, "")));
    let leaf = container("in1", r#"["A"]"#, &task("A", ""));
    assert!(!requires(model("p", &activating(r#"["in1"]"#), &leaf, "")));
}

/// `nested`, with a compensable body when `compensating`.
#[cfg(feature = "serde")]
fn gated(compensating: bool) -> ProcessDefinition {
    if !compensating {
        return nested("p");
    }
    let sub = sub_process("sub", "A", &compensable_task("A"));
    let in1 = container("in1", r#"["sub"]"#, &sub);
    model("p", &activating(r#"["in1"]"#), &in1, "")
}

/// Each container's stored `impl_type`, by container id.
#[cfg(feature = "serde")]
pub(super) fn stored_impl_types(record: &serde_json::Value) -> BTreeMap<String, serde_json::Value> {
    record["ProcessDeployed"]["process"]["adhoc"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            let id = c["container_id"].as_str().unwrap().to_string();
            (id, c["impl_type"].clone())
        })
        .collect()
}

/// #4814: the stored form of the shape carries an `impl_type` variant no
/// release before it knows, on the nested container only. A definition with
/// the released shapes keeps the plain form.
#[cfg(feature = "serde")]
#[test]
fn only_a_nested_subprocess_tool_is_stored_fenced() {
    use serde_json::json;

    use super::adhoc_compensation::record_of;
    let stored = |def| stored_impl_types(&record_of(def));
    let plain = json!("BpmnTask");
    assert_eq!(
        stored(nested("p")),
        BTreeMap::from([
            ("host".into(), plain.clone()),
            ("in1".into(), json!({"NestedSubProcessTool": "BpmnTask"})),
        ])
    );
    assert_eq!(
        stored(gated(true))["in1"],
        json!({"Compensating": {"NestedSubProcessTool": "BpmnTask"}})
    );
    // Released shapes: the tool in a top-level container, and a nested leaf.
    let inner =
        sub_process("sub", "A", &task("A", "")) + &container("in1", r#"["B"]"#, &task("B", ""));
    let released = model("p", &activating(r#"["sub", "in1"]"#), &inner, "");
    assert_eq!(
        stored(released),
        BTreeMap::from([("host".into(), plain.clone()), ("in1".into(), plain)])
    );
}

/// #4814: the fenced form round-trips through the journal decoder and engine
/// state (the snapshot payload), and the unfenced form `main` builds wrote
/// before it is still read, as the same definition.
#[cfg(feature = "serde")]
#[test]
fn the_fence_round_trips_and_reads_the_unreleased_form() {
    use super::adhoc_compensation::record_of;
    for compensating in [false, true] {
        let def = gated(compensating);
        let record = record_of(def.clone());
        let event = crate::decode_event_json(&record.to_string()).unwrap();
        let Event::ProcessDeployed { process, .. } = &event else {
            panic!("{event:?}");
        };
        assert_eq!(*process, def);
        assert_eq!(serde_json::to_value(&event).unwrap(), record);

        let mut state = crate::state::State::default();
        crate::state::apply(&mut state, &event);
        let json = serde_json::to_string(&state).unwrap();
        assert!(json.contains(r#"{"NestedSubProcessTool":"BpmnTask"}"#));
        let restored: crate::state::State = serde_json::from_str(&json).unwrap();
        assert_eq!(serde_json::to_string(&restored).unwrap(), json);

        let unfenced = record
            .to_string()
            .replace(r#"{"NestedSubProcessTool":"BpmnTask"}"#, r#""BpmnTask""#);
        assert_ne!(unfenced, record.to_string());
        assert_eq!(crate::decode_event_json(&unfenced).unwrap(), event);
    }
}

/// The defect class of #4730, #4814 and #4717: each model capability has a variant in
/// the stored form that a release without the capability cannot decode. The
/// journal and snapshots have no other protection.
#[cfg(feature = "serde")]
#[test]
fn every_model_capability_is_fenced_in_the_stored_form() {
    use crate::model_capability::*;
    for cap in MODEL_CAPABILITIES {
        let (def, fence) = match *cap {
            RECEIVE_TASK_CAPABILITY => {
                let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
                    <bpmn:message id="m" name="m"><bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements></bpmn:message>
                    <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:receiveTask id="r" messageRef="m" />
                    <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="r" /></bpmn:process></bpmn:definitions>"#;
                (
                    crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
                    "ReceiveTask",
                )
            }
            ADHOC_COMPENSATION_CAPABILITY => {
                let inner = compensable_task("a");
                (
                    model("p", &activating(r#"["a"]"#), &inner, ""),
                    "Compensating",
                )
            }
            ADHOC_EVENT_SUBPROCESS_CAPABILITY => (
                super::adhoc_event_subprocess::hosting(""),
                "EventSubProcessHost",
            ),
            JOB_PRIORITY_CAPABILITY => (super::job_priority::prioritized_tool(), "PrioritizedTool"),
            NESTED_ADHOC_SUBPROCESS_CAPABILITY => (nested("p"), "NestedSubProcessTool"),
            NESTED_ADHOC_END_LISTENERS_CAPABILITY => (
                super::adhoc_nested_end_listeners::nested(),
                "NestedEndListeners",
            ),
            other => panic!("`{other}` needs a fence in the stored form (#4814)"),
        };
        assert_eq!(def.required_model_capabilities(), [*cap]);
        let stored = serde_json::to_string(&def).unwrap();
        assert!(stored.contains(&format!(r#"{{"{fence}":"#)), "{stored}");
    }
}
