//! #4862: an ad-hoc sub-process that is a tool of another one runs its `end`
//! execution listeners, on a natural and on a cancelling completion, before its
//! result reaches the parent container.
use super::adhoc_compensation::{activate_tool, activating, adhoc_key, model, task, Run};
use super::*;

const HOST: &str = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["in1"]' outputCollection="results" outputElement="=got" /></bpmn:extensionElements>"#;

/// The nested container `in1`, with tools A and B and two `end` listeners.
fn in1() -> String {
    format!(
        r#"<bpmn:adHocSubProcess id="in1"><bpmn:extensionElements>
             <zeebe:adHoc activeElementsCollection='=["A","B"]' />
             <zeebe:executionListeners><zeebe:executionListener eventType="end" type="first" /><zeebe:executionListener eventType="end" type="second" /></zeebe:executionListeners>
           </bpmn:extensionElements>{}{}<bpmn:completionCondition>=stop = true</bpmn:completionCondition></bpmn:adHocSubProcess>"#,
        task("A", ""),
        task("B", "")
    )
}

/// `inner` with an agent job on `in1` instead of its activation collection.
fn agentic(inner: &str) -> String {
    inner.replacen(
        r#"<zeebe:adHoc activeElementsCollection='=["A","B"]' />"#,
        r#"<zeebe:taskDefinition type="agent" />"#,
        1,
    )
}

/// The agent says that it is done.
fn agent_is_done(run: &mut Run) {
    let job = run.engine.activate_jobs("agent", "w", 1, 60_000, 0)[0].key;
    run.apply(Command::complete_job_with_result(
        job,
        BTreeMap::new(),
        crate::model::AdHocJobResult {
            completion_condition_fulfilled: true,
            ..Default::default()
        },
    ));
}

pub(super) fn nested() -> ProcessDefinition {
    model("p", HOST, &in1(), "")
}

fn start(stop: bool) -> Run {
    let mut run = Run::start(nested());
    set(&mut run, "stop", Value::Bool(stop));
    run
}

fn set(run: &mut Run, name: &str, value: Value) {
    run.apply(Command::SetVariables {
        scope_key: run.inst,
        variables: vars(&[(name, value)]),
        local: false,
    });
}

/// Completes the listener job of `job_type`, returning `got`.
fn listen(run: &mut Run, job_type: &str, got: &str) -> Vec<Event> {
    assert_eq!(run.open(job_type).len(), 1, "{job_type}");
    let job = run.engine.activate_jobs(job_type, "w", 1, 60_000, 0)[0].key;
    run.apply(Command::complete_job_with(
        job,
        vars(&[("got", Value::Str(got.into()))]),
    ))
}

/// How often `in1` entered COMPLETING and completed, and how many jobs of its
/// listeners were created.
fn counts(run: &Run, key: Key) -> (usize, usize, usize) {
    let count = |f: &dyn Fn(&Event) -> bool| run.log.iter().filter(|e| f(e)).count();
    (
        count(
            &|e| matches!(e, Event::ElementCompleting { element_instance_key, .. } if *element_instance_key == key),
        ),
        count(
            &|e| matches!(e, Event::ElementCompleted { element_instance_key, .. } if *element_instance_key == key),
        ),
        run.engine.state().jobs_on(key).count(),
    )
}

/// The active incidents of the instance.
fn incidents(run: &Run) -> Vec<Key> {
    run.engine
        .state()
        .live_incidents_of(run.inst)
        .map(|i| i.key)
        .collect()
}

/// Sets the parent's output collection.
fn results(run: &mut Run, value: Value) {
    let scope_key = adhoc_key(run, "host");
    run.apply(Command::SetVariables {
        scope_key,
        variables: vars(&[("results", value)]),
        local: true,
    });
}

fn resolve(run: &mut Run) {
    let open = incidents(run);
    assert_eq!(open.len(), 1);
    run.apply(Command::ResolveIncident {
        incident_key: open[0],
    });
}

fn finish(run: &mut Run) {
    run.complete("next");
    assert!(run.done());
}

#[test]
fn end_listeners_run_before_the_result_reaches_the_parent() {
    for cancel in [false, true] {
        let mut run = start(cancel);
        let key = adhoc_key(&run, "in1");
        run.complete("A");
        if cancel {
            assert!(run.open("B").is_empty(), "B was cancelled");
        } else {
            assert!(run.open("first").is_empty(), "B still runs");
            run.complete("B");
        }
        assert!(run.open("second").is_empty(), "one after the other");
        listen(&mut run, "first", "1");
        assert!(run.open("next").is_empty(), "the parent waits");
        let events = listen(&mut run, "second", "2");
        assert!(
            events.iter().any(|e| matches!(
                e,
                Event::AdHocCompleted { container_key, cancelled, .. }
                    if *container_key == key && *cancelled == cancel
            )),
            "{events:?}"
        );
        assert_eq!(counts(&run, key), (1, 1, 2), "{cancel}");
        assert_eq!(
            run.engine.instance(run.inst).unwrap().variables["results"],
            Value::List(vec![Value::Str("2".into())]),
            "the parent collects what the listeners returned"
        );
        finish(&mut run);
    }
}

/// A cancel request on the nested container runs them too.
#[test]
fn a_cancel_request_runs_the_end_listeners_once() {
    let mut run = start(false);
    let key = adhoc_key(&run, "in1");
    for _ in 0..2 {
        // The second request finds only the open listener, which it keeps.
        run.apply(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: key,
            activate_elements: vec![],
            cancel_remaining: true,
        });
        assert_eq!(run.open("first").len(), 1);
    }
    listen(&mut run, "first", "1");
    listen(&mut run, "second", "2");
    assert_eq!(counts(&run, key), (1, 1, 2));
    finish(&mut run);
}

/// The parent refuses the result when its output collection is not a list.
/// Neither resolving that incident nor a cancel request runs the listeners again.
#[test]
fn a_refused_result_does_not_run_the_end_listeners_again() {
    for by_cancel_request in [false, true] {
        for cancel in [false, true] {
            let mut run = start(cancel);
            let (host, key) = (adhoc_key(&run, "host"), adhoc_key(&run, "in1"));
            let results = |run: &mut Run, value| {
                run.apply(Command::SetVariables {
                    scope_key: host,
                    variables: vars(&[("results", value)]),
                    local: true,
                });
            };
            results(&mut run, Value::Str("no list".into()));
            run.complete("A");
            if !cancel {
                run.complete("B");
            }
            listen(&mut run, "first", "1");
            listen(&mut run, "second", "2");
            let incident_key = run.engine.instance(run.inst).unwrap().incidents[0];
            assert_eq!(counts(&run, key).1, 0);

            results(&mut run, Value::List(vec![]));
            if by_cancel_request {
                run.apply(Command::ActivateAdHocActivities {
                    ad_hoc_instance_key: key,
                    activate_elements: vec![],
                    cancel_remaining: true,
                });
            } else {
                run.apply(Command::ResolveIncident { incident_key });
            }
            assert!(run.open("first").is_empty(), "not again");
            assert_eq!(counts(&run, key), (1, 1, 2), "{by_cancel_request} {cancel}");
            assert_eq!(
                run.engine.instance(run.inst).unwrap().variables["results"],
                Value::List(vec![Value::Str("2".into())])
            );
            finish(&mut run);
        }
    }
}

/// Terminating the instance while a listener is open leaves nothing behind.
#[test]
fn cancelling_the_instance_cancels_an_open_end_listener() {
    let mut run = start(true);
    run.complete("A");
    assert_eq!(run.open("first").len(), 1);
    run.apply(Command::CancelInstance {
        instance_key: run.inst,
        terminate_suspended: false,
    });
    assert!(run.open("first").is_empty());
}

/// Only a nested container's `end` listeners need the capability; those of a
/// top-level one stay on its element. A nested `start` listener is rejected.
#[test]
fn only_nested_end_listeners_are_stored_in_the_catalog() {
    let cap = crate::model_capability::NESTED_ADHOC_END_LISTENERS_CAPABILITY;
    let def = nested();
    assert_eq!(def.required_model_capabilities(), [cap]);
    let types = |id: &str| -> Vec<String> {
        let c = def.adhoc.iter().find(|c| c.container_id == id).unwrap();
        c.end_listeners.iter().map(|l| l.job_type.clone()).collect()
    };
    assert_eq!(types("in1"), ["first", "second"]);
    assert!(types("host").is_empty());

    let top = activating(r#"["A"]"#).replace(
        "</bpmn:extensionElements>",
        r#"<zeebe:executionListeners><zeebe:executionListener eventType="end" type="x" /></zeebe:executionListeners></bpmn:extensionElements>"#,
    );
    let top = model("p", &top, &task("A", ""), "");
    assert!(top.required_model_capabilities().is_empty());
    assert!(top.adhoc[0].end_listeners.is_empty());

    let start = in1().replacen(r#"eventType="end""#, r#"eventType="start""#, 1);
    let xml = super::adhoc_compensation::model_xml("p", HOST, &start, "");
    let error = crate::bpmn::parse_bpmn(&xml).unwrap_err().to_string();
    assert!(error.contains("`start` execution listener"), "{error}");
}

#[cfg(feature = "serde")]
#[test]
fn the_listeners_round_trip_through_the_stored_form() {
    let def = nested();
    let json = serde_json::to_string(&def).unwrap();
    assert!(json.contains(r#"{"NestedEndListeners":"BpmnTask"}"#));
    assert_eq!(
        serde_json::from_str::<ProcessDefinition>(&json).unwrap(),
        def
    );
}

/// A tool activated while the listeners run, or while the parent refuses the
/// result, keeps the nested container open. Its completion runs the listeners
/// again, as for a top-level container (#4779).
#[test]
fn a_late_tool_keeps_the_nested_container_open() {
    for refused in [false, true] {
        let mut run = start(false);
        let (host, key) = (adhoc_key(&run, "host"), adhoc_key(&run, "in1"));
        let results = |run: &mut Run, value| {
            run.apply(Command::SetVariables {
                scope_key: host,
                variables: vars(&[("results", value)]),
                local: true,
            });
        };
        run.complete("A");
        run.complete("B");
        if refused {
            results(&mut run, Value::Str("no list".into()));
        } else {
            activate_tool(&mut run, "in1", "A");
        }
        listen(&mut run, "first", "1");
        listen(&mut run, "second", "2");
        if refused {
            activate_tool(&mut run, "in1", "A");
            assert!(incidents(&run).is_empty(), "the refusal is superseded");
            results(&mut run, Value::List(vec![]));
        }
        assert_eq!(counts(&run, key).1, 0, "A still runs");
        run.complete("A");
        listen(&mut run, "first", "3");
        listen(&mut run, "second", "4");
        assert_eq!(counts(&run, key).1, 1);
        assert_eq!(
            run.engine.instance(run.inst).unwrap().variables["results"],
            Value::List(vec![Value::Str("4".into())]),
            "{refused}"
        );
        finish(&mut run);
    }
}

/// A tool that starts after the parent refused the result is new work: however
/// it ends, and before the operator touches anything, the listeners run again.
/// A second refusal then behaves like the first.
#[test]
fn a_tool_finished_after_a_refusal_runs_the_end_listeners_again() {
    for end in ["drained", "condition", "cancel request"] {
        let mut run = start(false);
        let key = adhoc_key(&run, "in1");
        results(&mut run, Value::Str("no list".into()));
        run.complete("A");
        run.complete("B");
        listen(&mut run, "first", "1");
        listen(&mut run, "second", "2");
        assert_eq!(incidents(&run).len(), 1, "refused");

        activate_tool(&mut run, "in1", "A");
        match end {
            "cancel request" => {
                run.apply(Command::ActivateAdHocActivities {
                    ad_hoc_instance_key: key,
                    activate_elements: vec![],
                    cancel_remaining: true,
                });
            }
            _ => {
                set(&mut run, "stop", Value::Bool(end == "condition"));
                run.complete("A");
            }
        }
        listen(&mut run, "first", "3");
        listen(&mut run, "second", "4");
        assert_eq!(counts(&run, key).1, 0, "{end}: refused again");
        results(&mut run, Value::List(vec![]));
        resolve(&mut run);
        assert!(run.open("first").is_empty(), "{end}: not a third time");
        assert_eq!(
            run.engine.instance(run.inst).unwrap().variables["results"],
            Value::List(vec![Value::Str("4".into())]),
            "{end}"
        );
        finish(&mut run);
    }
}

/// The same for an agent's container: it is completing, so the drained tool
/// asks the agent for no further turn.
#[test]
fn a_tool_finished_after_a_refusal_asks_the_agent_for_no_turn() {
    let mut run = Run::start(model("p", HOST, &agentic(&in1()), ""));
    set(&mut run, "stop", Value::Bool(false));
    results(&mut run, Value::Str("no list".into()));
    agent_is_done(&mut run);
    listen(&mut run, "first", "1");
    listen(&mut run, "second", "2");
    activate_tool(&mut run, "in1", "A");
    run.complete("A");
    assert!(run.open("agent").is_empty());
    results(&mut run, Value::List(vec![]));
    listen(&mut run, "first", "3");
    listen(&mut run, "second", "4");
    finish(&mut run);
}

/// `in1` with output mappings, whose first listener's type is a mapped value.
fn mapped(outputs: &str, after: &str) -> ProcessDefinition {
    mapped_in(&in1(), outputs, after)
}

fn mapped_in(inner: &str, outputs: &str, after: &str) -> ProcessDefinition {
    let inner = inner
        .replacen(r#"type="first""#, r#"type="=kind""#, 1)
        .replacen(
            "<zeebe:executionListeners>",
            &format!("<zeebe:ioMapping>{outputs}</zeebe:ioMapping><zeebe:executionListeners>"),
            1,
        );
    model(
        "p",
        &HOST.replace("=got", "=[n, got]"),
        &(inner + after),
        "",
    )
}

const KIND_AND_COUNT: &str =
    r#"<zeebe:output source="=source" target="kind" /><zeebe:output source="=n + 1" target="n" />"#;

fn variable(run: &Run, name: &str) -> Value {
    run.engine.instance(run.inst).unwrap().variables[name].clone()
}

/// Output mappings apply before the `end` listeners (ADR 0037), once: neither
/// the hand-over to the parent nor its retry applies them again.
#[test]
fn output_mappings_apply_once_before_the_end_listeners() {
    for cancel in [false, true] {
        let mut run = Run::start(mapped(KIND_AND_COUNT, ""));
        set(&mut run, "stop", Value::Bool(cancel));
        set(&mut run, "n", Value::Int(1));
        set(&mut run, "source", Value::Str("audit".into()));
        results(&mut run, Value::Str("no list".into()));
        run.complete("A");
        if !cancel {
            run.complete("B");
        }
        assert!(incidents(&run).is_empty(), "{cancel}");
        assert_eq!(variable(&run, "n"), Value::Int(2), "before the listeners");
        listen(&mut run, "audit", "1");
        listen(&mut run, "second", "2");
        results(&mut run, Value::List(vec![]));
        resolve(&mut run);
        assert_eq!(variable(&run, "n"), Value::Int(2), "{cancel}: once");
        assert_eq!(
            variable(&run, "results"),
            Value::List(vec![Value::List(vec![
                Value::Int(2),
                Value::Str("2".into())
            ])])
        );
        finish(&mut run);
    }
}

/// A tool that follows the nested container on its path reads the mapped
/// values, applied once as well.
#[test]
fn output_mappings_apply_once_on_a_continued_path() {
    let after = task("C", "") + r#"<bpmn:sequenceFlow id="c" sourceRef="in1" targetRef="C" />"#;
    let mut run = Run::start(mapped(KIND_AND_COUNT, &after));
    set(&mut run, "stop", Value::Bool(true));
    set(&mut run, "n", Value::Int(1));
    set(&mut run, "source", Value::Str("audit".into()));
    run.complete("A");
    listen(&mut run, "audit", "1");
    listen(&mut run, "second", "2");
    assert_eq!(variable(&run, "n"), Value::Int(2));
    run.complete("C");
    finish(&mut run);
}

/// A mapping that fails parks the container before its listeners; a mapped
/// value that is no valid listener type is mapped again once corrected.
#[test]
fn a_failed_output_mapping_or_listener_type_is_retried() {
    for (outputs, bad) in [
        (
            r#"<zeebe:output source="=assert(source, source != null)" target="kind" />"#,
            Value::Null,
        ),
        (
            r#"<zeebe:output source="=source" target="kind" />"#,
            Value::Int(7),
        ),
    ] {
        for cancel in [false, true] {
            let mut run = Run::start(mapped(outputs, ""));
            let key = adhoc_key(&run, "in1");
            set(&mut run, "stop", Value::Bool(cancel));
            set(&mut run, "n", Value::Int(1));
            set(&mut run, "source", bad.clone());
            run.complete("A");
            if !cancel {
                run.complete("B");
            }
            assert!(run.open("second").is_empty());
            set(&mut run, "source", Value::Str("audit".into()));
            resolve(&mut run);
            listen(&mut run, "audit", "1");
            listen(&mut run, "second", "2");
            assert_eq!(counts(&run, key), (1, 1, 2), "{bad:?} {cancel}");
            finish(&mut run);
        }
    }
}

/// A variable of the container's own that shadows a mapped one takes the mapped
/// value, also when the listeners start again after a bad listener type. The
/// parent's completion condition reads the parent's value, not that copy.
#[test]
fn a_shadowed_output_reaches_the_listeners_and_the_parent() {
    for bad_type in [false, true] {
        let io = format!(
            r#"<zeebe:input source="=n" target="n" />{}"#,
            KIND_AND_COUNT.replace("=n + 1", "=if n = null then 2 else n + 1")
        );
        let inner = in1()
            .replacen(
                r#"type="first""#,
                r#"type="=if n > 1 then kind else null""#,
                1,
            )
            .replacen(
                "<zeebe:executionListeners>",
                &format!("<zeebe:ioMapping>{io}</zeebe:ioMapping><zeebe:executionListeners>"),
                1,
            );
        let mut run = Run::start(model(
            "p",
            &HOST
                .replace("=got", "=[n, got]")
                .replace(r#"["in1"]"#, r#"["in1","D"]"#),
            &(inner
                + &task("D", "")
                + "<bpmn:completionCondition>=n = 50</bpmn:completionCondition>"),
            "",
        ));
        set(&mut run, "stop", Value::Bool(true));
        let source = if bad_type {
            Value::Int(7)
        } else {
            Value::Str("audit".into())
        };
        set(&mut run, "source", source);
        run.complete("A");
        if bad_type {
            set(&mut run, "source", Value::Str("audit".into()));
            resolve(&mut run);
        }
        // Resolving re-applies the mappings (ADR 0037), so `n` rises again.
        let n = variable(&run, "n");
        listen(&mut run, "audit", "1");
        set(&mut run, "n", Value::Int(50));
        listen(&mut run, "second", "2");
        assert!(run.open("D").is_empty(), "the condition holds");
        assert_eq!(
            variable(&run, "results"),
            Value::List(vec![Value::List(vec![n, Value::Str("2".into())])]),
            "{bad_type}"
        );
        finish(&mut run);
    }
}

/// The `mapped` model as process `q`, with these listener types on `in1`.
fn remodelled(listeners: &[&str], after: &str) -> ProcessDefinition {
    relisten(mapped(KIND_AND_COUNT, after), listeners)
}

fn relisten(mut def: ProcessDefinition, listeners: &[&str]) -> ProcessDefinition {
    def.id = "q".into();
    let nested = def.adhoc.iter_mut().find(|c| c.container_id == "in1");
    let declared = &mut nested.unwrap().end_listeners;
    let template = declared[1].clone();
    *declared = listeners
        .iter()
        .map(|job_type| {
            let mut listener = template.clone();
            listener.job_type = (*job_type).into();
            listener
        })
        .collect();
    def
}

/// Migrates the instance onto `target`, whose element ids are the same.
fn migrate(run: &mut Run, target: ProcessDefinition, tools: &[&str]) {
    let target_process_definition_key = run
        .apply(Command::DeployProcess(target))
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .unwrap();
    run.apply(Command::MigrateInstance {
        instance_key: run.inst,
        target_process_definition_key,
        mapping_instructions: ["host", "in1"]
            .iter()
            .chain(tools)
            .map(|id| ((*id).to_string(), (*id).to_string()))
            .collect(),
    });
}

/// `mapped`, its tools done and `n` mapped from 1 to 2: `audit` is open.
fn mapped_run(after: &str) -> Run {
    let mut run = Run::start(mapped(KIND_AND_COUNT, after));
    set(&mut run, "stop", Value::Bool(false));
    set(&mut run, "n", Value::Int(1));
    set(&mut run, "source", Value::Str("audit".into()));
    run.complete("A");
    run.complete("B");
    assert_eq!(variable(&run, "n"), Value::Int(2));
    run
}

/// That the mappings ran is a fact of the instance, not of its definition: a
/// migration that drops the listeners while one is open applies them no more.
#[test]
fn output_mappings_apply_once_when_a_migration_drops_the_open_listeners() {
    let after = task("C", "") + r#"<bpmn:sequenceFlow id="c" sourceRef="in1" targetRef="C" />"#;
    for after in ["", after.as_str()] {
        let mut run = mapped_run(after);
        migrate(&mut run, remodelled(&[], after), &[]);
        listen(&mut run, "audit", "1");
        assert!(run.open("second").is_empty(), "the target has none");
        assert_eq!(variable(&run, "n"), Value::Int(2), "once: {after}");
        if !after.is_empty() {
            run.complete("C");
        }
        finish(&mut run);
    }
}

/// The same once the parent refused the result: whatever listeners the target
/// declares, resolving hands over the result as it stands.
#[test]
fn a_refused_result_survives_a_migration_that_changes_the_listeners() {
    for listeners in [&[][..], &["x"], &["x", "y", "z"]] {
        for by_cancel_request in [false, true] {
            let mut run = mapped_run("");
            let key = adhoc_key(&run, "in1");
            results(&mut run, Value::Str("no list".into()));
            listen(&mut run, "audit", "1");
            listen(&mut run, "second", "2");
            migrate(&mut run, remodelled(listeners, ""), &[]);
            results(&mut run, Value::List(vec![]));
            if by_cancel_request {
                run.apply(Command::ActivateAdHocActivities {
                    ad_hoc_instance_key: key,
                    activate_elements: vec![],
                    cancel_remaining: true,
                });
            } else {
                resolve(&mut run);
            }
            assert_eq!(variable(&run, "n"), Value::Int(2), "{listeners:?}");
            assert_eq!(counts(&run, key), (1, 1, 2), "{listeners:?}");
            finish(&mut run);
        }
    }
}

/// The other way round: a refused result whose mappings never applied gets them,
/// and the listeners of the target, once.
#[test]
fn a_migration_that_adds_listeners_still_applies_the_output_mappings() {
    let mut source = remodelled(&[], "");
    source.id = "p".into();
    let mut run = Run::start(source);
    set(&mut run, "stop", Value::Bool(false));
    set(&mut run, "n", Value::Int(1));
    set(&mut run, "source", Value::Str("audit".into()));
    results(&mut run, Value::Str("no list".into()));
    run.complete("A");
    run.complete("B");
    assert_eq!(incidents(&run).len(), 1);
    assert_eq!(variable(&run, "n"), Value::Int(1), "not applied yet");
    migrate(&mut run, remodelled(&["x"], ""), &[]);
    results(&mut run, Value::List(vec![]));
    resolve(&mut run);
    listen(&mut run, "x", "1");
    assert_eq!(variable(&run, "n"), Value::Int(2));
    finish(&mut run);
}

/// A tool activated since is new work, whose completion maps again, with or
/// without listeners in the target, and also after a failed attempt.
#[test]
fn a_late_tool_applies_the_output_mappings_again_after_a_migration() {
    for listeners in [&[][..], &["x"]] {
        for fails_first in [false, true] {
            let mut run = mapped_run("");
            activate_tool(&mut run, "in1", "A");
            migrate(&mut run, remodelled(listeners, ""), &["A"]);
            listen(&mut run, "audit", "1");
            if fails_first {
                results(&mut run, Value::Str("no list".into()));
            }
            run.complete("A");
            if !listeners.is_empty() {
                listen(&mut run, "x", "2");
            }
            if fails_first {
                results(&mut run, Value::List(vec![]));
                resolve(&mut run);
            }
            assert_eq!(
                variable(&run, "n"),
                Value::Int(3),
                "{listeners:?} {fails_first}"
            );
            finish(&mut run);
        }
    }
}

/// Whether a refusal is superseded is a fact of the instance too: a late tool
/// resolves it even if a migration dropped the listeners since. The agent of a
/// completing container is asked for no turn, whatever the wait's setting.
#[test]
fn a_late_tool_supersedes_a_refusal_after_a_migration_dropped_the_listeners() {
    for agent in [false, true] {
        for repaired in [false, true] {
            for waits in [false, true] {
                let mut run = refused_run(agent, waits);
                migrate(&mut run, dropped(agent), &[]);
                activate_tool(&mut run, "in1", "A");
                assert!(incidents(&run).is_empty(), "the refusal is superseded");
                if repaired {
                    results(&mut run, Value::List(vec![]));
                }
                run.complete("A");
                assert!(run.open("agent").is_empty(), "no further turn");
                if !repaired {
                    results(&mut run, Value::List(vec![]));
                    resolve(&mut run);
                }
                assert_eq!(variable(&run, "n"), Value::Int(3), "mapped again, once");
                finish(&mut run);
            }
        }
    }
}

/// A tool that runs while a retained listener finishes keeps the container open
/// after the same migration.
#[test]
fn a_late_tool_outlives_a_retained_listener_after_a_migration() {
    for agent in [false, true] {
        for waits in [false, true] {
            let mut run = completing_run(agent, waits);
            activate_tool(&mut run, "in1", "A");
            migrate(&mut run, dropped(agent), &["A"]);
            listen(&mut run, "audit", "1");
            assert_eq!(run.open("A").len(), 1, "A still runs");
            run.complete("A");
            assert!(run.open("agent").is_empty(), "no further turn");
            assert_eq!(variable(&run, "n"), Value::Int(3));
            finish(&mut run);
        }
    }
}

/// The `mapped` model, optionally with an agent's container.
fn mapped_for(agent: bool) -> ProcessDefinition {
    let inner = if agent { agentic(&in1()) } else { in1() };
    mapped_in(&inner, KIND_AND_COUNT, "")
}

/// The migration target without `end` listeners.
fn dropped(agent: bool) -> ProcessDefinition {
    relisten(mapped_for(agent), &[])
}

/// `in1` completing, its first listener `audit` open and `n` mapped to 2.
fn completing_run(agent: bool, waits: bool) -> Run {
    let mut run = Run::start(mapped_for(agent));
    run.engine.set_adhoc_completion_waits(waits);
    set(&mut run, "stop", Value::Bool(false));
    set(&mut run, "n", Value::Int(1));
    set(&mut run, "source", Value::Str("audit".into()));
    if agent {
        agent_is_done(&mut run);
    } else {
        run.complete("A");
        run.complete("B");
    }
    assert_eq!(variable(&run, "n"), Value::Int(2));
    run
}

/// The same once the parent refused the result.
fn refused_run(agent: bool, waits: bool) -> Run {
    let mut run = completing_run(agent, waits);
    results(&mut run, Value::Str("no list".into()));
    listen(&mut run, "audit", "1");
    listen(&mut run, "second", "2");
    assert_eq!(incidents(&run).len(), 1, "refused");
    run
}
