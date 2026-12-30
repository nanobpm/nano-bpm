//! #4768: a nested ad-hoc container whose result its parent refused (an
//! incident on the container) completes as a container when the incident is
//! resolved: its runtime record goes, and no tool is orphaned.
use super::adhoc_compensation::{activate_tool, adhoc_key, compensable_task, model, task, Run};
use super::*;

const HOST: &str = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["in"]' outputCollection="results" outputElement="=1" /></bpmn:extensionElements>"#;

/// How the nested container `in` is set up.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Plain,
    Agent,
    EndListener,
    Compensating,
    EventSubProcess,
}

const KINDS: [Kind; 5] = [
    Kind::Plain,
    Kind::Agent,
    Kind::EndListener,
    Kind::Compensating,
    Kind::EventSubProcess,
];

fn process(kind: Kind) -> ProcessDefinition {
    let (config, listeners) = match kind {
        Kind::Agent => (
            r#"<zeebe:taskDefinition type="agent" /><zeebe:adHoc />"#,
            "",
        ),
        Kind::EndListener => (
            r#"<zeebe:adHoc activeElementsCollection='=["A","B"]' />"#,
            r#"<zeebe:executionListeners><zeebe:executionListener eventType="end" type="audit" /></zeebe:executionListeners>"#,
        ),
        _ => (
            r#"<zeebe:adHoc activeElementsCollection='=["A","B"]' />"#,
            "",
        ),
    };
    let a = match kind {
        Kind::Compensating => compensable_task("A"),
        _ => task("A", ""),
    };
    let event_sub_process = match kind {
        Kind::EventSubProcess => {
            r#"<bpmn:subProcess id="esp" triggeredByEvent="true"><bpmn:startEvent id="es" isInterrupting="false"><bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:startEvent><bpmn:endEvent id="ee" /><bpmn:sequenceFlow id="ef" sourceRef="es" targetRef="ee" /></bpmn:subProcess>"#
        }
        _ => "",
    };
    let inner = format!(
        r#"<bpmn:adHocSubProcess id="in"><bpmn:extensionElements>{config}{listeners}</bpmn:extensionElements>{a}{}{}{event_sub_process}<bpmn:completionCondition>=stop = true</bpmn:completionCondition></bpmn:adHocSubProcess>"#,
        task("B", ""),
        task("C", ""),
    );
    model("p", HOST, &inner, "")
}

/// Whether, and how, the completion wait (#4779) is active.
#[derive(Clone, Copy, Debug)]
enum Wait {
    Local,
    Activated,
    /// A replicated partition that did not activate it yet.
    Inactive,
}

const ACTIVE: [Wait; 2] = [Wait::Local, Wait::Activated];

fn set(run: &mut Run, scope_key: Key, name: &str, value: Value) {
    run.apply(Command::SetVariables {
        scope_key,
        variables: vars(&[(name, value)]),
        local: true,
    });
}

/// `in` has completed, cancelling `B` when `cancel`, and `host` refused its
/// result.
fn refused(kind: Kind, wait: Wait, cancel: bool) -> Run {
    let mut run = Run::start(process(kind));
    run.engine
        .set_adhoc_completion_waits(matches!(wait, Wait::Local));
    if matches!(wait, Wait::Activated) {
        run.engine.set_capability_activation_envelope(vec![
            crate::ADHOC_COMPLETION_WAIT_CAPABILITY.into(),
        ]);
    }
    let (inst, host) = (run.inst, adhoc_key(&run, "host"));
    set(&mut run, inst, "stop", Value::Bool(false));
    set(&mut run, host, "results", Value::Str("no list".into()));
    if matches!(kind, Kind::Agent) {
        activate_tool(&mut run, "in", "A");
        activate_tool(&mut run, "in", "B");
    }
    if cancel {
        set(&mut run, inst, "stop", Value::Bool(true));
        run.complete("A");
        assert!(run.open("B").is_empty(), "B was cancelled");
        set(&mut run, inst, "stop", Value::Bool(false));
    } else {
        run.complete("A");
        run.complete("B");
        if matches!(kind, Kind::Agent) {
            run.complete("agent");
        }
    }
    if matches!(kind, Kind::EndListener) {
        run.complete("audit");
    }
    assert_eq!(run.engine.instance(run.inst).unwrap().incidents.len(), 1);
    run
}

/// Repairs the parent's collection and resolves the incident, unless a tool
/// activated since the refusal already did (#4862).
fn resolve(run: &mut Run) {
    let host = adhoc_key(run, "host");
    set(run, host, "results", Value::List(Vec::new()));
    let open = run.engine.state().live_incidents_of(run.inst).next();
    if let Some(incident_key) = open.map(|i| i.key) {
        run.apply(Command::ResolveIncident { incident_key });
    }
}

/// Both containers are gone from the record, once each, and nothing is left.
fn finish(mut run: Run, inner: Key, context: &str) {
    let instance = run.engine.instance(run.inst).unwrap();
    assert!(instance.adhoc_instances.is_empty(), "{context}");
    let completed = run
        .log
        .iter()
        .filter(
            |e| matches!(e, Event::AdHocCompleted { container_key, .. } if *container_key == inner),
        )
        .count();
    assert_eq!(completed, 1, "{context}");
    run.complete("next");
    if !run.open("undo-A").is_empty() {
        run.complete("undo-A");
    }
    assert!(run.done(), "{context}");
    assert!(
        !run.engine.state().jobs.values().any(|j| j.state.is_live()),
        "{context}"
    );
}

#[test]
fn a_resolved_refusal_drops_the_nested_containers_record() {
    for kind in KINDS {
        for wait in ACTIVE {
            for cancel in [false, true] {
                let context = format!("{kind:?} {wait:?} cancel={cancel}");
                let mut run = refused(kind, wait, cancel);
                let inner = adhoc_key(&run, "in");
                resolve(&mut run);
                finish(run, inner, &context);
            }
        }
    }
}

/// A tool activated while the incident is open keeps the container open.
#[test]
fn a_tool_activated_while_the_refusal_is_open_is_not_orphaned() {
    for kind in KINDS {
        for wait in ACTIVE {
            for cancel in [false, true] {
                let context = format!("{kind:?} {wait:?} cancel={cancel}");
                let mut run = refused(kind, wait, cancel);
                let inner = adhoc_key(&run, "in");
                activate_tool(&mut run, "in", "C");
                resolve(&mut run);
                assert!(run.open("next").is_empty(), "{context}: C still runs");
                run.complete("C");
                if matches!(kind, Kind::EndListener) {
                    run.complete("audit");
                }
                finish(run, inner, &context);
            }
        }
    }
}

/// The completed container accepts no further activation.
#[test]
fn a_resolved_container_accepts_no_activation() {
    // `after` keeps the parent, and so the instance's records, alive.
    let host = HOST.replace(r#"["in"]"#, r#"["in","after"]"#);
    let inner = format!(
        r#"<bpmn:adHocSubProcess id="in"><bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["A"]' /></bpmn:extensionElements>{}</bpmn:adHocSubProcess>{}"#,
        task("A", ""),
        task("after", "")
    );
    let mut run = Run::start(model("p", &host, &inner, ""));
    let (host, inner) = (adhoc_key(&run, "host"), adhoc_key(&run, "in"));
    set(&mut run, host, "results", Value::Str("no list".into()));
    run.complete("A");
    resolve(&mut run);
    let records = &run.engine.instance(run.inst).unwrap().adhoc_instances;
    assert_eq!(records.keys().copied().collect::<Vec<_>>(), [host]);
    let late = run.engine.apply_command(Command::ActivateAdHocActivities {
        ad_hoc_instance_key: inner,
        activate_elements: vec![activate_element("A")],
        cancel_remaining: false,
    });
    assert!(late.is_err(), "{late:?}");
}

/// An agent that cancels the remaining tools ended its loop: the resolved
/// container completes instead of asking it for another turn.
#[test]
fn a_refused_agent_that_cancelled_its_tools_gets_no_further_turn() {
    for late in [false, true] {
        let mut run = Run::start(process(Kind::Agent));
        let (inst, host) = (run.inst, adhoc_key(&run, "host"));
        let inner = adhoc_key(&run, "in");
        set(&mut run, inst, "stop", Value::Bool(false));
        set(&mut run, host, "results", Value::Str("no list".into()));
        activate_tool(&mut run, "in", "B");
        let agent = run.engine.activate_jobs("agent", "w", 1, 60_000, 0)[0].key;
        run.apply(Command::complete_job_with_result(
            agent,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                cancel_remaining_instances: true,
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ));
        assert!(run.open("B").is_empty(), "B was cancelled");
        if late {
            activate_tool(&mut run, "in", "C");
        }
        resolve(&mut run);
        if late {
            run.complete("C");
        }
        assert!(run.open("agent").is_empty(), "the loop ended");
        finish(run, inner, &format!("late={late}"));
    }
}

/// Until a replicated partition activates the wait, it emits exactly what the
/// previous release does: no `AdHocCompletionDeferred`, and the redrive leaves
/// the record behind.
#[test]
fn a_replicated_partition_keeps_the_previous_redrive_until_activation() {
    for cancel in [false, true] {
        let mut run = refused(Kind::Plain, Wait::Inactive, cancel);
        let inner = adhoc_key(&run, "in");
        resolve(&mut run);
        assert!(!run
            .log
            .iter()
            .any(|e| matches!(e, Event::AdHocCompletionDeferred { .. })
                || matches!(
                    e,
                    Event::AdHocCompleted { container_key, .. } if *container_key == inner
                )));
        assert_eq!(run.open("next").len(), 1, "cancel={cancel}");
    }
}
