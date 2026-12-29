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
            results(&mut run, Value::List(vec![]));
            let incident_key = run.engine.instance(run.inst).unwrap().incidents[0];
            run.apply(Command::ResolveIncident { incident_key });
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
