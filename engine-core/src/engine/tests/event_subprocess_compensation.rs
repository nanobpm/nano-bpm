//! #4798: a compensation throw without an `activityRef` directly in an event
//! sub-process compensates the event sub-process and the scope around it, as in
//! Zeebe (`BpmnCompensationSubscriptionBehaviour#getCompensationScopeKeys`).
use super::{
    adhoc_event_subprocess::{
        adhoc, compensable, declarative, esp, job_task, parse, xml, Run, AGENT,
        NON_INTERRUPTING_SIGNAL,
    },
    *,
};

const THROW: &str = r#"<bpmn:intermediateThrowEvent id="undo"><bpmn:compensateEventDefinition /></bpmn:intermediateThrowEvent>"#;
const MESSAGE: &str = r#"<bpmn:messageEventDefinition messageRef="Msg" />"#;

fn flow(from: &str, to: &str) -> String {
    format!(r#"<bpmn:sequenceFlow id="{from}-{to}" sourceRef="{from}" targetRef="{to}" />"#)
}

/// A signal event sub-process that only throws: `s -> undo -> e`.
fn throwing_esp(interrupting: bool) -> String {
    esp("esp", interrupting, NON_INTERRUPTING_SIGNAL, "undo", THROW)
}

/// `s -> C (compensable) -> undo -> e`.
fn working_esp() -> String {
    let body = compensable("C") + THROW + &flow("C", "undo");
    esp("esp", false, NON_INTERRUPTING_SIGNAL, "C", &body).replace(
        r#"sourceRef="C" targetRef="esp-e""#,
        r#"sourceRef="undo" targetRef="esp-e""#,
    )
}

/// The embedded sub-process `id`: `s -> {steps...} -> e`, plus `extra`.
fn sub_process(id: &str, steps: &[&str], elements: &str) -> String {
    let (start, end) = (format!("{id}-s"), format!("{id}-e"));
    let mut path = vec![start.as_str()];
    path.extend(steps);
    path.push(&end);
    let flows: String = path.windows(2).map(|w| flow(w[0], w[1])).collect();
    format!(
        r#"<bpmn:subProcess id="{id}"><bpmn:startEvent id="{start}" />{elements}<bpmn:endEvent id="{end}" />{flows}</bpmn:subProcess>"#
    )
}

/// The handlers each throw triggered, in trigger order.
fn triggered(run: &Run) -> Vec<Vec<String>> {
    run.log
        .iter()
        .filter_map(|e| match e {
            Event::CompensationTriggered { handlers, .. } => Some(handlers.clone()),
            _ => None,
        })
        .collect()
}

fn assert_no_wait(run: &Run) {
    let instance = run.engine.instance(run.inst).unwrap();
    assert!(instance.compensation_waits.is_empty());
}

/// Each triggered handler records the scope its own subscription was created
/// in: the process for `undo-host`, the event sub-process for `undo-C`.
fn assert_handler_scopes_match_their_subscriptions(run: &Run) {
    let subscribed: BTreeMap<&str, Key> = run
        .log
        .iter()
        .filter_map(|e| match e {
            Event::CompensationSubscriptionCreated { handler, scope, .. } => {
                Some((handler.as_str(), *scope))
            }
            _ => None,
        })
        .collect();
    assert_ne!(subscribed["undo-host"], subscribed["undo-C"]);
    let recorded: Vec<(&str, Key)> = run
        .log
        .iter()
        .filter_map(|e| match e {
            Event::CompensationTriggered {
                handlers,
                handler_scopes,
                ..
            } => Some(
                handlers
                    .iter()
                    .map(String::as_str)
                    .zip(handler_scopes.iter().copied()),
            ),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(
        recorded,
        ["undo-host", "undo-C"].map(|handler| (handler, subscribed[handler]))
    );
}

/// The issue's example: `start -> host (handler) -> next -> end`.
#[test]
fn at_process_level_it_compensates_the_process() {
    for interrupting in [false, true] {
        let mut run = Run::start(parse(&(compensable("host") + &throwing_esp(interrupting))));
        run.complete("host");
        run.signal();
        assert_eq!(run.open("next").len(), usize::from(!interrupting));
        assert_eq!(triggered(&run), [["undo-host"]]);
        assert!(!run.engine.is_completed(run.inst));
        run.complete("undo-host");
        assert_no_wait(&run);
        if !interrupting {
            // Compensated once: a second throw has nothing left to do.
            run.signal();
            assert!(run.open("undo-host").is_empty());
            run.complete("next");
        }
        assert!(run.engine.is_completed(run.inst), "{interrupting}");
    }
}

/// Both scopes form one list, in the order the activities completed.
#[test]
fn both_scopes_are_compensated_in_completion_order() {
    for outer_first in [true, false] {
        let mut run = Run::start(parse(&(compensable("host") + &working_esp())));
        if outer_first {
            run.complete("host");
            run.signal();
            run.complete("C");
            assert_eq!(triggered(&run), [["undo-host", "undo-C"]]);
            assert_handler_scopes_match_their_subscriptions(&run);
            run.complete("undo-C");
            assert!(!run
                .engine
                .instance(run.inst)
                .unwrap()
                .compensation_waits
                .is_empty());
            run.complete("undo-host");
            assert_no_wait(&run);
        } else {
            // What the enclosing scope has not completed is not compensated.
            run.signal();
            run.complete("C");
            assert_eq!(triggered(&run), [["undo-C"]]);
            run.complete("undo-C");
            run.complete("host");
            assert!(run.open("undo-host").is_empty());
        }
        run.complete("next");
        assert!(run.engine.is_completed(run.inst));
    }
}

/// `s -> O (compensable) -> host -> next -> e`.
fn after_o(host: &str) -> ProcessDefinition {
    let xml = xml(&(compensable("O") + &flow("O", "host") + host)).replace(
        r#"sourceRef="s" targetRef="host""#,
        r#"sourceRef="s" targetRef="O""#,
    );
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

/// In an embedded sub-process it reaches that sub-process, with the completed
/// sub-processes nested in it, but not the process around it.
#[test]
fn in_an_embedded_sub_process_it_compensates_that_sub_process_only() {
    for interrupting in [false, true] {
        let inner = compensable("A")
            + &sub_process("nested", &["N"], &compensable("N"))
            + &job_task("hold")
            + &throwing_esp(interrupting);
        let host = sub_process("host", &["A", "nested", "hold"], &inner);
        let mut run = Run::start(after_o(&host));
        for job in ["O", "A", "N"] {
            run.complete(job);
        }
        run.signal();
        assert_eq!(triggered(&run), [["undo-A", "undo-N"]]);
        run.complete("undo-A");
        assert!(run.open("next").is_empty(), "the throw waits for undo-N");
        run.complete("undo-N");
        assert_no_wait(&run);
        if !interrupting {
            run.complete("hold");
        }
        run.finish();
    }
}

/// In a nested event sub-process it reaches the event sub-process around it,
/// and no further.
#[test]
fn in_a_nested_event_sub_process_it_reaches_one_scope_out() {
    let body = compensable("D") + &job_task("hold") + &flow("D", "hold") + &throwing_esp(false);
    let outer = esp("outer", false, MESSAGE, "D", &body).replace(
        r#"sourceRef="D" targetRef="outer-e""#,
        r#"sourceRef="hold" targetRef="outer-e""#,
    );
    let mut run = Run::start(parse(&(compensable("host") + &outer)));
    run.complete("host");
    run.apply(Command::correlate_message("msg", "k"));
    run.complete("D");
    run.signal();
    assert_eq!(triggered(&run), [["undo-D"]]);
    run.complete("undo-D");
    run.complete("hold");
    run.complete("next");
    assert!(run.engine.is_completed(run.inst));
}

/// What another, completed event sub-process of the scope did is not
/// compensated: Zeebe records no scope subscription for an event sub-process.
#[test]
fn it_does_not_compensate_another_event_sub_process() {
    let other = esp("other", false, MESSAGE, "D", &compensable("D"));
    let mut run = Run::start(parse(
        &(compensable("host") + &other + &throwing_esp(false)),
    ));
    run.complete("host");
    run.apply(Command::correlate_message("msg", "k"));
    run.complete("D");
    run.signal();
    assert_eq!(triggered(&run), [["undo-host"]]);
    run.complete("undo-host");
    run.complete("next");
    assert!(run.engine.is_completed(run.inst));
}

/// In an ad-hoc sub-process it compensates the paths that finished, in the
/// order they did, and no path that still runs.
#[test]
fn in_an_ad_hoc_sub_process_it_compensates_the_finished_paths() {
    for interrupting in [false, true] {
        // `P` has not finished: its path goes on with `P2`.
        let inner = compensable("A")
            + &compensable("B")
            + &compensable("P")
            + &job_task("P2")
            + &flow("P", "P2")
            + &job_task("hold")
            + &throwing_esp(interrupting);
        let host = adhoc(&declarative(r#"["A","B","P","hold"]"#), &inner);
        let mut run = Run::start(after_o(&host));
        for job in ["O", "B", "P", "A"] {
            run.complete(job);
        }
        run.signal();
        assert_eq!(triggered(&run), [["undo-B", "undo-A"]]);
        run.complete("undo-B");
        run.complete("undo-A");
        assert_no_wait(&run);
        if !interrupting {
            // Once that path finished, a second throw compensates it alone.
            run.complete("P2");
            run.signal();
            assert_eq!(triggered(&run)[1..], [["undo-P"]]);
            run.complete("undo-P");
            run.complete("hold");
        }
        run.finish();
    }
}

/// An agent's tools are compensated the same way, including a tool that is a
/// sub-process; what is not compensated yet stays for a throw after the
/// container.
#[test]
fn in_an_agent_it_compensates_finished_tools_once() {
    let inner = compensable("A")
        + &sub_process("S", &["S1"], &compensable("S1"))
        + &compensable("B")
        + &throwing_esp(false);
    let outer_throw = r#"<bpmn:intermediateThrowEvent id="late"><bpmn:compensateEventDefinition /></bpmn:intermediateThrowEvent>"#;
    let xml = xml(&(adhoc(AGENT, &inner) + outer_throw + &flow("late", "next"))).replace(
        r#"sourceRef="host" targetRef="next""#,
        r#"sourceRef="host" targetRef="late""#,
    );
    let mut run = Run::start(crate::bpmn::parse_bpmn(&xml).unwrap().remove(0));
    run.turn(&["A", "S"]);
    run.complete("S1");
    run.complete("A");
    run.signal();
    assert_eq!(triggered(&run), [["undo-S1", "undo-A"]]);
    run.complete("undo-S1");
    run.complete("undo-A");
    run.turn(&["B"]);
    run.complete("B");
    run.turn(&[]);
    assert_eq!(triggered(&run)[1..], [["undo-B"]]);
    run.complete("undo-B");
    run.finish();
}

/// A path that finished is sealed once, whether or not a throw ran.
#[test]
fn a_finished_ad_hoc_path_is_recorded_once() {
    let inner = compensable("A") + &job_task("B") + &throwing_esp(false);
    let mut run = Run::start(parse(&adhoc(&declarative(r#"["A","B"]"#), &inner)));
    run.complete("A");
    run.complete("B");
    let seals = run
        .log
        .iter()
        .filter(|e| {
            matches!(
                e,
                Event::CompensationSubscriptionCreated {
                    scope_subscription: true,
                    element_id,
                    ..
                } if element_id == "host#innerInstance"
            )
        })
        .count();
    assert_eq!(seals, 1);
    run.finish();
}

/// A replicated host compensates the enclosing scope only once the partition
/// activated the capability, so a mixed-version group never diverges. A path
/// that finished before the activation is compensated after it.
#[test]
fn a_replicated_host_switches_only_once_activated() {
    let process = compensable("host") + &throwing_esp(false);
    let embedded = sub_process(
        "host",
        &["A", "hold"],
        &(compensable("A") + &job_task("hold") + &throwing_esp(false)),
    );
    for (host, job) in [
        (process, "host"),
        (embedded, "A"),
        (holding_adhoc(&throwing_esp(false)), "A"),
    ] {
        for activated in [false, true] {
            let mut run = start_gated(&host);
            run.complete(job);
            if activated {
                activate(&mut run);
            }
            run.signal();
            assert_eq!(
                run.open(&format!("undo-{job}")).len(),
                usize::from(activated),
                "{job}"
            );
        }
    }
}

/// Runs with the capability off until [`activate`].
fn start_gated(host: &str) -> Run {
    let mut run = Run::start(parse(host));
    run.engine
        .set_event_subprocess_enclosing_compensation(false);
    run
}

fn activate(run: &mut Run) {
    run.engine.set_capability_activation_envelope(vec![
        crate::EVENT_SUBPROCESS_ENCLOSING_COMPENSATION_CAPABILITY.into(),
    ]);
    // Any entry carries the activation; it applies from the next one.
    run.apply(Command::set_variables(run.inst, BTreeMap::new()));
}

/// An ad-hoc container with `A` (compensable), `hold` and `esp`.
fn holding_adhoc(esp: &str) -> String {
    adhoc(
        &declarative(r#"["A","hold"]"#),
        &(compensable("A") + &job_task("hold") + esp),
    )
}

/// The throw was already waiting when the capability was activated: its body
/// runs when the wait ends, not on an activation step, and still compensates a
/// path that finished before the activation.
#[test]
fn a_throw_resumed_after_the_activation_compensates_earlier_paths() {
    let extended = |ext: &str| {
        throwing_esp(false).replace(
            r#"<bpmn:intermediateThrowEvent id="undo">"#,
            &format!(
                r#"<bpmn:intermediateThrowEvent id="undo"><bpmn:extensionElements>{ext}</bpmn:extensionElements>"#
            ),
        )
    };
    let listener = extended(
        r#"<zeebe:executionListeners><zeebe:executionListener eventType="start" type="wait" /></zeebe:executionListeners>"#,
    );
    let mapping = extended(
        r#"<zeebe:ioMapping><zeebe:input source="=assert(ok, ok != null)" target="in" /></zeebe:ioMapping>"#,
    );
    for (esp, has_listener) in [(listener, true), (mapping, false)] {
        let mut run = start_gated(&holding_adhoc(&esp));
        run.complete("A");
        run.signal();
        assert!(triggered(&run).is_empty());
        activate(&mut run);
        if has_listener {
            run.complete("wait");
        } else {
            run.apply(Command::set_variables(
                run.inst,
                BTreeMap::from([("ok".to_string(), Value::Bool(true))]),
            ));
            let incidents = &run.engine.instance(run.inst).unwrap().incidents;
            assert_eq!(incidents.len(), 1);
            let incident = *incidents.iter().next().unwrap();
            run.apply(Command::resolve_incident(incident));
        }
        assert_eq!(triggered(&run), [["undo-A"]], "listener: {has_listener}");
        run.complete("undo-A");
        run.complete("hold");
        run.finish();
    }
}

/// A path that finished before the activation is recorded ahead of what the
/// event sub-process completes after it, although nothing is activated there
/// in between.
#[test]
fn an_earlier_path_keeps_its_place_across_the_activation() {
    let mut run = start_gated(&holding_adhoc(&working_esp()));
    run.signal();
    run.complete("A");
    activate(&mut run);
    run.complete("C");
    assert_eq!(triggered(&run), [["undo-A", "undo-C"]]);
}

/// The same when the event sub-process completes a sub-process, which the drain
/// sweep does without a step of its own.
#[test]
fn an_earlier_path_keeps_its_place_before_a_swept_sub_process() {
    let body = sub_process("S", &["C"], &compensable("C")) + THROW + &flow("S", "undo");
    let esp = esp("esp", false, NON_INTERRUPTING_SIGNAL, "S", &body).replace(
        r#"sourceRef="S" targetRef="esp-e""#,
        r#"sourceRef="undo" targetRef="esp-e""#,
    );
    let mut run = start_gated(&holding_adhoc(&esp));
    run.signal();
    run.complete("A");
    // `C` completes inside `S`, so only the sweep works in the event sub-process.
    activate(&mut run);
    run.complete("C");
    assert_eq!(triggered(&run), [["undo-A", "undo-C"]]);
}

/// Paths that finished before the activation are recorded ahead of the first
/// one that finishes after it, while the container stays open.
#[test]
fn paths_finished_across_the_activation_keep_their_order() {
    let inner = ["A", "B", "C", "D", "E"].map(compensable).concat()
        + &job_task("hold")
        + &throwing_esp(false);
    let host = adhoc(&declarative(r#"["A","B","C","D","E","hold"]"#), &inner);
    let mut run = start_gated(&host);
    for job in ["A", "B", "C"] {
        run.complete(job);
    }
    activate(&mut run);
    run.complete("D");
    run.complete("E");
    run.signal();
    assert_eq!(
        triggered(&run),
        [["undo-A", "undo-B", "undo-C", "undo-D", "undo-E"]]
    );
}

/// The same when another event sub-process that completed before the activation
/// already recorded a subscription in the container: that is no recorded path.
#[test]
fn a_completed_event_sub_process_does_not_hide_unrecorded_paths() {
    let inner = ["A", "B", "C", "D"].map(compensable).concat()
        + &job_task("hold")
        + &esp("other", false, MESSAGE, "X", &compensable("X"))
        + &throwing_esp(false);
    let host = adhoc(&declarative(r#"["A","B","C","D","hold"]"#), &inner);
    let mut run = start_gated(&host);
    for job in ["A", "B", "C"] {
        run.complete(job);
    }
    run.apply(Command::correlate_message("msg", "k"));
    run.complete("X");
    let container = run.container();
    let instance = run.engine.instance(run.inst).unwrap();
    assert!(instance.compensable.has_scope(container));
    assert!(!instance.compensable.has_adhoc_path(container));
    activate(&mut run);
    run.complete("D");
    run.signal();
    assert_eq!(triggered(&run), [["undo-A", "undo-B", "undo-C", "undo-D"]]);
}

/// Recording a path as it ends reads only the new path ends, not the
/// container's history: `n` one-tool turns cost `O(n)`.
#[test]
fn recording_finished_paths_does_not_rescan_the_history() {
    use crate::engine::adhoc::PATH_END_VISITS;
    let inner = compensable("A") + &throwing_esp(false);
    let mut run = Run::start(parse(&adhoc(AGENT, &inner)));
    let mut costs = Vec::new();
    for _ in 0..12 {
        run.turn(&["A"]);
        PATH_END_VISITS.with(|c| c.set(0));
        run.complete("A");
        costs.push(PATH_END_VISITS.with(std::cell::Cell::get));
    }
    // The first turn has only its own path end to read; from the second on the
    // cost is constant.
    assert!(costs[0] > 0, "the probe measures something: {costs:?}");
    assert!(costs[1..].iter().all(|c| *c == costs[1]), "{costs:?}");
}
