//! #4779: a tool activated while a container's completion is pending (its
//! `end` listeners are open, or the completion is parked on an incident). The
//! container waits for it, and leaves no job of its own behind. These
//! containers take no part in compensation; `adhoc_compensation.rs` covers the
//! ones that do.
use super::adhoc_compensation::{activate_tool, activating, compensable_task, model, task, Run};
use super::*;

const AUDIT: &str = r#"<zeebe:executionListeners><zeebe:executionListener eventType="end" type="audit" /></zeebe:executionListeners>"#;

/// A declarative container starting `A`, with extra extension elements.
fn starting_a(extra: &str) -> String {
    activating(r#"["A"]"#).replace(
        "</bpmn:extensionElements>",
        &format!("{extra}</bpmn:extensionElements>"),
    )
}

fn start(host: &str) -> Run {
    Run::start(model("p", host, &(task("A", "") + &task("B", "")), ""))
}

/// Runs to the end of the process: `next` is reached once, nothing is left.
fn finish(mut run: Run) {
    run.complete("next");
    assert!(run.done());
    assert!(
        !run.engine.state().jobs.values().any(|j| j.state.is_live()),
        "no job outlives the instance"
    );
}

#[test]
fn a_container_waits_for_a_tool_running_when_its_end_listeners_finish() {
    let mut run = start(&starting_a(AUDIT));
    run.complete("A");
    activate_tool(&mut run, "host", "B");
    run.complete("audit");
    assert!(run.open("next").is_empty(), "B still runs");
    run.complete("B");
    run.complete("audit");
    finish(run);
}

#[test]
fn a_tool_finishing_while_end_listeners_run_replaces_the_open_listener_job() {
    let mut run = start(&starting_a(AUDIT));
    run.complete("A");
    let first = run.open("audit");
    activate_tool(&mut run, "host", "B");
    run.complete("B");
    // `complete` asserts there is exactly one.
    assert_ne!(run.open("audit"), first);
    run.complete("audit");
    finish(run);
}

/// The completion is parked on a failing output mapping when the tool starts.
#[test]
fn a_completion_retried_by_an_incident_waits_for_a_running_tool() {
    let mapping = r#"<zeebe:ioMapping><zeebe:output source="=assert(ok, ok != null)" target="x" /></zeebe:ioMapping>"#;
    let mut run = start(&starting_a(mapping));
    run.complete("A");
    activate_tool(&mut run, "host", "B");
    set_root(&mut run, "ok", Value::Int(1));
    resolve_incident(&mut run);
    assert!(run.open("next").is_empty(), "B still runs");
    run.complete("B");
    finish(run);
}

/// The late tool's activation failed: only the container's incident shows it.
#[test]
fn a_container_waits_for_a_failed_activation_when_its_end_listeners_finish() {
    let inner =
        task("A", "") + &task("B", "").replace(r#"Definition type="B""#, r#"Definition type="=t""#);
    let mut run = Run::start(model("p", &starting_a(AUDIT), &inner, ""));
    run.complete("A");
    activate_tool(&mut run, "host", "B");
    run.complete("audit");
    assert!(run.open("next").is_empty(), "B is still outstanding");
    set_root(&mut run, "t", Value::Str("B".into()));
    resolve_incident(&mut run);
    run.complete("B");
    run.complete("audit");
    finish(run);
}

/// An agent that ended its loop is not asked for another turn by a late tool.
#[test]
fn a_late_tool_does_not_restart_the_loop_of_a_completing_agent() {
    for listener_first in [true, false] {
        let host = format!(
            r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" /><zeebe:adHoc />{AUDIT}</bpmn:extensionElements>"#
        );
        let mut run = start(&host);
        // No activation and nothing running: the agent is done.
        run.complete("agent");
        activate_tool(&mut run, "host", "B");
        if listener_first {
            run.complete("audit");
            assert!(run.open("next").is_empty(), "B still runs");
        }
        run.complete("B");
        assert!(run.open("agent").is_empty(), "{listener_first}");
        run.complete("audit");
        finish(run);
    }
}

/// A replicated partition keeps the previous release's completion until the
/// capability is activated through its log.
#[test]
fn a_replicated_partition_waits_only_once_the_capability_is_activated() {
    for activated in [false, true] {
        let mut run = start(&starting_a(AUDIT));
        run.engine.set_adhoc_completion_waits(false);
        if activated {
            run.engine.set_capability_activation_envelope(vec![
                crate::ADHOC_COMPLETION_WAIT_CAPABILITY.into(),
            ]);
        }
        run.complete("A");
        activate_tool(&mut run, "host", "B");
        run.complete("audit");
        assert_eq!(run.open("next").is_empty(), activated);
    }
}

/// A replica restored from a previous release's snapshot lacks the `completing`
/// mark a replaying one has. Activation makes them equal; a container that
/// takes part in compensation keeps its mark, which every release records.
#[test]
fn activating_the_capability_drops_marks_recorded_before_it() {
    let compensable = compensable_task("A") + &task("B", "");
    for (inner, kept) in [(task("A", "") + &task("B", ""), false), (compensable, true)] {
        let mut run = Run::start(model("p", &starting_a(AUDIT), &inner, ""));
        run.engine.set_adhoc_completion_waits(false);
        run.complete("A");
        assert!(completing(&run));
        run.engine.set_capability_activation_envelope(vec![
            crate::ADHOC_COMPLETION_WAIT_CAPABILITY.into(),
        ]);
        set_root(&mut run, "x", Value::Int(1));
        assert_eq!(completing(&run), kept);
    }
}

fn completing(run: &Run) -> bool {
    run.engine
        .instance(run.inst)
        .unwrap()
        .adhoc_instances
        .values()
        .any(|a| a.completing)
}

fn set_root(run: &mut Run, name: &str, value: Value) {
    run.apply(Command::SetVariables {
        scope_key: run.inst,
        variables: vars(&[(name, value)]),
        local: false,
    });
}

fn resolve_incident(run: &mut Run) {
    let incident_key = run.engine.instance(run.inst).unwrap().incidents[0];
    run.apply(Command::ResolveIncident { incident_key });
}
