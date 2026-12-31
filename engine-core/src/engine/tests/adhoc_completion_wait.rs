//! #4779: a tool activated while a container's completion is pending (its
//! `end` listeners are open, or the completion is parked on an incident). The
//! container waits for it, and leaves no job of its own behind. These
//! containers take no part in compensation; `adhoc_compensation.rs` covers the
//! ones that do.
use super::adhoc_compensation::{
    activate_tool, activating, adhoc_key, compensable_task, model, task, Run,
};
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
        let mut run = start(&agent(AUDIT));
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

/// Before the partition activates the wait, a snapshot must hold what the
/// previous release's would: that release reads the mark from it, and records
/// it only for a container that takes part in compensation.
#[test]
fn the_completing_mark_keeps_its_previous_meaning_until_activation() {
    let compensable = compensable_task("A") + &task("B", "");
    for (inner, marked) in [(task("A", "") + &task("B", ""), false), (compensable, true)] {
        let mut run = Run::start(model("p", &starting_a(AUDIT), &inner, ""));
        run.engine.set_adhoc_completion_waits(false);
        run.complete("A");
        assert_eq!(completing(&run), marked);
        activate_tool(&mut run, "host", "B");
        assert_eq!(completing(&run), marked);
    }
}

/// The agent ended its loop before the partition activated the wait, so no
/// mark says so. Its open listener job does, whether the instance stayed
/// resident or was cold-spilled across the activation.
#[test]
fn an_agent_completing_across_the_activation_is_not_restarted() {
    let run_late_tool = |spilled: bool, listener_first: bool| {
        let mut run = start(&agent(AUDIT));
        run.engine.set_adhoc_completion_waits(false);
        run.complete("agent");
        let cold = spilled.then(|| run.engine.snapshot_instance(run.inst).unwrap());
        run.engine.set_capability_activation_envelope(vec![
            crate::ADHOC_COMPLETION_WAIT_CAPABILITY.into(),
        ]);
        // Any entry applies the activation.
        run.engine
            .apply_command(Command::create_instance("p"))
            .unwrap();
        if let Some(cold) = cold {
            run.engine.rehydrate_instance(cold);
        }
        let mut events = Vec::new();
        let ad_hoc_instance_key = adhoc_key(&run, "host");
        let activate = Command::ActivateAdHocActivities {
            ad_hoc_instance_key,
            activate_elements: vec![crate::AdHocActivateElement {
                element_id: "B".into(),
                variables: Default::default(),
            }],
            cancel_remaining: false,
        };
        events.extend(run.engine.apply_command(activate).unwrap());
        let order = if listener_first {
            ["audit", "B", "audit"].as_slice()
        } else {
            &["B", "audit"]
        };
        for job_type in order {
            let jobs = own_jobs(&run, job_type);
            assert_eq!(jobs.len(), 1, "exactly one open {job_type} job");
            run.engine.activate_jobs(*job_type, "w", 1, 60_000, 0);
            events.extend(
                run.engine
                    .apply_command(Command::complete_job(jobs[0]))
                    .unwrap(),
            );
            assert!(own_jobs(&run, "agent").is_empty(), "the loop ended");
        }
        assert_eq!(own_jobs(&run, "next").len(), 1);
        events
    };
    for listener_first in [true, false] {
        assert_eq!(
            run_late_tool(false, listener_first),
            run_late_tool(true, listener_first)
        );
    }
}

/// A migration that adds compensation must not turn bookkeeping a previous
/// release never wrote into a decision: the container is unmarked, as in that
/// release's snapshot, and after the activation its open listener job says the
/// loop ended. `Run::apply` compares every step with a replay of the log.
#[test]
fn a_migration_adding_compensation_carries_no_completing_mark() {
    let mut run = start(&agent(AUDIT));
    run.engine.set_adhoc_completion_waits(false);
    run.complete("agent");
    let compensating = task("A", "") + &compensable_task("B");
    migrate_host(&mut run, &agent(AUDIT), &compensating, &[]);
    assert!(!completing(&run), "a previous release records no mark");
    run.engine
        .set_capability_activation_envelope(vec![crate::ADHOC_COMPLETION_WAIT_CAPABILITY.into()]);
    activate_tool(&mut run, "host", "B");
    run.complete("B");
    assert!(run.open("agent").is_empty(), "the loop ended");
    run.complete("audit");
    run.complete("next");
    run.complete("undo-B");
    assert!(run.done());
}

/// A migration that removes compensation keeps the paths the container
/// recorded, and a previous release waits for them whatever the definition
/// says. So must this one, before and after the activation.
#[test]
fn a_migration_removing_compensation_still_waits_for_recorded_paths() {
    for activated in [false, true] {
        let compensating = task("A", "") + &compensable_task("B");
        let mut run = Run::start(model("p", &starting_a(AUDIT), &compensating, ""));
        run.engine.set_adhoc_completion_waits(false);
        run.complete("A");
        activate_tool(&mut run, "host", "B");
        let plain = task("A", "") + &task("B", "");
        migrate_host(&mut run, &starting_a(AUDIT), &plain, &["B"]);
        if activated {
            run.engine.set_capability_activation_envelope(vec![
                crate::ADHOC_COMPLETION_WAIT_CAPABILITY.into(),
            ]);
        }
        run.complete("audit");
        assert!(run.open("next").is_empty(), "B still runs ({activated})");
        run.complete("B");
        run.complete("audit");
        finish(run);
    }
}

/// The agent's completion is parked on a failing output mapping, before
/// anything recorded that it ended its loop.
#[test]
fn a_late_tool_does_not_restart_an_agent_whose_completion_an_incident_retried() {
    let mapping = r#"<zeebe:ioMapping><zeebe:output source="=assert(ok, ok != null)" target="x" /></zeebe:ioMapping>"#;
    let mut run = start(&agent(mapping));
    run.complete("agent");
    activate_tool(&mut run, "host", "B");
    set_root(&mut run, "ok", Value::Int(1));
    resolve_incident(&mut run);
    assert!(run.open("next").is_empty(), "B still runs");
    run.complete("B");
    assert!(run.open("agent").is_empty(), "the loop ended");
    finish(run);
}

/// A nested container whose completion its parent deferred waits for a tool
/// activated meanwhile, like any other.
#[test]
fn a_nested_container_retried_by_an_incident_waits_for_a_running_tool() {
    let inner = format!(
        r#"<bpmn:adHocSubProcess id="in">{}{}{}</bpmn:adHocSubProcess>"#,
        agent(""),
        task("A", ""),
        task("B", ""),
    );
    let host = r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["in"]' outputCollection="results" outputElement="=1" /></bpmn:extensionElements>"#;
    let mut run = Run::start(model("p", host, &inner, ""));
    let host_key = adhoc_key(&run, "host");
    let set_results = |run: &mut Run, value: Value| {
        run.apply(Command::SetVariables {
            scope_key: host_key,
            variables: vars(&[("results", value)]),
            local: true,
        });
    };
    set_results(&mut run, Value::Str("broken".into()));
    run.complete("agent");
    activate_tool(&mut run, "in", "B");
    set_results(&mut run, Value::List(Vec::new()));
    resolve_incident(&mut run);
    assert!(run.open("next").is_empty(), "B still runs");
    run.complete("B");
    assert!(run.open("agent").is_empty(), "the loop ended");
    finish(run);
}

fn agent(extra: &str) -> String {
    format!(
        r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" /><zeebe:adHoc />{extra}</bpmn:extensionElements>"#
    )
}

/// Migrates the instance to a new process with this container and tools,
/// mapping the container and `tools` onto themselves.
pub(super) fn migrate_host(run: &mut Run, host: &str, inner: &str, tools: &[&str]) {
    let target = run
        .apply(Command::DeployProcess(model("p2", host, inner, "")))
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .unwrap();
    let mappings = std::iter::once("host")
        .chain(tools.iter().copied())
        .map(|id| (id.into(), id.into()))
        .collect();
    run.apply(Command::migrate_instance(run.inst, target, mappings));
}

/// The open jobs of `job_type` in the run's own instance.
fn own_jobs(run: &Run, job_type: &str) -> Vec<Key> {
    run.engine
        .state()
        .jobs
        .values()
        .filter(|j| j.instance_key == run.inst && j.job_type == job_type && j.state.is_live())
        .map(|j| j.key)
        .collect()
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
