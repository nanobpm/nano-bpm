//! #4853: an ad-hoc container that completes by cancelling its remaining
//! instances runs its `end` listeners, as in Zeebe, whichever way the
//! cancellation is triggered. `Run::apply` compares every step with a replay.
use super::adhoc_compensation::{activate_tool, adhoc_key, compensable_task, model, task, Run};
use super::*;

const LISTENERS: &str = r#"<zeebe:executionListeners><zeebe:executionListener eventType="end" type="first" /><zeebe:executionListener eventType="end" type="second" /></zeebe:executionListeners>"#;

fn agent() -> String {
    format!(
        r#"<bpmn:extensionElements><zeebe:taskDefinition type="agent" />{LISTENERS}</bpmn:extensionElements>"#
    )
}

/// A declarative container starting `tools`, complete once any of them ends.
fn conditional(tools: &str) -> String {
    format!(
        r#"<bpmn:extensionElements><zeebe:adHoc activeElementsCollection='={tools}' outputCollection="results" outputElement="=1" />{LISTENERS}</bpmn:extensionElements><bpmn:completionCondition>=true</bpmn:completionCondition>"#
    )
}

fn start(host: &str) -> Run {
    Run::start(model("p", host, &(task("A", "") + &task("B", "")), ""))
}

fn fulfil(run: &mut Run) -> Vec<Event> {
    let job = run.open("agent")[0];
    run.engine.activate_jobs("agent", "w", 1, 60_000, 0);
    run.apply(Command::complete_job_with_result(
        job,
        Default::default(),
        crate::model::AdHocJobResult {
            completion_condition_fulfilled: true,
            ..Default::default()
        },
    ))
}

fn cancel_remaining(run: &mut Run) -> Vec<Event> {
    let ad_hoc_instance_key = adhoc_key(run, "host");
    run.apply(Command::ActivateAdHocActivities {
        ad_hoc_instance_key,
        activate_elements: vec![],
        cancel_remaining: true,
    })
}

fn live_jobs(run: &Run) -> Vec<String> {
    let jobs = run.engine.state().jobs.values();
    jobs.filter(|j| j.state.is_live())
        .map(|j| j.job_type.to_string())
        .collect()
}

/// Only the first listener's job is left; both run, then the process goes on.
fn finish(mut run: Run) {
    assert_eq!(live_jobs(&run), ["first"]);
    run.complete("first");
    assert_eq!(live_jobs(&run), ["second"]);
    let events = run.complete("second");
    let closed: Vec<bool> = events
        .iter()
        .filter_map(|e| match e {
            Event::AdHocCompleted { cancelled, .. } => Some(*cancelled),
            _ => None,
        })
        .collect();
    assert_eq!(closed, [true], "still reported as a cancellation");
    run.complete("next");
    assert!(run.done());
    assert!(live_jobs(&run).is_empty());
}

/// The issue's case: the agent reports the completion condition as fulfilled.
#[test]
fn an_agent_that_fulfils_the_condition_runs_the_end_listeners() {
    let mut run = start(&agent());
    let events = fulfil(&mut run);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::AdHocCompleted { .. })),
        "the container waits for its listeners: {events:?}"
    );
    finish(run);
}

/// A tool still running is cancelled before the first listener starts.
#[test]
fn the_remaining_tools_are_cancelled_before_the_listeners() {
    let mut run = start(&conditional(r#"["A","B"]"#));
    let events = run.complete("A");
    let cancelled = events
        .iter()
        .position(|e| matches!(e, Event::JobCanceled { .. }));
    let listening = events
        .iter()
        .position(|e| matches!(e, Event::ExecutionListenerJobCreated { .. }));
    assert!(cancelled.is_some() && cancelled < listening, "{events:?}");
    finish(run);
}

/// A cancel request over the API cancels the open agent job as well.
#[test]
fn a_cancel_request_runs_the_end_listeners() {
    let mut run = start(&agent());
    cancel_remaining(&mut run);
    finish(run);
}

/// A second cancel request finds nothing to cancel: the open listener job stays.
#[test]
fn a_second_cancel_request_keeps_the_open_listener() {
    let mut run = start(&agent());
    cancel_remaining(&mut run);
    let open = run.open("first");
    cancel_remaining(&mut run);
    assert_eq!(run.open("first"), open);
    finish(run);
}

/// The cancellation survives a snapshot-like replay of the parked container.
#[test]
fn a_restart_while_the_listeners_run_keeps_the_cancellation() {
    let mut run = start(&agent());
    cancel_remaining(&mut run);
    run.engine = Engine::replay(run.log.clone());
    finish(run);
}

/// A container that takes part in compensation behaves the same.
#[test]
fn a_compensable_container_runs_the_end_listeners() {
    let mut run = Run::start(model(
        "p",
        &conditional(r#"["A","B"]"#),
        &(compensable_task("A") + &task("B", "")),
        "",
    ));
    run.complete("A");
    assert_eq!(live_jobs(&run), ["first"]);
    run.complete("first");
    let events = run.complete("second");
    assert!(events.iter().any(|e| matches!(
        e,
        Event::AdHocCompleted {
            cancelled: true,
            ..
        }
    )));
    assert_eq!(run.open("next").len(), 1);
}

/// Cancelling the process instance does not run them.
#[test]
fn cancelling_the_instance_skips_the_listeners() {
    let mut run = start(&agent());
    cancel_remaining(&mut run);
    let inst = run.inst;
    run.apply(Command::cancel_instance(inst));
    assert!(live_jobs(&run).is_empty());
}

/// Until the partition activated the capability, the container completes at
/// once like the previous release.
#[test]
fn a_replicated_partition_skips_them_until_the_latch() {
    for latched in [false, true] {
        let mut run = start(&agent());
        run.engine.set_adhoc_cancelled_end_listeners(false);
        if latched {
            run.engine
                .state
                .activated_capabilities
                .insert(crate::ADHOC_CANCELLED_END_LISTENERS_CAPABILITY.into());
        }
        let events = fulfil(&mut run);
        let completed = events.iter().any(|e| {
            matches!(
                e,
                Event::AdHocCompleted {
                    cancelled: true,
                    ..
                }
            )
        });
        assert_eq!(completed, !latched, "{events:?}");
        assert_eq!(run.open("first").len(), usize::from(latched));
    }
}

/// A tool activated while the listeners run holds the container open. Once it
/// ends, or another request cancels it, the listeners start again.
#[test]
fn a_tool_activated_while_the_listeners_run_restarts_them() {
    for cancel_again in [false, true] {
        let mut run = start(&agent());
        cancel_remaining(&mut run);
        activate_tool(&mut run, "host", "A");
        if cancel_again {
            cancel_remaining(&mut run);
        } else {
            run.complete("A");
        }
        finish(run);
    }
}

/// A path the cancellation cuts short is not compensated after the listeners
/// ran, although one of its tools completed: the same as without a listener.
#[test]
fn a_path_cut_short_stays_uncompensated() {
    let inner = compensable_task("A")
        + &task("B", "")
        + r#"<bpmn:sequenceFlow id="i1" sourceRef="A" targetRef="B" />"#;
    for listening in [false, true] {
        let host = if listening {
            agent()
        } else {
            agent().replace(LISTENERS, "")
        };
        let mut run = Run::start(model("p", &host, &inner, ""));
        activate_tool(&mut run, "host", "A");
        run.complete("A");
        assert_eq!(run.open("B").len(), 1);
        cancel_remaining(&mut run);
        if listening {
            run.complete("first");
            run.complete("second");
        }
        run.complete("next");
        assert!(run.open("undo-A").is_empty(), "{listening}");
        assert!(run.done(), "{listening}");
    }
}

/// A tool holds the container open past its listeners, and a migration removes
/// them: the container then completes at once, still as a cancellation.
#[test]
fn a_migration_that_removes_the_listeners_keeps_the_cancellation() {
    let mut run = start(&agent());
    cancel_remaining(&mut run);
    activate_tool(&mut run, "host", "A");
    run.complete("first");
    run.complete("second");
    assert_eq!(live_jobs(&run), ["A"], "the tool holds the container open");

    let unlistened = agent().replace(LISTENERS, "");
    let target = model("q", &unlistened, &(task("A", "") + &task("B", "")), "");
    let target = run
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
    let ids = ["host", "A"].map(|id| (id.to_string(), id.to_string()));
    run.apply(Command::migrate_instance(run.inst, target, ids.into()));

    let events = run.complete("A");
    let closed: Vec<bool> = events
        .iter()
        .filter_map(|e| match e {
            Event::AdHocCompleted { cancelled, .. } => Some(*cancelled),
            _ => None,
        })
        .collect();
    assert_eq!(closed, [true], "{events:?}");
    run.complete("next");
    assert!(run.done());
}
