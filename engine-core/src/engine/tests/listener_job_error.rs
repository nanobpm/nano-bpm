//! A listener job cannot throw a BPMN error (#4839), as in Zeebe's
//! `JobThrowErrorProcessor`; an incident left by a release that accepted one
//! creates the listener's job again.

use super::adhoc_compensation::{activating, model, task, Run};
use super::*;

const HOSTS: [&str; 4] = ["task", "agent", "adhoc", "sub-process"];

fn listeners(event_type: &str) -> String {
    format!(
        r#"<zeebe:executionListeners><zeebe:executionListener eventType="{event_type}" type="first" /><zeebe:executionListener eventType="{event_type}" type="second" /></zeebe:executionListeners>"#
    )
}

/// `host` carries two listeners of `event_type`, and its work is one job `work`
/// (an agent's only turn, which activates no tool). A plain service task or
/// embedded sub-process replaces the ad-hoc container of the shared model.
fn definition(host: &str, event_type: &str) -> ProcessDefinition {
    let listeners = listeners(event_type);
    let element = match host {
        "agent" => {
            let agent = format!(
                r#"<bpmn:extensionElements><zeebe:taskDefinition type="work" />{listeners}</bpmn:extensionElements>"#
            );
            return model("p", &agent, &task("A", ""), "");
        }
        "adhoc" => {
            let adhoc = activating(r#"["work"]"#).replace(
                "</bpmn:extensionElements>",
                &format!("{listeners}</bpmn:extensionElements>"),
            );
            return model("p", &adhoc, &task("work", ""), "");
        }
        "task" => format!(
            r#"<bpmn:serviceTask id="host"><bpmn:extensionElements><zeebe:taskDefinition type="work" />{listeners}</bpmn:extensionElements></bpmn:serviceTask>"#
        ),
        "sub-process" => format!(
            r#"<bpmn:subProcess id="host"><bpmn:extensionElements>{listeners}</bpmn:extensionElements><bpmn:startEvent id="is" />{}<bpmn:endEvent id="ie" /><bpmn:sequenceFlow id="i1" sourceRef="is" targetRef="work" /><bpmn:sequenceFlow id="i2" sourceRef="work" targetRef="ie" /></bpmn:subProcess>"#,
            task("work", "")
        ),
        other => panic!("unknown host {other}"),
    };
    let xml = format!(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p" isExecutable="true">
          <bpmn:startEvent id="s" />{element}{}<bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="host" />
          <bpmn:sequenceFlow id="f2" sourceRef="host" targetRef="next" />
          <bpmn:sequenceFlow id="f3" sourceRef="next" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#,
        task("next", "")
    );
    crate::bpmn::parse_bpmn(&xml).unwrap().remove(0)
}

fn lock(run: &mut Run, job_type: &str) -> Key {
    let jobs = run.engine.activate_jobs(job_type, "w", 1, 60_000, 0);
    assert_eq!(jobs.len(), 1, "one activatable {job_type} job");
    jobs[0].key
}

fn throw(job_key: Key) -> Command {
    Command::throw_job_error(job_key, "BOOM", "boom")
}

/// Starts `host` and works up to its second listener of `event_type`.
fn at_second_listener(host: &str, event_type: &str) -> Run {
    let mut run = Run::start(definition(host, event_type));
    if event_type == "end" {
        run.complete("work");
    }
    run.complete("first");
    run
}

/// From the second listener's open job to the end of the instance: the host's
/// work runs exactly once and no listener is skipped or repeated.
fn finish(run: &mut Run, host: &str, event_type: &str) {
    assert!(run.open("first").is_empty(), "{host} {event_type}");
    assert!(run.open("work").is_empty(), "{host} {event_type}");
    assert!(run.open("next").is_empty(), "{host} {event_type}");
    run.complete("second");
    if event_type == "start" {
        run.complete("work");
    }
    assert!(run.open("work").is_empty(), "{host} {event_type}");
    run.complete("next");
    assert!(run.done(), "{host} {event_type}");
}

fn only_incident(run: &Run) -> Key {
    let open: Vec<_> = run
        .engine
        .state()
        .incidents
        .values()
        .filter(|i| i.state == crate::state::IncidentState::Active)
        .collect();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].kind, crate::state::IncidentKind::UnhandledError);
    open[0].key
}

#[test]
fn an_execution_listener_job_cannot_throw_a_bpmn_error() {
    for host in HOSTS {
        for event_type in ["start", "end"] {
            let mut run = at_second_listener(host, event_type);
            let job = lock(&mut run, "second");
            let before = run.engine.state().clone();
            let error = run.engine.apply_command(throw(job)).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!(
                    "Cannot throw BPMN error from EXECUTION_LISTENER job with key '{job}', type 'second' and processInstanceKey '{}'",
                    run.inst
                )
            );
            assert_eq!(
                error.problem_kind(),
                crate::problem::ProblemKind::InvalidState
            );
            assert_eq!(
                run.engine.state().jobs.get(&job),
                before.jobs.get(&job),
                "the job keeps its lock and retries"
            );
            assert!(run.engine.state().incidents.is_empty());

            // The worker can still fail it, and it is activatable again.
            run.apply(Command::fail_job(job, 1, "retry"));
            finish(&mut run, host, event_type);
        }
    }
}

/// The error of a listener job is not matched against a catch either.
#[test]
fn a_boundary_event_does_not_catch_a_listener_job_error() {
    let mut run = Run::start(
        ProcessBuilder::new("p")
            .start_event("s")
            .service_task("work", "work")
            .error_boundary_event("caught", "work", "BOOM")
            .end_event("e")
            .connect("s", "work")
            .connect("work", "e")
            .connect("caught", "e")
            .with_listeners("work", vec![el(ListenerEventType::Start, "first")], vec![])
            .build()
            .unwrap(),
    );
    let job = lock(&mut run, "first");
    assert!(matches!(
        run.engine.apply_command(throw(job)),
        Err(EngineError::JobKindCannotThrowError { .. })
    ));
    run.apply(Command::complete_job(job));
    // The element's own job still throws.
    let job = lock(&mut run, "work");
    run.apply(throw(job));
    assert!(run.done());
}

#[test]
fn a_task_listener_job_cannot_throw_a_bpmn_error() {
    let mut run = Run::start(user_task_with_listeners(vec![tl(
        TaskListenerEventType::Creating,
        "first",
    )]));
    let job = lock(&mut run, "first");
    let error = run.engine.apply_command(throw(job)).unwrap_err();
    assert_eq!(
        error.to_string(),
        format!(
            "Cannot throw BPMN error from TASK_LISTENER job with key '{job}', type 'first' and processInstanceKey '{}'",
            run.inst
        )
    );
    run.apply(Command::complete_job(job));
    run.apply(Command::complete_user_task(only_user_task_key(&run.engine)));
    assert!(run.done());
}

/// An unactivated job keeps its own rejection, as Zeebe checks that first.
#[test]
fn the_job_preconditions_are_checked_first() {
    let mut run = at_second_listener("task", "start");
    let job = run.open("second")[0];
    assert!(matches!(
        run.engine.apply_command(throw(job)),
        Err(EngineError::JobNotActivated { .. })
    ));
}

/// A partition that has not activated the rules accepts the error like the
/// previous release and retries like it; once they are active, the incident it
/// left creates the listener's job again.
#[test]
fn a_stored_listener_error_incident_creates_the_listener_job_again() {
    for host in HOSTS {
        for event_type in ["start", "end"] {
            let mut run = at_second_listener(host, event_type);
            run.engine.set_listener_job_error_rejection(false);
            let job = lock(&mut run, "second");
            run.apply(throw(job));
            let incident = only_incident(&run);

            run.engine.set_listener_job_error_rejection(true);
            let events = run.apply(Command::resolve_incident(incident));
            assert!(
                events.iter().any(|e| matches!(
                    e,
                    Event::ExecutionListenerJobCreated {
                        listener_index: 1,
                        ..
                    }
                )),
                "{host} {event_type}: {events:?}"
            );
            assert!(!events.iter().any(|e| matches!(e, Event::JobCreated { .. })));
            finish(&mut run, host, event_type);
        }
    }
}

#[test]
fn an_inactive_partition_retries_like_the_previous_release() {
    let mut run = at_second_listener("task", "start");
    run.engine.set_listener_job_error_rejection(false);
    let job = lock(&mut run, "second");
    run.apply(throw(job));
    let incident = only_incident(&run);
    let events = run.apply(Command::resolve_incident(incident));
    assert!(events.iter().any(|e| matches!(e, Event::JobCreated { .. })));
}

/// The replicated activation latch switches the rules on by itself.
#[test]
fn the_activation_latch_enables_the_rejection() {
    let mut run = Run::start(definition("task", "start"));
    run.engine.set_listener_job_error_rejection(false);
    run.engine.set_capability_activation_envelope(vec![
        crate::LISTENER_JOB_ERROR_REJECTION_CAPABILITY.into(),
    ]);
    run.complete("first");
    let job = lock(&mut run, "second");
    assert!(matches!(
        run.engine.apply_command(throw(job)),
        Err(EngineError::JobKindCannotThrowError { .. })
    ));
}

#[test]
fn a_stored_task_listener_error_incident_creates_the_listener_job_again() {
    let mut run = Run::start(user_task_with_listeners(vec![
        tl(TaskListenerEventType::Completing, "first"),
        tl(TaskListenerEventType::Completing, "second"),
    ]));
    let user_task = only_user_task_key(&run.engine);
    run.apply(Command::complete_user_task(user_task));
    run.complete("first");
    run.engine.set_listener_job_error_rejection(false);
    let job = lock(&mut run, "second");
    run.apply(throw(job));
    let incident = only_incident(&run);

    run.engine.set_listener_job_error_rejection(true);
    let events = run.apply(Command::resolve_incident(incident));
    assert!(!events.iter().any(|e| matches!(e, Event::JobCreated { .. })));
    assert!(run.open("first").is_empty());
    run.complete("second");
    assert!(run.done());
}

/// An error of the element's own job is retried as before.
#[test]
fn an_element_job_error_incident_creates_the_element_job_again() {
    let mut run = at_second_listener("task", "start");
    run.complete("second");
    let job = lock(&mut run, "work");
    run.apply(throw(job));
    let incident = only_incident(&run);
    run.apply(Command::resolve_incident(incident));
    run.complete("work");
    run.complete("next");
    assert!(run.done());
}
