//! Interrupting timer boundaries run `canceling` task listeners (#3464),
//! gated by the replicated `boundary-canceling-listeners-v1` latch.
//!
//! Defect class pinned here: a behaviour change to the replicated event
//! output that is not behind a cluster capability (a mixed-version cluster
//! would diverge), and a boundary that tears down a resting user task (on
//! the task, or nested in a container scope) without running its
//! `canceling` listeners.
use super::*;
use crate::global_listeners::{
    GlobalListenerSource, GlobalTaskListener, GlobalTaskListenerEventType as G,
};

fn on_cancel_listener(engine: &mut Engine) -> Vec<Event> {
    engine
        .apply_command(Command::CreateGlobalTaskListener {
            listener: GlobalTaskListener {
                id: "c".to_string(),
                job_type: "on-cancel".to_string(),
                event_types: vec![G::Canceling],
                retries: 3,
                after_non_global: false,
                priority: 0,
                source: GlobalListenerSource::Api,
            },
            distributed: false,
        })
        .unwrap()
}

/// `s -> ut -> e`, interrupting timer `t` (5s) on `ut` leading to `te`.
fn user_task_def() -> ProcessDefinition {
    ProcessBuilder::new("p")
        .start_event("s")
        .user_task("ut")
        .timer_boundary_event("t", "ut", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "ut")
        .connect("ut", "e")
        .connect("t", "te")
        .build()
        .unwrap()
}

/// `s -> sub[ ss -> fork -> (a, b) -> join -> se ] -> e`, interrupting timer
/// `t` (5s) on `sub` leading to `te`: two resting user tasks in the scope.
fn sub_process_def() -> ProcessDefinition {
    ProcessBuilder::new("p")
        .start_event("s")
        .sub_process("sub", "ss")
        .start_event("ss")
        .contained_in("ss", "sub")
        .parallel_gateway("fork")
        .contained_in("fork", "sub")
        .user_task("a")
        .contained_in("a", "sub")
        .user_task("b")
        .contained_in("b", "sub")
        .parallel_gateway("join")
        .contained_in("join", "sub")
        .end_event("se")
        .contained_in("se", "sub")
        .timer_boundary_event("t", "sub", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "sub")
        .connect("ss", "fork")
        .connect("fork", "a")
        .connect("fork", "b")
        .connect("a", "join")
        .connect("b", "join")
        .connect("join", "se")
        .connect("sub", "e")
        .connect("t", "te")
        .build()
        .unwrap()
}

/// `s -> ut (parallel MI over items) -> e`, interrupting timer `t` (5s) on
/// the MI body leading to `te`.
fn multi_instance_def() -> ProcessDefinition {
    ProcessBuilder::new("p")
        .start_event("s")
        .user_task("ut")
        .with_multi_instance(
            "ut",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .timer_boundary_event("t", "ut", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "ut")
        .connect("ut", "e")
        .connect("t", "te")
        .build()
        .unwrap()
}

fn engine_with(def: ProcessDefinition, envelope: bool) -> (Engine, Vec<Event>) {
    let mut engine = Engine::new();
    engine.set_boundary_canceling_listeners(envelope);
    let mut journal = engine.apply_command(Command::DeployProcess(def)).unwrap();
    journal.extend(on_cancel_listener(&mut engine));
    (engine, journal)
}

fn start(engine: &mut Engine, journal: &mut Vec<Event>) -> Key {
    let vars = vars(&[(
        "items",
        Value::List(vec![Value::Int(1), Value::Int(2)]),
    )]);
    let created = engine
        .apply_command_at(Command::create_instance_with("p", vars), 0)
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    journal.extend(created);
    key
}

fn latches(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::BoundaryCancelingListenersActivated { .. }))
        .count()
}

fn listener_jobs(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::TaskListenerJobCreated { .. }))
        .count()
}

fn user_task_states(engine: &Engine, instance_key: Key) -> Vec<crate::state::UserTaskState> {
    engine
        .state()
        .user_tasks
        .values()
        .filter(|t| t.instance_key == instance_key)
        .map(|t| t.state)
        .collect()
}

fn completed_via(engine: &Engine, instance_key: Key) -> bool {
    engine.is_completed(instance_key)
}

/// A mixed-version cluster (envelope `false`) keeps the synchronous
/// interruption: no listener job, no latch, byte-identical to before.
#[test]
fn mixed_version_envelope_interrupts_synchronously() {
    for def in [user_task_def(), sub_process_def(), multi_instance_def()] {
        let (mut engine, mut journal) = engine_with(def, false);
        let inst = start(&mut engine, &mut journal);
        let fired = engine.trigger_timers(10_000);
        assert_eq!(listener_jobs(&fired), 0, "{fired:?}");
        assert_eq!(latches(&fired), 0);
        assert!(!engine.boundary_canceling_listeners_required());
        assert!(user_task_states(&engine, inst)
            .iter()
            .all(|s| *s == crate::state::UserTaskState::Canceled));
        assert!(completed_via(&engine, inst));
    }
}

/// Drives a deferral over `expected_chains` resting tasks: every chain
/// starts, the element stays until the LAST chain drains, then the boundary
/// flow completes the instance.
fn assert_deferred(def: ProcessDefinition, expected_chains: usize) {
    let (mut engine, mut journal) = engine_with(def, true);
    let inst = start(&mut engine, &mut journal);
    let fired = engine.trigger_timers(10_000);
    assert_eq!(listener_jobs(&fired), expected_chains, "{fired:?}");
    assert_eq!(latches(&fired), 1, "first deferral records the latch");
    assert!(engine.boundary_canceling_listeners_required());
    for i in 0..expected_chains {
        assert!(!completed_via(&engine, inst), "boundary waits on chain {i}");
        assert!(user_task_states(&engine, inst)
            .contains(&crate::state::UserTaskState::Created));
        // One job at a time: the shared helper locks every activatable job.
        let job = engine
            .activate_jobs("on-cancel", "test-worker", 1, 60_000, 0)
            .into_iter()
            .next()
            .expect("canceling listener job");
        engine
            .apply_command(Command::complete_job(job.key))
            .unwrap();
    }
    assert!(user_task_states(&engine, inst)
        .iter()
        .all(|s| *s == crate::state::UserTaskState::Canceled));
    assert!(completed_via(&engine, inst), "boundary flow taken");
}

#[test]
fn boundary_on_a_user_task_runs_its_canceling_chain() {
    assert_deferred(user_task_def(), 1);
}

#[test]
fn boundary_on_a_sub_process_runs_every_nested_canceling_chain() {
    assert_deferred(sub_process_def(), 2);
}

#[test]
fn boundary_on_a_multi_instance_body_runs_every_child_canceling_chain() {
    assert_deferred(multi_instance_def(), 2);
}

/// The latch is recorded once, is one-way (a later disabled envelope keeps
/// the new behaviour) and is restored by both journal replay and snapshot.
#[test]
fn latch_is_one_way_and_restored_by_replay_and_snapshot() {
    let (mut engine, mut journal) = engine_with(user_task_def(), true);
    start(&mut engine, &mut journal);
    let fired = engine.trigger_timers(10_000);
    assert_eq!(latches(&fired), 1);
    journal.extend(fired);
    let replayed = Engine::replay(journal.clone());
    assert!(replayed.boundary_canceling_listeners_required());
    let restored = Engine::from_snapshot(engine.snapshot());
    assert!(restored.boundary_canceling_listeners_required());

    engine.set_boundary_canceling_listeners(false);
    let mut more = Vec::new();
    let second = start(&mut engine, &mut more);
    let fired = engine.trigger_timers(20_000);
    assert_eq!(latches(&fired), 0, "recorded once");
    assert_eq!(listener_jobs(&fired), 1, "latched: a disabled envelope is ignored");
    assert!(!completed_via(&engine, second));
}

/// No applicable `canceling` listener: the boundary interrupts synchronously
/// and records no latch, even under an enabling envelope.
#[test]
fn no_canceling_listener_records_no_latch() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(sub_process_def()))
        .unwrap();
    let mut journal = Vec::new();
    let inst = start(&mut engine, &mut journal);
    let fired = engine.trigger_timers(10_000);
    assert_eq!(latches(&fired), 0);
    assert!(!engine.boundary_canceling_listeners_required());
    assert!(completed_via(&engine, inst));
}
