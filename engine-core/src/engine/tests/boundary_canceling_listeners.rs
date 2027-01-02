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
            revision: 0,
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
    let vars = vars(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]);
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
        assert!(user_task_states(&engine, inst).contains(&crate::state::UserTaskState::Created));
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
    assert_eq!(
        listener_jobs(&fired),
        1,
        "latched: a disabled envelope is ignored"
    );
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

/// [`sub_process_def`] plus an interrupting timer `ta` (8s) on the nested
/// task `a`, leading to `tae` inside the sub-process.
fn nested_timeout_def() -> ProcessDefinition {
    nested_timeout_def_at(8_000)
}

/// [`nested_timeout_def`] with the nested timer `ta` due after `ta_ms`.
fn nested_timeout_def_at(ta_ms: u64) -> ProcessDefinition {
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
        .timer_boundary_event("ta", "a", ta_ms)
        .contained_in("ta", "sub")
        .end_event("tae")
        .contained_in("tae", "sub")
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
        .connect("ta", "tae")
        .connect("sub", "e")
        .connect("t", "te")
        .build()
        .unwrap()
}

/// Review of #3464: an outer timeout defers behind the nested tasks'
/// `canceling` chains; a nested task's own timeout coming due meanwhile
/// (in a later trigger, or in the same one) must not interrupt that task
/// synchronously and drop the outer deferral. The outer boundary still
/// takes its flow once the last chain drains.
#[test]
fn nested_timeout_during_deferral_does_not_strand_the_outer_boundary() {
    for split in [true, false] {
        let (mut engine, mut journal) = engine_with(nested_timeout_def(), true);
        let inst = start(&mut engine, &mut journal);
        let mut fired = if split {
            let first = engine.trigger_timers(6_000);
            assert_eq!(listener_jobs(&first), 2, "{first:?}");
            first
        } else {
            Vec::new()
        };
        fired.extend(engine.trigger_timers(10_000));
        assert_eq!(listener_jobs(&fired), 2, "split={split}: {fired:?}");
        assert!(
            !fired.iter().any(|e| matches!(
                e,
                Event::ElementActivated { element_id, .. } if element_id == "ta"
            )),
            "split={split}: the nested timeout must not fire: {fired:?}"
        );
        for _ in 0..2 {
            assert!(!completed_via(&engine, inst), "split={split}");
            let job = engine
                .activate_jobs("on-cancel", "test-worker", 1, 60_000, 0)
                .into_iter()
                .next()
                .expect("canceling listener job");
            engine
                .apply_command(Command::complete_job(job.key))
                .unwrap();
        }
        assert!(
            completed_via(&engine, inst),
            "split={split}: outer flow taken"
        );
    }
}

/// [`user_task_def`] with the task and its boundary renamed (`ut2`, `t2`).
fn renamed_user_task_def() -> ProcessDefinition {
    ProcessBuilder::new("p")
        .start_event("s")
        .user_task("ut2")
        .timer_boundary_event("t2", "ut2", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "ut2")
        .connect("ut2", "e")
        .connect("t2", "te")
        .build()
        .unwrap()
}

fn deploy_key(engine: &mut Engine, def: ProcessDefinition) -> Key {
    engine
        .apply_command(Command::DeployProcess(def))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .expect("deployed")
}

fn deferred_task(engine: &Engine, inst: Key) -> crate::state::BoundaryInterruptDeferral {
    engine
        .state()
        .user_tasks
        .values()
        .filter(|t| t.instance_key == inst)
        .find_map(|t| t.pending.as_ref()?.interrupting_boundary.clone())
        .expect("a deferred boundary")
}

/// Review of #3464: migrating an instance while its boundary is deferred
/// re-points the saved boundary and element ids, so the last chain's drain
/// takes the renamed boundary's flow on the target definition (and the
/// journal replays to the same state).
#[test]
fn migration_during_deferral_remaps_the_saved_boundary() {
    let (mut engine, mut journal) = engine_with(user_task_def(), true);
    let inst = start(&mut engine, &mut journal);
    journal.extend(engine.trigger_timers(10_000));
    let target = deploy_key(&mut engine, renamed_user_task_def());
    engine
        .apply_command(Command::MigrateInstance {
            instance_key: inst,
            target_process_definition_key: target,
            mapping_instructions: vec![
                ("ut".to_string(), "ut2".to_string()),
                ("t".to_string(), "t2".to_string()),
            ],
        })
        .unwrap();
    let deferral = deferred_task(&engine, inst);
    assert_eq!(deferral.element_id, "ut2");
    assert_eq!(deferral.boundary_element_id, "t2");
    let job = engine
        .activate_jobs("on-cancel", "test-worker", 1, 60_000, 0)
        .into_iter()
        .next()
        .expect("canceling listener job");
    let done = engine
        .apply_command(Command::complete_job(job.key))
        .unwrap();
    assert!(
        done.iter().any(|e| matches!(
            e,
            Event::ElementActivated { element_id, .. } if element_id == "t2"
        )),
        "{done:?}"
    );
    assert!(completed_via(&engine, inst), "the renamed boundary's flow");
}

/// A migration whose mapping leaves the deferred boundary detached from the
/// interrupted element's target is refused with no state change.
#[test]
fn migration_detaching_the_deferred_boundary_is_refused() {
    let (mut engine, mut journal) = engine_with(user_task_def(), true);
    let inst = start(&mut engine, &mut journal);
    journal.extend(engine.trigger_timers(10_000));
    let target = deploy_key(&mut engine, renamed_user_task_def());
    let err = engine
        .apply_command(Command::MigrateInstance {
            instance_key: inst,
            target_process_definition_key: target,
            mapping_instructions: vec![("ut".to_string(), "ut2".to_string())],
        })
        .unwrap_err();
    assert!(
        matches!(
            &err,
            EngineError::MigrationCatchEventDetached { catch_event_id, .. } if catch_event_id == "t"
        ),
        "{err:?}"
    );
    let deferral = deferred_task(&engine, inst);
    assert_eq!(deferral.element_id, "ut");
    assert_eq!(deferral.boundary_element_id, "t");
}

/// The first deferral records the latch, which fences the snapshot format:
/// a pre-#3464 reader refuses the snapshot instead of dropping the latch and
/// the deferred boundary. The global listener this fixture registers is a
/// revisioned configuration write (#3606), whose newer fence dominates every
/// latch; the boundary latch's own format is read with that fence cleared.
#[test]
fn latch_selects_the_current_snapshot_format() {
    let boundary_format = |engine: &Engine| {
        let mut state = engine.state().clone();
        state.cluster_variables.revision = 0;
        state.global_task_listeners.revision = 0;
        state.snapshot_format_version()
    };
    let (mut engine, mut journal) = engine_with(user_task_def(), true);
    start(&mut engine, &mut journal);
    assert!(
        boundary_format(&engine) <= crate::PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION
    );
    engine.trigger_timers(10_000);
    assert_eq!(
        boundary_format(&engine),
        crate::PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION
    );
    assert_eq!(
        engine.state().snapshot_format_version(),
        crate::PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION
    );
}

/// Activates every pending canceling listener job, keyed by its task element.
fn listener_jobs_by_element(engine: &mut Engine) -> BTreeMap<String, Key> {
    engine
        .activate_jobs("on-cancel", "test-worker", 10, 60_000, 0)
        .into_iter()
        .map(|j| (j.element_id, j.key))
        .collect()
}

fn complete(engine: &mut Engine, jobs: &BTreeMap<String, Key>, element_id: &str) -> Vec<Event> {
    engine
        .apply_command(Command::complete_job(jobs[element_id]))
        .unwrap()
}

fn element_instance_of(engine: &Engine, inst: Key, element_id: &str) -> Key {
    engine
        .state()
        .user_tasks
        .values()
        .find(|t| t.instance_key == inst && t.element_id == element_id)
        .map(|t| t.element_instance_key)
        .expect("user task")
}

/// Review of #3464: a nested task's timeout defers FIRST (its chain is
/// running) and the enclosing sub-process's timeout fires meanwhile. The
/// outer interruption must adopt the running nested chain rather than tear
/// it down when only its own newly started chains drain.
#[test]
fn outer_timeout_adopts_an_already_running_nested_chain() {
    let (mut engine, mut journal) = engine_with(nested_timeout_def_at(3_000), true);
    let inst = start(&mut engine, &mut journal);
    let inner = engine.trigger_timers(4_000);
    assert_eq!(listener_jobs(&inner), 1, "{inner:?}");
    let outer = engine.trigger_timers(6_000);
    assert_eq!(listener_jobs(&outer), 1, "only b starts a chain: {outer:?}");
    let a_eik = element_instance_of(&engine, inst, "a");
    let jobs = listener_jobs_by_element(&mut engine);
    // b's chain drains first: a's adopted chain still holds the sub-process.
    complete(&mut engine, &jobs, "b");
    assert!(!completed_via(&engine, inst), "a's chain still runs");
    assert!(
        engine
            .state()
            .user_tasks
            .values()
            .any(|t| t.element_instance_key == a_eik
                && t.state == crate::state::UserTaskState::Created),
        "a's canceling chain must not be torn down"
    );
    let done = complete(&mut engine, &jobs, "a");
    assert!(
        !done.iter().any(|e| matches!(
            e,
            Event::ElementActivated { element_id, .. } if element_id == "ta"
        )),
        "the outer boundary supersedes the inner one: {done:?}"
    );
    assert!(completed_via(&engine, inst), "outer flow taken");
}

/// Review of #3464: a migration that ADDS a timer boundary inside an element
/// whose interruption is deferred must not arm it: firing mid-chain it would
/// interrupt synchronously and discard the deferred resumption.
#[test]
fn migration_does_not_arm_a_new_trigger_under_a_deferral() {
    let (mut engine, mut journal) = engine_with(sub_process_def(), true);
    let inst = start(&mut engine, &mut journal);
    let fired = engine.trigger_timers(10_000);
    assert_eq!(listener_jobs(&fired), 2, "{fired:?}");
    let target = deploy_key(&mut engine, nested_timeout_def_at(1_000));
    engine
        .apply_command(Command::MigrateInstance {
            instance_key: inst,
            target_process_definition_key: target,
            mapping_instructions: vec![
                ("sub".to_string(), "sub".to_string()),
                ("a".to_string(), "a".to_string()),
                ("b".to_string(), "b".to_string()),
                ("t".to_string(), "t".to_string()),
            ],
        })
        .unwrap();
    let later = engine.trigger_timers(1_000_000);
    assert!(
        !later.iter().any(|e| matches!(
            e,
            Event::ElementActivated { element_id, .. } if element_id == "ta"
        )),
        "the added timeout must stay unarmed: {later:?}"
    );
    let jobs = listener_jobs_by_element(&mut engine);
    complete(&mut engine, &jobs, "a");
    assert!(!completed_via(&engine, inst));
    complete(&mut engine, &jobs, "b");
    assert!(completed_via(&engine, inst), "outer flow taken");
}

fn terminate(engine: &mut Engine, inst: Key, eik: Key) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::ModifyInstance {
        instance_key: inst,
        activate_instructions: vec![],
        terminate_instructions: vec![eik],
        terminate_element_ids: vec![],
        move_instructions: vec![],
    })
}

/// Review of #3464: terminating a task whose `canceling` chain a deferred
/// boundary waits on — without terminating the boundary's element — would
/// discard the resumption and strand the element. Refused atomically, before
/// and after another chain drained; terminating the element itself is fine.
#[test]
fn modification_cannot_discard_a_deferred_boundary_continuation() {
    let (mut engine, mut journal) = engine_with(sub_process_def(), true);
    let inst = start(&mut engine, &mut journal);
    engine.trigger_timers(10_000);
    let b_eik = element_instance_of(&engine, inst, "b");
    let err = terminate(&mut engine, inst, b_eik).unwrap_err();
    assert!(
        matches!(err, EngineError::ModificationInstructionInvalid { .. }),
        "{err:?}"
    );
    let jobs = listener_jobs_by_element(&mut engine);
    complete(&mut engine, &jobs, "a");
    let err = terminate(&mut engine, inst, b_eik).unwrap_err();
    assert!(
        matches!(err, EngineError::ModificationInstructionInvalid { .. }),
        "{err:?}"
    );
    assert_eq!(deferred_task(&engine, inst).element_id, "sub");
    let sub_eik = deferred_task(&engine, inst).element_instance_key;
    terminate(&mut engine, inst, sub_eik).unwrap();
}

/// `s -> sub[ ss -> a -> se, interrupting timer ESP `esp` (8s) ] -> e`,
/// interrupting timer `t` (5s) on `sub` leading to `te`.
fn nested_esp_def() -> ProcessDefinition {
    ProcessBuilder::new("p")
        .start_event("s")
        .sub_process("sub", "ss")
        .start_event("ss")
        .contained_in("ss", "sub")
        .user_task("a")
        .contained_in("a", "sub")
        .end_event("se")
        .contained_in("se", "sub")
        .event_sub_process(
            "esp",
            "esp_s",
            crate::model::EventSubProcessTrigger::Timer(crate::model::TimerDef {
                kind: crate::model::TimerDefKind::Duration,
                expr: "PT8S".into(),
            }),
            true,
        )
        .contained_in("esp", "sub")
        .start_event("esp_s")
        .contained_in("esp_s", "esp")
        .end_event("esp_e")
        .contained_in("esp_e", "esp")
        .timer_boundary_event("t", "sub", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "sub")
        .connect("ss", "a")
        .connect("a", "se")
        .connect("esp_s", "esp_e")
        .connect("sub", "e")
        .connect("t", "te")
        .build()
        .unwrap()
}

/// Review of #3464: an interrupting event sub-process trigger inside the
/// deferred scope must be disarmed with the boundaries, or its firing
/// cancels the running `canceling` chain and strands the outer boundary.
#[test]
fn nested_event_subprocess_during_deferral_does_not_strand_the_outer_boundary() {
    for split in [true, false] {
        let (mut engine, mut journal) = engine_with(nested_esp_def(), true);
        let inst = start(&mut engine, &mut journal);
        let mut fired = if split {
            engine.trigger_timers(6_000)
        } else {
            Vec::new()
        };
        fired.extend(engine.trigger_timers(10_000));
        assert_eq!(listener_jobs(&fired), 1, "split={split}: {fired:?}");
        assert!(
            !fired.iter().any(|e| matches!(
                e,
                Event::ElementActivated { element_id, .. } if element_id == "esp"
            )),
            "split={split}: the nested event sub-process must not fire: {fired:?}"
        );
        assert!(!completed_via(&engine, inst), "split={split}");
        let job = engine
            .activate_jobs("on-cancel", "test-worker", 1, 60_000, 0)
            .into_iter()
            .next()
            .expect("canceling listener job");
        engine
            .apply_command(Command::complete_job(job.key))
            .unwrap();
        assert!(
            completed_via(&engine, inst),
            "split={split}: outer flow taken"
        );
    }
}

/// `s -> sub[ ss -> fork -> (a, ic (8s) -> kill (terminate end)) ] -> e`,
/// interrupting timer `t` (5s) on `sub` leading to `te`.
fn nested_terminate_def() -> ProcessDefinition {
    ProcessBuilder::new("p")
        .start_event("s")
        .sub_process("sub", "ss")
        .start_event("ss")
        .contained_in("ss", "sub")
        .parallel_gateway("fork")
        .contained_in("fork", "sub")
        .user_task("a")
        .contained_in("a", "sub")
        .end_event("se")
        .contained_in("se", "sub")
        .timer_intermediate_catch_event("ic", 8_000)
        .contained_in("ic", "sub")
        .terminate_end_event("kill")
        .contained_in("kill", "sub")
        .timer_boundary_event("t", "sub", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "sub")
        .connect("ss", "fork")
        .connect("fork", "a")
        .connect("fork", "ic")
        .connect("a", "se")
        .connect("ic", "kill")
        .connect("sub", "e")
        .connect("t", "te")
        .build()
        .unwrap()
}

fn activated(events: &[Event], id: &str) -> bool {
    events
        .iter()
        .any(|e| matches!(e, Event::ElementActivated { element_id, .. } if element_id == id))
}

fn finish_single_chain(engine: &mut Engine) -> Vec<Event> {
    let job = engine
        .activate_jobs("on-cancel", "test-worker", 1, 60_000, 0)
        .into_iter()
        .next()
        .expect("canceling listener job");
    engine
        .apply_command(Command::complete_job(job.key))
        .unwrap()
}

/// Review of #3464: an intermediate-catch timer inside the deferred scope
/// must not advance into a terminate end, which would tear the running
/// `canceling` chain down and drop the boundary's flow (`te`).
#[test]
fn nested_terminate_end_during_deferral_does_not_lose_the_boundary_flow() {
    for split in [true, false] {
        let (mut engine, mut journal) = engine_with(nested_terminate_def(), true);
        let inst = start(&mut engine, &mut journal);
        let mut fired = if split {
            engine.trigger_timers(6_000)
        } else {
            Vec::new()
        };
        fired.extend(engine.trigger_timers(10_000));
        assert_eq!(listener_jobs(&fired), 1, "split={split}: {fired:?}");
        assert!(
            !activated(&fired, "kill"),
            "split={split}: the terminate end must not run: {fired:?}"
        );
        let done = finish_single_chain(&mut engine);
        assert!(
            activated(&done, "te"),
            "split={split}: boundary flow: {done:?}"
        );
        assert!(!activated(&done, "e"), "split={split}: {done:?}");
        assert!(completed_via(&engine, inst), "split={split}");
    }
}

/// Review of #3464: a modification may not activate an element (here a
/// terminate end) inside a deferred scope; the boundary still resumes.
#[test]
fn modification_cannot_activate_inside_a_deferred_scope() {
    let (mut engine, mut journal) = engine_with(nested_terminate_def(), true);
    let inst = start(&mut engine, &mut journal);
    engine.trigger_timers(6_000);
    let err = engine
        .apply_command(Command::ModifyInstance {
            instance_key: inst,
            activate_instructions: vec![crate::command::ActivateElementInstruction {
                element_id: "kill".to_string(),
                variables: BTreeMap::new(),
                ancestor_element_instance_key: None,
                variable_instructions: Vec::new(),
            }],
            terminate_instructions: vec![],
            terminate_element_ids: vec![],
            move_instructions: vec![],
        })
        .unwrap_err();
    assert!(
        matches!(err, EngineError::ModificationInstructionInvalid { .. }),
        "{err:?}"
    );
    let done = finish_single_chain(&mut engine);
    assert!(activated(&done, "te"), "boundary flow: {done:?}");
    assert!(completed_via(&engine, inst));
}

/// `s -> sub[ ss -> fork -> (a, inner[ is -> f2 -> (b, svc) ]) ]`, error
/// boundary `eb` on `inner` (to `ie`), interrupting timer `t` (5s) on `sub`
/// leading to `te`. Two canceling chains (`a`, `b`) plus an ordinary job.
fn nested_error_def() -> ProcessDefinition {
    ProcessBuilder::new("p")
        .start_event("s")
        .sub_process("sub", "ss")
        .start_event("ss")
        .contained_in("ss", "sub")
        .parallel_gateway("fork")
        .contained_in("fork", "sub")
        .user_task("a")
        .contained_in("a", "sub")
        .sub_process("inner", "is")
        .contained_in("inner", "sub")
        .start_event("is")
        .contained_in("is", "inner")
        .parallel_gateway("f2")
        .contained_in("f2", "inner")
        .user_task("b")
        .contained_in("b", "inner")
        .service_task("svc", "work")
        .contained_in("svc", "inner")
        .error_boundary_event("eb", "inner", "E")
        .contained_in("eb", "sub")
        .end_event("ie")
        .contained_in("ie", "sub")
        .timer_boundary_event("t", "sub", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "sub")
        .connect("ss", "fork")
        .connect("fork", "a")
        .connect("fork", "inner")
        .connect("is", "f2")
        .connect("f2", "b")
        .connect("f2", "svc")
        .connect("eb", "ie")
        .connect("sub", "e")
        .connect("t", "te")
        .build()
        .unwrap()
}

/// Review of #3464: an ordinary job inside the deferred scope may not settle.
/// A thrown error caught by a nested boundary would tear down the nested
/// scope (and `b`'s chain) in the command handler, before any step guard; a
/// completion would advance frozen work. Both are rejected, and the outer
/// boundary still resumes once the canceling chains drain.
#[test]
fn ordinary_job_outcomes_during_deferral_are_rejected() {
    for throw in [true, false] {
        let (mut engine, mut journal) = engine_with(nested_error_def(), true);
        let inst = start(&mut engine, &mut journal);
        let work = engine
            .activate_jobs("work", "test-worker", 1, 60_000, 0)
            .into_iter()
            .next()
            .expect("service job")
            .key;
        let fired = engine.trigger_timers(6_000);
        assert_eq!(listener_jobs(&fired), 2, "{fired:?}");
        let jobs = listener_jobs_by_element(&mut engine);
        complete(&mut engine, &jobs, "a");
        let cmd = if throw {
            Command::throw_job_error(work, "E", "boom")
        } else {
            Command::complete_job(work)
        };
        let err = engine.apply_command(cmd).unwrap_err();
        assert!(
            matches!(err, EngineError::JobNotActive { .. }),
            "throw={throw}: {err:?}"
        );
        let done = complete(&mut engine, &jobs, "b");
        assert!(activated(&done, "te"), "throw={throw}: {done:?}");
        assert!(!activated(&done, "ie"), "throw={throw}: {done:?}");
        assert!(completed_via(&engine, inst), "throw={throw}");
    }
}

/// Review of #3464: a sibling ordinary job still `Created` when the boundary
/// defers must not be leased while the canceling chains run — a worker would
/// execute interrupted work whose completion is then rejected. The canceling
/// listener jobs themselves stay activatable.
#[test]
fn ordinary_job_in_deferred_scope_is_not_activatable() {
    let (mut engine, mut journal) = engine_with(nested_error_def(), true);
    let inst = start(&mut engine, &mut journal);
    let fired = engine.trigger_timers(6_000);
    assert_eq!(listener_jobs(&fired), 2, "{fired:?}");
    let leased = engine.activate_jobs("work", "test-worker", 10, 60_000, 6_000);
    assert!(leased.is_empty(), "{leased:?}");
    let jobs = listener_jobs_by_element(&mut engine);
    complete(&mut engine, &jobs, "a");
    let done = complete(&mut engine, &jobs, "b");
    assert!(activated(&done, "te"), "{done:?}");
    assert!(completed_via(&engine, inst));
}

/// Review of #3464: a canceling listener job may only *complete* during the
/// deferral. Throwing an error from it could be caught by a nested error
/// boundary and tear the scope down without advancing the chain, losing the
/// outer boundary's continuation, so it is rejected.
#[test]
fn canceling_listener_job_error_during_deferral_is_rejected() {
    let (mut engine, mut journal) = engine_with(nested_error_def(), true);
    let inst = start(&mut engine, &mut journal);
    let fired = engine.trigger_timers(6_000);
    assert_eq!(listener_jobs(&fired), 2, "{fired:?}");
    let jobs = listener_jobs_by_element(&mut engine);
    complete(&mut engine, &jobs, "a");
    let err = engine
        .apply_command(Command::throw_job_error(jobs["b"], "E", "boom"))
        .unwrap_err();
    assert!(matches!(err, EngineError::JobNotActive { .. }), "{err:?}");
    let done = complete(&mut engine, &jobs, "b");
    assert!(activated(&done, "te"), "{done:?}");
    assert!(!activated(&done, "ie"), "{done:?}");
    assert!(completed_via(&engine, inst));
}

/// Review of #3464: a canceling listener whose job-type expression fails
/// raises an incident; once the variable is fixed, resolving it must re-mint
/// the listener job despite the deferral freeze, and completing it resumes
/// the boundary.
#[test]
fn canceling_listener_expression_incident_recovers_during_deferral() {
    let def = ProcessBuilder::new("p")
        .start_event("s")
        .user_task("ut")
        .with_task_listeners(
            "ut",
            vec![crate::model::TaskListener {
                event_type: crate::model::TaskListenerEventType::Canceling,
                job_type: "=cancelType".to_string(),
                retries: None,
            }],
        )
        .timer_boundary_event("t", "ut", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "ut")
        .connect("ut", "e")
        .connect("t", "te")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.set_boundary_canceling_listeners(true);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command_at(Command::create_instance("p"), 0)
        .unwrap();
    let inst = created.iter().find_map(|e| e.instance_key()).unwrap();
    let fired = engine.trigger_timers(6_000);
    assert!(!activated(&fired, "te"), "{fired:?}");
    let incidents = engine.active_incidents();
    assert_eq!(incidents.len(), 1, "{incidents:?}");
    let incident_key = incidents[0].key;
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("cancelType".to_string(), Value::Str("ct".into()))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let jobs = engine.activate_jobs("ct", "test-worker", 10, 60_000, 0);
    assert_eq!(jobs.len(), 1, "the canceling listener job is re-minted");
    let done = engine
        .apply_command(Command::complete_job(jobs[0].key))
        .unwrap();
    assert!(activated(&done, "te"), "{done:?}");
    assert!(completed_via(&engine, inst));
}

/// `s -> sub[ ss -> fork -> (a, b) ]`, interrupting timer `t` (5s) on `sub`
/// leading to `te`. Only `a` carries a (task-local) canceling listener; `b`
/// is a plain user task, or (with `call`) a call activity of `child`.
fn one_listener_sub_def(call: bool) -> ProcessBuilder {
    if call {
        one_listener_sub_def_with(|b| b.call_activity("b", "child"))
    } else {
        one_listener_sub_def_with(|b| b.user_task("b"))
    }
}

/// [`one_listener_sub_def`] with the plain sibling `b` built by `add_b`.
fn one_listener_sub_def_with(add_b: fn(ProcessBuilder) -> ProcessBuilder) -> ProcessBuilder {
    let b = ProcessBuilder::new("p")
        .start_event("s")
        .sub_process("sub", "ss")
        .start_event("ss")
        .contained_in("ss", "sub")
        .parallel_gateway("fork")
        .contained_in("fork", "sub")
        .user_task("a")
        .with_task_listeners(
            "a",
            vec![crate::model::TaskListener {
                event_type: crate::model::TaskListenerEventType::Canceling,
                job_type: "on-cancel".to_string(),
                retries: None,
            }],
        )
        .contained_in("a", "sub");
    add_b(b)
        .contained_in("b", "sub")
        .end_event("be")
        .contained_in("be", "sub")
        .timer_boundary_event("t", "sub", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "sub")
        .connect("ss", "fork")
        .connect("fork", "a")
        .connect("fork", "b")
        .connect("b", "be")
        .connect("sub", "e")
        .connect("t", "te")
}

fn deploy_and_start(engine: &mut Engine, defs: Vec<ProcessDefinition>) -> Key {
    engine.set_boundary_canceling_listeners(true);
    for def in defs {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let created = engine
        .apply_command_at(Command::create_instance("p"), 0)
        .unwrap();
    created.iter().find_map(|e| e.instance_key()).unwrap()
}

fn finish_cancel_chain(engine: &mut Engine) -> Vec<Event> {
    let jobs = engine.activate_jobs("on-cancel", "test-worker", 10, 60_000, 0);
    assert_eq!(jobs.len(), 1, "{jobs:?}");
    engine
        .apply_command(Command::complete_job(jobs[0].key))
        .unwrap()
}

/// Review of #3464: a sibling user task WITHOUT a canceling listener sits in
/// the deferred scope with no pending transition. Completing, assigning,
/// unassigning or updating it must be rejected, or interrupted work would be
/// recorded as completed and propagate variables out of the frozen scope.
#[test]
fn sibling_user_task_commands_during_deferral_are_rejected() {
    let mut engine = Engine::new();
    let inst = deploy_and_start(
        &mut engine,
        vec![one_listener_sub_def(false).build().unwrap()],
    );
    let b = engine
        .state
        .user_tasks
        .values()
        .find(|t| t.element_id.as_str() == "b")
        .expect("task b")
        .key;
    let fired = engine.trigger_timers(6_000);
    assert!(!activated(&fired, "te"), "{fired:?}");
    let cmds = [
        Command::CompleteUserTask {
            user_task_key: b,
            variables: vars(&[("leak", Value::Int(1))]),
        },
        Command::AssignUserTask {
            user_task_key: b,
            assignee: "x".to_string(),
            allow_override: true,
        },
        Command::UnassignUserTask { user_task_key: b },
    ];
    for cmd in cmds {
        let err = engine.apply_command(cmd).unwrap_err();
        assert!(
            matches!(err, EngineError::UserTaskNotActive { .. }),
            "{err:?}"
        );
    }
    let done = finish_cancel_chain(&mut engine);
    assert!(activated(&done, "te"), "{done:?}");
    assert!(completed_via(&engine, inst));
    assert!(engine.variables(inst).get("leak").is_none());
}

/// Review of #3464: a called child that finishes while its call activity sits
/// in a deferred boundary's scope must not complete the call activity or
/// propagate child variables into the frozen subtree.
#[test]
fn child_completion_during_deferral_is_frozen() {
    let child = ProcessBuilder::new("child")
        .start_event("cs")
        .service_task("cw", "child-work")
        .end_event("ce")
        .connect("cs", "cw")
        .connect("cw", "ce")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    let inst = deploy_and_start(
        &mut engine,
        vec![child, one_listener_sub_def(true).build().unwrap()],
    );
    let fired = engine.trigger_timers(6_000);
    assert!(!activated(&fired, "te"), "{fired:?}");
    let work = engine.activate_jobs("child-work", "test-worker", 1, 60_000, 0);
    assert_eq!(work.len(), 1, "{work:?}");
    let events = engine
        .apply_command(Command::complete_job_with(
            work[0].key,
            vars(&[("leak", Value::Int(1))]),
        ))
        .unwrap();
    let leaked = events.iter().any(|e| {
        matches!(e, Event::VariablesUpdated { instance_key, .. } if *instance_key == inst)
            || matches!(e, Event::ElementCompleted { instance_key, element_id, .. }
                if *instance_key == inst && element_id.as_str() == "b")
    });
    assert!(!leaked, "{events:?}");
    let done = finish_cancel_chain(&mut engine);
    assert!(activated(&done, "te"), "{done:?}");
    assert!(!activated(&done, "be"), "{done:?}");
    assert!(completed_via(&engine, inst));
    assert!(engine.variables(inst).get("leak").is_none());
}

/// Review of #3464: an intermediate message catch left open in the deferred
/// scope must not consume a message (nor merge its payload into the process)
/// while canceling listeners run.
#[test]
fn message_catch_during_deferral_takes_nothing() {
    let mut engine = Engine::new();
    let inst = deploy_and_start(
        &mut engine,
        vec![one_listener_sub_def_with(|b| {
            b.message_intermediate_catch_event("b", "go", "=\"k\"")
        })
        .build()
        .unwrap()],
    );
    let fired = engine.trigger_timers(6_000);
    assert!(!activated(&fired, "te"), "{fired:?}");
    let events = engine
        .apply_command(Command::correlate_message_with(
            "go",
            "k",
            vars(&[("leak", Value::Int(1))]),
        ))
        .unwrap_or_default();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::MessageCorrelated { .. })),
        "{events:?}"
    );
    assert!(engine.variables(inst).get("leak").is_none());
    let done = finish_cancel_chain(&mut engine);
    assert!(activated(&done, "te"), "{done:?}");
    assert!(completed_via(&engine, inst));
    assert!(engine.variables(inst).get("leak").is_none());
}

/// Review of #3464: a signal broadcast must likewise skip an intermediate
/// signal catch frozen in a deferred scope.
#[test]
fn signal_catch_during_deferral_takes_nothing() {
    let mut engine = Engine::new();
    let inst = deploy_and_start(
        &mut engine,
        vec![
            one_listener_sub_def_with(|b| b.signal_intermediate_catch_event("b", "go"))
                .build()
                .unwrap(),
        ],
    );
    let fired = engine.trigger_timers(6_000);
    assert!(!activated(&fired, "te"), "{fired:?}");
    let events = engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "go".into(),
            variables: vars(&[("leak", Value::Int(1))]),
        })
        .unwrap();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::SignalCorrelated { .. })),
        "{events:?}"
    );
    assert!(engine.variables(inst).get("leak").is_none());
    let done = finish_cancel_chain(&mut engine);
    assert!(activated(&done, "te"), "{done:?}");
    assert!(completed_via(&engine, inst));
}

/// Review of #3464: a `creating` listener job settled under a lease BEFORE
/// its scope froze (the job is retained on the live task) keeps
/// its idempotent replay answer after the boundary defers, instead of turning
/// into `JobNotActive` at the deferral gate.
#[test]
fn settled_job_replay_during_deferral_stays_idempotent() {
    let mut engine = Engine::new();
    let inst = deploy_and_start(
        &mut engine,
        vec![one_listener_sub_def_with(|b| {
            b.user_task("b").with_task_listeners(
                "b",
                vec![crate::model::TaskListener {
                    event_type: crate::model::TaskListenerEventType::Creating,
                    job_type: "work".to_string(),
                    retries: None,
                }],
            )
        })
        .build()
        .unwrap()],
    );
    let activation = engine
        .apply_command_at(
            Command::activate_jobs_with_options(
                "work",
                "w1",
                1,
                60_000,
                0,
                crate::JobActivationOptions {
                    fetch_variables: Vec::new(),
                    with_lease: true,
                },
            ),
            0,
        )
        .unwrap();
    let (job_key, token) = activation
        .iter()
        .find_map(|e| match e {
            Event::JobActivated {
                job_key,
                lease_token: Some(t),
                ..
            } => Some((*job_key, t.clone())),
            _ => None,
        })
        .expect("leased job");
    let settle = || Command::CompleteJob {
        job_key,
        attribution: None,
        lease_token: Some(token.clone()),
        variables: BTreeMap::new(),
        adhoc_result: None,
        task_listener_result: None,
        business_id: None,
    };
    engine.apply_command(settle()).unwrap();
    let fired = engine.trigger_timers(6_000);
    assert!(!activated(&fired, "te"), "{fired:?}");
    assert_eq!(
        engine.apply_command(settle()).unwrap(),
        Vec::<Event>::new(),
        "a retried settlement is an idempotent success"
    );
    let done = finish_cancel_chain(&mut engine);
    assert!(activated(&done, "te"), "{done:?}");
    assert!(completed_via(&engine, inst));
}

/// Review of #3464: resolving a nested sub-process's output-mapping incident
/// while the outer boundary waits on a sibling's `canceling` chain must not
/// let the drain sweep complete that frozen sub-process or propagate its
/// outputs.
#[test]
fn nested_output_incident_resolution_during_deferral_is_frozen() {
    let def = one_listener_sub_def_with(|b| {
        b.sub_process("b", "bs")
            .start_event("bs")
            .contained_in("bs", "b")
            .service_task("bw", "inner-work")
            .contained_in("bw", "b")
            .end_event("bse")
            .contained_in("bse", "b")
            .connect("bs", "bw")
            .connect("bw", "bse")
            .with_io(
                "b",
                crate::model::IoMapping {
                    inputs: Vec::new(),
                    outputs: vec![crate::model::Mapping {
                        source: "=assert(bad, bad instance of number) + 1".to_string(),
                        target: "exported".to_string(),
                    }],
                },
            )
    })
    .build()
    .unwrap();
    let mut engine = Engine::new();
    engine.set_boundary_canceling_listeners(true);
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = engine
        .apply_command_at(
            Command::create_instance_with("p", vars(&[("bad", Value::Str("oops".into()))])),
            0,
        )
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let work = engine.activate_jobs("inner-work", "test-worker", 1, 60_000, 0);
    assert_eq!(work.len(), 1, "{work:?}");
    engine
        .apply_command(Command::complete_job(work[0].key))
        .unwrap();
    let incident: Vec<Key> = engine.active_incidents().iter().map(|i| i.key).collect();
    assert_eq!(incident.len(), 1, "{incident:?}");
    let fired = engine.trigger_timers(6_000);
    assert!(!activated(&fired, "te"), "{fired:?}");
    engine
        .apply_command(Command::set_variables_scoped(
            inst,
            BTreeMap::from([("bad".to_string(), Value::Int(41))]),
            true,
        ))
        .unwrap();
    let events = engine
        .apply_command(Command::resolve_incident(incident[0]))
        .unwrap_or_default();
    let leaked = events.iter().any(|e| {
        matches!(e, Event::ElementCompleted { instance_key, element_id, .. }
            if *instance_key == inst && element_id.as_str() == "b")
    });
    assert!(!leaked, "{events:?}");
    assert!(engine.variables(inst).get("exported").is_none());
    let done = finish_cancel_chain(&mut engine);
    assert!(activated(&done, "te"), "{done:?}");
    assert!(!activated(&done, "e"), "{done:?}");
    assert!(completed_via(&engine, inst));
    assert!(engine.variables(inst).get("exported").is_none());
}

/// Review of #3464: the durable deferral payload
/// (`PendingUserTaskTransition::interrupting_boundary`) survives a serialized
/// snapshot and a serialized journal replay. One of two `canceling` chains
/// drains first; the recovered engine finishes the other and runs the
/// boundary flow exactly once.
#[cfg(feature = "serde")]
#[test]
fn deferral_survives_serialized_snapshot_and_journal_recovery() {
    let (mut engine, mut journal) = engine_with(sub_process_def(), true);
    let inst = start(&mut engine, &mut journal);
    journal.extend(engine.trigger_timers(10_000));
    let job = engine.activate_jobs("on-cancel", "test-worker", 1, 60_000, 0);
    assert_eq!(job.len(), 1, "{job:?}");
    journal.extend(
        engine
            .apply_command(Command::complete_job(job[0].key))
            .unwrap(),
    );
    assert!(!completed_via(&engine, inst), "one chain still running");
    let deferral = deferred_task(&engine, inst);

    let snapshot_json = serde_json::to_string(&engine.snapshot()).unwrap();
    let journal_json = serde_json::to_string(&journal).unwrap();
    let recovered = [
        Engine::from_snapshot(serde_json::from_str(&snapshot_json).unwrap()),
        Engine::replay(serde_json::from_str::<Vec<Event>>(&journal_json).unwrap()),
    ];
    for mut recovered in recovered {
        assert_eq!(deferred_task(&recovered, inst), deferral);
        let jobs = recovered.activate_jobs("on-cancel", "test-worker", 10, 60_000, 0);
        assert_eq!(jobs.len(), 1, "{jobs:?}");
        let done = recovered
            .apply_command(Command::complete_job(jobs[0].key))
            .unwrap();
        let te = done
            .iter()
            .filter(|e| {
                matches!(e, Event::ElementActivated { element_id, .. }
                    if element_id.as_str() == "te")
            })
            .count();
        assert_eq!(te, 1, "{done:?}");
        assert!(completed_via(&recovered, inst));
    }
}

/// The last-chain check reads the deferred-chain index (#3738): it holds
/// exactly the chains still deferring the boundary, shrinks by one per
/// drained chain, matches its derivation, and empties when the flow is taken.
#[test]
fn deferred_chain_index_tracks_every_drain() {
    let (mut engine, mut journal) = engine_with(multi_instance_def(), true);
    let vars = vars(&[("items", Value::List((0..6).map(Value::Int).collect()))]);
    let created = engine
        .apply_command_at(Command::create_instance_with("p", vars), 0)
        .unwrap();
    let inst = created.iter().find_map(|e| e.instance_key()).unwrap();
    journal.extend(created);
    engine.trigger_timers(10_000);
    let indexed = |engine: &Engine| {
        let state = engine.state();
        assert_eq!(
            state.element_resources.live.deferred_boundary_chains,
            state
                .derive_element_resource_index()
                .live
                .deferred_boundary_chains
        );
        state.element_resources.live.deferred_boundary_chains.len()
    };
    for remaining in (1..=6usize).rev() {
        assert_eq!(indexed(&engine), remaining);
        assert!(!completed_via(&engine, inst));
        let job = engine
            .activate_jobs("on-cancel", "test-worker", 1, 60_000, 0)
            .into_iter()
            .next()
            .expect("canceling listener job");
        engine
            .apply_command(Command::complete_job(job.key))
            .unwrap();
    }
    assert_eq!(indexed(&engine), 0);
    assert!(completed_via(&engine, inst), "boundary flow taken");
}

/// A `canceling` chain running OUTSIDE the element whose boundary fires is not
/// part of its interruption: adopting it would overwrite the boundary that
/// chain resumes, and the flow of that boundary would be lost (#5296).
#[test]
fn outer_timeout_does_not_adopt_a_chain_outside_its_element() {
    let def = ProcessBuilder::new("p")
        .start_event("s")
        .parallel_gateway("fork")
        .user_task("x")
        .timer_boundary_event("tx", "x", 3_000)
        .end_event("xe")
        .end_event("txe")
        .sub_process("sub", "ss")
        .start_event("ss")
        .contained_in("ss", "sub")
        .user_task("a")
        .contained_in("a", "sub")
        .end_event("se")
        .contained_in("se", "sub")
        .timer_boundary_event("t", "sub", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "fork")
        .connect("fork", "x")
        .connect("fork", "sub")
        .connect("x", "xe")
        .connect("tx", "txe")
        .connect("ss", "a")
        .connect("a", "se")
        .connect("sub", "e")
        .connect("t", "te")
        .build()
        .unwrap();
    let (mut engine, mut journal) = engine_with(def, true);
    let inst = start(&mut engine, &mut journal);
    assert_eq!(listener_jobs(&engine.trigger_timers(4_000)), 1);
    assert_eq!(listener_jobs(&engine.trigger_timers(6_000)), 1);
    let jobs = listener_jobs_by_element(&mut engine);

    let done = complete(&mut engine, &jobs, "a");
    assert!(activated(&done, "te"), "only `a` holds `sub`: {done:?}");
    let done = complete(&mut engine, &jobs, "x");
    assert!(
        activated(&done, "txe"),
        "x resumes its own boundary: {done:?}"
    );
    assert!(completed_via(&engine, inst));
}

/// An ad-hoc container inside a deferred scope takes no activation turn: with
/// `cancel_remaining` it would complete the container, and work the boundary
/// already interrupted would go on (#5296).
#[test]
fn adhoc_activation_during_deferral_is_rejected() {
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:subProcess id="sub">
            <bpmn:startEvent id="ss" />
            <bpmn:parallelGateway id="fork" />
            <bpmn:userTask id="a">
              <bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements>
            </bpmn:userTask>
            <bpmn:adHocSubProcess id="tools">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="agent-worker" />
              </bpmn:extensionElements>
              <bpmn:serviceTask id="tool">
                <bpmn:extensionElements>
                  <zeebe:taskDefinition type="tool" />
                </bpmn:extensionElements>
              </bpmn:serviceTask>
            </bpmn:adHocSubProcess>
            <bpmn:sequenceFlow id="i1" sourceRef="ss" targetRef="fork" />
            <bpmn:sequenceFlow id="i2" sourceRef="fork" targetRef="a" />
            <bpmn:sequenceFlow id="i3" sourceRef="fork" targetRef="tools" />
          </bpmn:subProcess>
          <bpmn:boundaryEvent id="t" attachedToRef="sub">
            <bpmn:timerEventDefinition><bpmn:timeDuration>PT5S</bpmn:timeDuration></bpmn:timerEventDefinition>
          </bpmn:boundaryEvent>
          <bpmn:endEvent id="e" />
          <bpmn:endEvent id="te" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="sub" />
          <bpmn:sequenceFlow id="f2" sourceRef="sub" targetRef="e" />
          <bpmn:sequenceFlow id="f3" sourceRef="t" targetRef="te" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let def = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    let (mut engine, mut journal) = engine_with(def, true);
    let inst = start(&mut engine, &mut journal);
    let container = *engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .keys()
        .next()
        .expect("ad-hoc container");
    engine.trigger_timers(6_000);

    let err = engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        })
        .unwrap_err();
    assert!(
        matches!(err, EngineError::AdHocSubProcessNotFound { ad_hoc_instance_key } if ad_hoc_instance_key == container),
        "{err:?}"
    );
    let done = finish_cancel_chain(&mut engine);
    assert!(activated(&done, "te"), "{done:?}");
    assert!(completed_via(&engine, inst));
}

/// Completing an activity cancels only the boundary timers still armed on it:
/// one that already fired has nothing left to cancel (#5296).
#[test]
fn completing_an_activity_does_not_cancel_a_fired_boundary_timer() {
    let def = ProcessBuilder::new("p")
        .start_event("s")
        .service_task("w", "work")
        .non_interrupting_timer_boundary_event("early", "w", 1_000)
        .timer_boundary_event("late", "w", 9_000)
        .end_event("e")
        .end_event("ee")
        .end_event("le")
        .connect("s", "w")
        .connect("w", "e")
        .connect("early", "ee")
        .connect("late", "le")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    let inst = deploy_and_start(&mut engine, vec![def]);
    let fired: Vec<Key> = engine
        .trigger_timers(2_000)
        .iter()
        .filter_map(|e| match e {
            Event::TimerTriggered { timer_key, .. } => Some(*timer_key),
            _ => None,
        })
        .collect();
    assert_eq!(fired.len(), 1);
    let job = engine
        .activate_jobs("work", "W", 1, 60_000, 2_000)
        .remove(0);
    let canceled: Vec<Key> = engine
        .apply_command(Command::complete_job(job.key))
        .unwrap()
        .iter()
        .filter_map(|e| match e {
            Event::TimerCanceled { timer_key, .. } => Some(*timer_key),
            _ => None,
        })
        .collect();
    assert_eq!(canceled.len(), 1, "only `late` is still armed");
    assert!(!canceled.contains(&fired[0]));
    assert!(completed_via(&engine, inst));
}
