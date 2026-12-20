//! Global user-task listeners (#3277): replicated configuration merged into
//! every user task's listener chain, Zeebe parity.
//!
//! Defect class pinned here: CRUD that reports success with no effect. Each
//! test drives a real user task and asserts the listener JOBS the engine
//! mints — order (priority, `afterNonGlobal`), event-type matching, `retries`
//! — and that an in-flight chain is pinned against concurrent CRUD.
use super::*;
use crate::global_listeners::{
    GlobalListenerSource, GlobalTaskListener, GlobalTaskListenerEventType as G,
};
use crate::model::{TaskListener, TaskListenerEventType as T};

fn global(
    id: &str,
    job_type: &str,
    events: &[G],
    priority: i32,
    after: bool,
) -> GlobalTaskListener {
    GlobalTaskListener {
        id: id.to_string(),
        job_type: job_type.to_string(),
        event_types: events.to_vec(),
        retries: 4,
        after_non_global: after,
        priority,
        source: GlobalListenerSource::Api,
    }
}

fn create(engine: &mut Engine, l: GlobalTaskListener) -> Vec<Event> {
    engine
        .apply_command(Command::CreateGlobalTaskListener {
            listener: l,
            distributed: false,
            revision: 0,
        })
        .unwrap()
}

/// `s -> ut -> e`, with one model-level `creating` listener `model-job`.
fn deploy_user_task(engine: &mut Engine, model_listener: bool) {
    let listeners = if model_listener {
        vec![TaskListener {
            event_type: T::Creating,
            job_type: "model-job".to_string(),
            retries: None,
        }]
    } else {
        Vec::new()
    };
    let def = ProcessBuilder::new("p")
        .start_event("s")
        .user_task("ut")
        .end_event("e")
        .connect("s", "ut")
        .connect("ut", "e")
        .with_task_listeners("ut", listeners)
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
}

/// The `(job_key, job_type, retries)` of the listener job in `events`.
fn listener_job(events: &[Event]) -> Option<(Key, String, i32)> {
    events.iter().find_map(|e| match e {
        Event::TaskListenerJobCreated {
            job_key,
            job_type,
            retries,
            ..
        } => Some((*job_key, job_type.clone(), *retries)),
        _ => None,
    })
}

/// Completes listener jobs until the chain drains, returning their types.
fn drain(engine: &mut Engine, first: Vec<Event>) -> (Vec<String>, Vec<Event>) {
    let mut types = Vec::new();
    let mut events = first;
    while let Some((_, job_type, _)) = listener_job(&events) {
        events = complete_one(engine, &job_type);
        types.push(job_type);
        assert!(types.len() < 16, "chain does not drain");
    }
    (types, events)
}

fn user_task_key(events: &[Event]) -> Key {
    events
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated { user_task_key, .. } => Some(*user_task_key),
            _ => None,
        })
        .expect("user task created")
}

#[test]
fn crud_validates_ids_and_preserves_source() {
    let mut engine = Engine::new();
    let mut l = global("a", "job", &[G::All], 0, false);
    l.source = GlobalListenerSource::Configuration;
    create(&mut engine, l.clone());
    assert!(matches!(
        engine.apply_command(Command::CreateGlobalTaskListener {
            listener: l.clone(),
            distributed: false,
            revision: 0,
        }),
        Err(EngineError::GlobalTaskListenerAlreadyExists { .. })
    ));
    // A distributed copy upserts (idempotent re-delivery).
    engine
        .apply_command(Command::CreateGlobalTaskListener {
            listener: l.clone(),
            distributed: true,
            revision: 0,
        })
        .unwrap();
    let mut updated = global("a", "job-2", &[G::Completing], 3, true);
    updated.source = GlobalListenerSource::Api;
    let events = engine
        .apply_command(Command::UpdateGlobalTaskListener { listener: updated })
        .unwrap();
    let Some(Event::GlobalTaskListenerUpdated { listener, .. }) = events.first() else {
        panic!("updated event: {events:?}");
    };
    assert_eq!(listener.source, GlobalListenerSource::Configuration);
    assert_eq!(engine.global_task_listeners().get("a"), Some(listener));
    assert!(matches!(
        engine.apply_command(Command::UpdateGlobalTaskListener {
            listener: global("missing", "j", &[G::All], 0, false),
        }),
        Err(EngineError::GlobalTaskListenerNotFound { .. })
    ));
    engine
        .apply_command(Command::DeleteGlobalTaskListener {
            id: "a".into(),
            distributed: false,
            revision: 0,
        })
        .unwrap();
    assert!(engine.global_task_listeners().get("a").is_none());
    assert!(matches!(
        engine.apply_command(Command::DeleteGlobalTaskListener {
            id: "a".into(),
            distributed: false,
            revision: 0,
        }),
        Err(EngineError::GlobalTaskListenerNotFound { .. })
    ));
    // A distributed delete of an absent listener is an idempotent no-op.
    assert!(engine
        .apply_command(Command::DeleteGlobalTaskListener {
            id: "a".into(),
            distributed: true,
            revision: 0,
        })
        .unwrap()
        .is_empty());
    assert!(
        engine.global_task_listeners_ever_used(),
        "sticky after delete"
    );
}

#[test]
fn chain_runs_before_globals_by_priority_then_model_then_after_globals() {
    let mut engine = Engine::new();
    deploy_user_task(&mut engine, true);
    create(
        &mut engine,
        global("a-low", "before-low", &[G::Creating], 1, false),
    );
    create(&mut engine, global("b-after", "after", &[G::All], 0, true));
    create(
        &mut engine,
        global("c-high", "before-high", &[G::All], 9, false),
    );
    // Not subscribed to `creating`: never part of this chain.
    create(
        &mut engine,
        global("d-other", "other", &[G::Completing], 99, false),
    );
    let created = engine.apply_command(Command::create_instance("p")).unwrap();
    let (_, _, retries) = listener_job(&created).expect("first listener job");
    assert_eq!(retries, 4, "global listener retries are honoured");
    let (types, _) = drain(&mut engine, created);
    assert_eq!(types, ["before-high", "before-low", "model-job", "after"]);
}

#[test]
fn global_listener_fires_on_user_tasks_without_model_listeners() {
    let mut engine = Engine::new();
    deploy_user_task(&mut engine, false);
    create(
        &mut engine,
        global("c", "on-complete", &[G::Completing], 0, false),
    );
    let created = engine.apply_command(Command::create_instance("p")).unwrap();
    assert!(listener_job(&created).is_none(), "no creating listener");
    let ut = user_task_key(&created);
    let completing = engine
        .apply_command(Command::CompleteUserTask {
            user_task_key: ut,
            variables: Default::default(),
        })
        .unwrap();
    assert_eq!(
        engine.state().user_tasks[&ut].state,
        crate::state::UserTaskState::Created,
        "completion deferred behind the global listener"
    );
    let (types, _) = drain(&mut engine, completing);
    assert_eq!(types, ["on-complete"]);
    assert_eq!(
        engine.state().user_tasks[&ut].state,
        crate::state::UserTaskState::Completed
    );
}

#[test]
fn global_listeners_never_fire_on_service_tasks() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    create(
        &mut engine,
        global("all", "everything", &[G::All], 0, false),
    );
    let created = engine
        .apply_command(Command::create_instance(linear_with_task().id.clone()))
        .unwrap();
    assert!(listener_job(&created).is_none());
}

#[test]
fn in_flight_chain_is_pinned_against_concurrent_crud() {
    let mut engine = Engine::new();
    deploy_user_task(&mut engine, true);
    create(&mut engine, global("a", "first", &[G::Creating], 5, false));
    create(&mut engine, global("b", "second", &[G::Creating], 1, false));
    let created = engine.apply_command(Command::create_instance("p")).unwrap();
    let (_, job_type, _) = listener_job(&created).unwrap();
    assert_eq!(job_type, "first");
    // Mid-chain: delete the next global and add a new higher-priority one.
    // Without pinning, index 1 would now name `model-job` (skipping
    // `second`) or the new listener.
    engine
        .apply_command(Command::DeleteGlobalTaskListener {
            id: "b".into(),
            distributed: false,
            revision: 0,
        })
        .unwrap();
    create(&mut engine, global("z", "late", &[G::Creating], 99, false));
    let next = complete_one(&mut engine, "first");
    let (types, _) = drain(&mut engine, next);
    assert_eq!(types, ["second", "model-job"]);
    // The NEXT user task reads the updated configuration.
    let created = engine.apply_command(Command::create_instance("p")).unwrap();
    let (types, _) = drain(&mut engine, created);
    assert_eq!(types, ["late", "first", "model-job"]);
}

/// A model-only chain is unpinned (byte-identical records); a global created
/// while it is in flight must not shift its indices (#3363 review): with a
/// live re-read, index 1 would name `model-job` again and run it twice.
#[test]
fn unpinned_model_only_chain_ignores_globals_created_mid_chain() {
    let mut engine = Engine::new();
    deploy_user_task(&mut engine, true);
    let created = engine.apply_command(Command::create_instance("p")).unwrap();
    let (_, job_type, _) = listener_job(&created).unwrap();
    assert_eq!(job_type, "model-job");
    create(&mut engine, global("g", "late", &[G::Creating], 0, false));
    let next = complete_one(&mut engine, "model-job");
    let (types, _) = drain(&mut engine, next);
    assert!(
        types.is_empty(),
        "in-flight chain re-read live globals: {types:?}"
    );
}

#[cfg(feature = "serde")]
#[test]
fn global_listeners_survive_snapshot_restore() {
    let mut engine = Engine::new();
    create(
        &mut engine,
        global("a", "job", &[G::Assigning, G::Updating], -2, true),
    );
    let json = serde_json::to_string(&engine.snapshot_control_only()).unwrap();
    let restored = Engine::from_snapshot(serde_json::from_str::<EngineSnapshot>(&json).unwrap());
    assert_eq!(
        restored.global_task_listeners(),
        engine.global_task_listeners()
    );
}

/// #3363 review: an initial assignee stripped at creation (an assigning
/// global existed) must still be assigned when that global is deleted while
/// the creating chain runs — the empty assigning chain falls back to a direct
/// `UserTaskAssigned`, never silently dropping the assignee.
#[test]
fn initial_assignee_survives_assigning_global_deleted_mid_creating_chain() {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("p")
        .start_event("s")
        .user_task_with(
            "ut",
            crate::model::UserTaskProps {
                assignee: Some("alice".to_string()),
                ..Default::default()
            },
        )
        .end_event("e")
        .connect("s", "ut")
        .connect("ut", "e")
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    create(
        &mut engine,
        global("c", "creator", &[G::Creating], 0, false),
    );
    create(
        &mut engine,
        global("a", "assigner", &[G::Assigning], 0, false),
    );
    let created = engine.apply_command(Command::create_instance("p")).unwrap();
    let (_, job_type, _) = listener_job(&created).unwrap();
    assert_eq!(job_type, "creator");
    engine
        .apply_command(Command::DeleteGlobalTaskListener {
            id: "a".into(),
            distributed: false,
            revision: 0,
        })
        .unwrap();
    let next = complete_one(&mut engine, "creator");
    assert!(
        listener_job(&next).is_none(),
        "assigning chain should be empty"
    );
    assert!(
        next.iter().any(|e| matches!(
            e,
            Event::UserTaskAssigned { assignee: Some(a), .. } if a == "alice"
        )),
        "initial assignee lost: {next:?}"
    );
}

/// The literal-quoting check must match the job resolver's expression
/// detection, which ignores leading whitespace (#3363 review).
#[test]
fn literal_job_type_with_leading_whitespace_before_eq_is_quoted() {
    for raw in ["=x", " =x", "\t=x"] {
        let l = global("g", raw, &[G::Creating], 0, false);
        let tl = l.to_task_listener(T::Creating);
        assert!(tl.job_type.starts_with("=\""), "{raw:?} -> {}", tl.job_type);
    }
    let l = global("g", "plain", &[G::Creating], 0, false);
    assert_eq!(l.to_task_listener(T::Creating).job_type, "plain");
}

/// #3277 review: an eventless distributed delete copy (record already gone)
/// restates the original fan-out delete, so its ack must wait on the writer
/// durability barrier. The authoritative (non-distributed) delete never
/// succeeds eventlessly and so is not classified.
#[test]
fn distributed_delete_copies_restate_the_earlier_write() {
    assert!(Command::DeleteGlobalTaskListener {
        id: "l".into(),
        distributed: true,
        revision: 0,
    }
    .eventless_success_restates_earlier_write());
    assert!(!Command::DeleteGlobalTaskListener {
        id: "l".into(),
        distributed: false,
        revision: 0,
    }
    .eventless_success_restates_earlier_write());
}

#[test]
fn distributed_cluster_variable_delete_copy_restates_the_earlier_write() {
    assert!(Command::DeleteClusterVariable {
        tenant_id: None,
        name: "v".into(),
        distributed: true,
        revision: 0,
    }
    .eventless_success_restates_earlier_write());
}

/// #3363 review: a `=`-prefixed literal at the longest job type the server
/// accepts (`MAX_JOB_TYPE_LENGTH`) still mints its listener job verbatim,
/// with quotes and backslashes in it, rather than failing FEEL's result cap.
#[test]
fn eq_prefixed_literal_at_the_job_type_limit_mints_verbatim() {
    let raw = format!("=\"\\{}", "x".repeat(crate::MAX_JOB_TYPE_LENGTH - 3));
    assert_eq!(raw.chars().count(), crate::MAX_JOB_TYPE_LENGTH);
    let mut engine = Engine::new();
    deploy_user_task(&mut engine, false);
    create(&mut engine, global("g", &raw, &[G::Creating], 0, false));
    let created = engine.apply_command(Command::create_instance("p")).unwrap();
    let (_, job_type, _) = listener_job(&created).expect("listener job minted");
    assert_eq!(job_type, raw);
}

// ---- #3606: ordered, durable cross-partition distribution ----

fn copy_cmd(l: GlobalTaskListener, revision: u64) -> Command {
    Command::CreateGlobalTaskListener {
        listener: l,
        distributed: true,
        revision,
    }
}

/// Copies from two gateways arriving out of order: the older one is a
/// no-op, and the bookkeeping replays identically from the event log.
#[test]
fn out_of_order_listener_copies_keep_the_newest_revision() {
    let mut follower = Engine::new();
    let mut log = Vec::new();
    log.extend(
        follower
            .apply_command(copy_cmd(global("a", "new", &[G::All], 0, false), 2))
            .unwrap(),
    );
    let stale = follower
        .apply_command(copy_cmd(global("a", "old", &[G::All], 0, false), 1))
        .unwrap();
    assert!(stale.is_empty(), "{stale:?}");
    assert_eq!(
        follower.global_task_listeners().get("a").unwrap().job_type,
        "new"
    );
    assert_eq!(
        &Engine::replay(log).state.global_task_listeners,
        follower.global_task_listeners()
    );
}

/// A delete overtaken by an older create: the tombstone keeps it deleted,
/// even on a partition the create never reached.
#[test]
fn listener_delete_then_stale_create_stays_deleted() {
    let mut follower = Engine::new();
    let deleted = follower
        .apply_command(Command::DeleteGlobalTaskListener {
            id: "a".into(),
            distributed: true,
            revision: 5,
        })
        .unwrap();
    assert_eq!(
        deleted.len(),
        2,
        "a revisioned delete records its tombstone (after the #3606 journal fence)"
    );
    assert!(follower
        .apply_command(copy_cmd(global("a", "old", &[G::All], 0, false), 4))
        .unwrap()
        .is_empty());
    assert!(follower.global_task_listeners().get("a").is_none());
    assert_eq!(follower.global_task_listeners().revision_of("a"), 5);
}

/// Authoritative CRUD records a pending distribution per listener in the
/// same proposal; an acknowledgement of the latest revision clears it.
#[test]
fn listener_writes_are_pending_until_acknowledged() {
    let mut p0 = Engine::new();
    create(&mut p0, global("a", "job", &[G::All], 0, false));
    p0.apply_command(Command::UpdateGlobalTaskListener {
        listener: global("a", "job-2", &[G::All], 0, false),
    })
    .unwrap();
    let state = p0.global_task_listeners();
    let latest = state.revision_of("a");
    assert_eq!(latest, 2);
    assert_eq!(state.pending.get("a"), Some(&latest));
    let ack = |revision| Command::AcknowledgeDistribution {
        target: crate::event::DistributionTarget::GlobalTaskListener { id: "a".into() },
        revision,
    };
    assert!(p0.apply_command(ack(1)).unwrap().is_empty());
    assert_eq!(p0.global_task_listeners().pending.get("a"), Some(&latest));
    assert_eq!(p0.apply_command(ack(latest)).unwrap().len(), 1);
    assert!(p0.global_task_listeners().pending.is_empty());
}

/// PR #3702 review: a stale/equal distributed CREATE copy applies
/// eventlessly too, restating the earlier fan-out write that may still await
/// fsync, so its ack must wait on the writer barrier like a distributed
/// delete. Every `distributed` copy command family is classified; the
/// authoritative creates (which reject duplicates) are not.
#[test]
fn distributed_create_copies_restate_the_earlier_write() {
    let listener = Command::CreateGlobalTaskListener {
        listener: global("l", "t", &[], 0, false),
        distributed: true,
        revision: 1,
    };
    assert!(listener.eventless_success_restates_earlier_write());
    let var = Command::CreateClusterVariable {
        tenant_id: None,
        name: "v".into(),
        value: crate::model::Value::Int(1),
        kind: crate::ClusterVariableKind::Json,
        metadata: Default::default(),
        distributed: true,
        revision: 1,
    };
    assert!(var.eventless_success_restates_earlier_write());
}

/// `s -> ut -> e`, with an interrupting timer boundary `t` (5s) on `ut`
/// leading to `te`, and the given model-level listeners on `ut`.
fn deploy_user_task_with_timer_boundary(engine: &mut Engine, listeners: Vec<TaskListener>) {
    let def = ProcessBuilder::new("p")
        .start_event("s")
        .user_task("ut")
        .timer_boundary_event("t", "ut", 5_000)
        .end_event("e")
        .end_event("te")
        .connect("s", "ut")
        .connect("ut", "e")
        .connect("t", "te")
        .with_task_listeners("ut", listeners)
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
}

/// Drives one interrupting timer boundary over a resting user task whose
/// `canceling` chain is `expected`, asserting the boundary waits for the
/// chain: the task stays `Created` and the element active until the chain
/// drains, then the task is cancelled and the boundary flow completes the
/// instance.
fn assert_timer_boundary_runs_canceling_chain(mut engine: Engine, expected: &[&str]) {
    let created = engine
        .apply_command_at(Command::create_instance("p"), 0)
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let ut = user_task_key(&created);
    // An `all` listener also runs the creating chain: let it drain so the
    // task rests before the boundary fires.
    drain(&mut engine, created);
    let fired = engine.trigger_timers(10_000);
    assert!(
        listener_job(&fired).is_some(),
        "timer boundary must start the canceling chain: {fired:?}"
    );
    assert_eq!(
        engine.state().user_tasks[&ut].state,
        crate::state::UserTaskState::Created,
        "cancellation deferred behind the canceling chain"
    );
    assert!(!engine.is_completed(instance_key), "boundary waits");
    let (types, _) = drain(&mut engine, fired);
    assert_eq!(types, expected);
    assert_eq!(
        engine.state().user_tasks[&ut].state,
        crate::state::UserTaskState::Canceled
    );
    assert!(
        engine.is_completed(instance_key),
        "boundary flow taken after the chain drains"
    );
}

#[test]
fn interrupting_timer_boundary_runs_global_canceling_listeners() {
    for events in [&[G::Canceling][..], &[G::All][..]] {
        let mut engine = Engine::new();
        deploy_user_task_with_timer_boundary(&mut engine, Vec::new());
        create(&mut engine, global("c", "on-cancel", events, 0, false));
        assert_timer_boundary_runs_canceling_chain(engine, &["on-cancel"]);
    }
}

#[test]
fn interrupting_timer_boundary_runs_model_canceling_listeners() {
    let mut engine = Engine::new();
    deploy_user_task_with_timer_boundary(
        &mut engine,
        vec![TaskListener {
            event_type: T::Canceling,
            job_type: "model-cancel".to_string(),
            retries: None,
        }],
    );
    assert_timer_boundary_runs_canceling_chain(engine, &["model-cancel"]);
}

#[test]
fn interrupting_timer_boundary_without_canceling_listeners_is_synchronous() {
    let mut engine = Engine::new();
    deploy_user_task_with_timer_boundary(&mut engine, Vec::new());
    let created = engine
        .apply_command_at(Command::create_instance("p"), 0)
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let ut = user_task_key(&created);
    let fired = engine.trigger_timers(10_000);
    assert!(listener_job(&fired).is_none());
    assert_eq!(
        engine.state().user_tasks[&ut].state,
        crate::state::UserTaskState::Canceled
    );
    assert!(engine.is_completed(instance_key));
}
