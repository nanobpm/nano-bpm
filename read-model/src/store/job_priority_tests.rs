//! `jobs.priority` (#4663): projected at creation for every job kind, moved
//! by a priority update, and absent only where no priority was ever stored.

use nanobpmn_engine_core::{
    Event, Job, JobKind, JobState, Key, ListenerEventType, State, TaskListenerEventType,
};

use super::{
    ReadStore,
    read_surface_tests::{apply_at, job_row, replay_at},
};

fn created(job_key: Key, priority: i32) -> Event {
    Event::JobCreated {
        job_key,
        instance_key: 7_000,
        element_instance_key: 7_001,
        element_id: "t".into(),
        job_type: "worker".into(),
        created_at: 900,
        priority,
        retries: 3,
        secret_provenance: Vec::new(),
    }
}

fn updated(job_key: Key, priority: i32) -> Event {
    Event::JobPriorityUpdated {
        job_key,
        instance_key: 7_000,
        priority,
        operation_reference: None,
    }
}

fn completed(job_key: Key) -> Event {
    Event::JobCompleted {
        job_key,
        instance_key: 7_000,
        created_at: 900,
        job_type: "worker".into(),
        worker: None,
        completed_at: 1_000,
        deadline: None,
    }
}

fn errored(job_key: Key) -> Event {
    Event::JobErrorThrown {
        job_key,
        instance_key: 7_000,
        error_code: "E".into(),
        worker: None,
        error_message: None,
    }
}

fn job(key: Key, priority: i32) -> Job {
    Job {
        key,
        instance_key: 7_000,
        element_instance_key: 7_001,
        element_id: "t".into(),
        job_type: "worker".into(),
        state: JobState::Created,
        worker: None,
        deadline: None,
        activated_at: None,
        activation_timeout: None,
        lease_token: None,
        durable_activation: false,
        activated: false,
        retries: 3,
        priority,
        created_at: 900,
        kind: JobKind::BpmnElement,
        error_message: None,
        error_code: None,
        has_failed_with_retries_left: false,
        settled_tokens: Vec::new(),
        terminal_end: None,
        secret_provenance: Vec::new(),
        retry_backoff_until: None,
    }
}

#[test]
fn every_job_kind_projects_its_priority() {
    let store = ReadStore::open(None).unwrap();
    store
        .export(&[
            &created(1, 0),
            &Event::ExecutionListenerJobCreated {
                job_key: 2,
                instance_key: 7_000,
                element_instance_key: 7_001,
                element_id: "t".into(),
                job_type: "worker".into(),
                event_type: ListenerEventType::Start,
                listener_index: 0,
                retries: 3,
                created_at: 900,
                priority: i32::MAX,
                scope: 7_000,
            },
            &Event::TaskListenerJobCreated {
                job_key: 3,
                instance_key: 7_000,
                element_instance_key: 7_001,
                element_id: "t".into(),
                job_type: "worker".into(),
                event_type: TaskListenerEventType::Creating,
                listener_index: 0,
                retries: 3,
                created_at: 900,
                priority: i32::MIN,
                user_task_key: 7_002,
            },
        ])
        .unwrap();
    for (key, want) in [(1, 0), (2, i32::MAX), (3, i32::MIN)] {
        assert_eq!(job_row(&store, key).priority, Some(want), "job {key}");
    }
}

#[test]
fn an_update_moves_the_priority_and_a_replayed_creation_does_not_move_it_back() {
    let store = ReadStore::open(None).unwrap();
    let create = created(1, 5);
    let at = apply_at(&store, &create, 1_000);
    apply_at(&store, &updated(1, -9), 2_000);
    let row = job_row(&store, 1);
    assert_eq!((row.priority, row.last_update_ms), (Some(-9), Some(2_000)));

    replay_at(&store, &create, at, 3_000);
    let row = job_row(&store, 1);
    assert_eq!((row.priority, row.last_update_ms), (Some(-9), Some(2_000)));
}

#[test]
fn a_priority_survives_completion_and_archival() {
    let store = ReadStore::open(None).unwrap();
    store
        .export(&[&created(1, 5), &updated(1, 8), &completed(1)])
        .unwrap();
    assert_eq!(store.archive_cold_jobs(u64::MAX, 10).unwrap(), 1);
    assert_eq!(job_row(&store, 1).priority, Some(8));
}

#[test]
fn a_snapshot_seed_carries_the_current_priority() {
    let mut state = State::default();
    state.jobs.insert(1, job(1, -4));
    let seeded = ReadStore::open(None).unwrap();
    seeded.seed_from_engine_state(&state).unwrap();
    assert_eq!(job_row(&seeded, 1).priority, Some(-4));

    // A live shard that missed the update takes the adopted snapshot's value.
    let live = ReadStore::open(None).unwrap();
    live.export(&[&created(1, 5)]).unwrap();
    live.reconcile_from_engine_state(&state).unwrap();
    assert_eq!(job_row(&live, 1).priority, Some(-4));
}

#[test]
fn no_write_gives_a_priority_to_a_job_that_ended_without_one() {
    let listener = Event::ExecutionListenerJobCreated {
        job_key: 1,
        instance_key: 7_000,
        element_instance_key: 7_001,
        element_id: "t".into(),
        job_type: "worker".into(),
        event_type: ListenerEventType::Start,
        listener_index: 0,
        retries: 3,
        created_at: 900,
        priority: 50,
        scope: 7_000,
    };
    let task_listener = Event::TaskListenerJobCreated {
        job_key: 1,
        instance_key: 7_000,
        element_instance_key: 7_001,
        element_id: "t".into(),
        job_type: "worker".into(),
        event_type: TaskListenerEventType::Creating,
        listener_index: 0,
        retries: 3,
        created_at: 900,
        priority: 50,
        user_task_key: 7_002,
    };
    for row_state in [
        JobState::Created,
        JobState::Activated,
        JobState::Failed,
        JobState::Errored,
        JobState::Completed,
        JobState::Canceled,
    ] {
        // The engine still accepts a priority update for an errored job, so its
        // value is current there; only these two are history.
        let ended = matches!(row_state, JobState::Completed | JobState::Canceled);
        let want = (!ended).then_some(50);
        let row = || {
            let store = ReadStore::open(None).unwrap();
            store.export(&[&created(1, 5)]).unwrap();
            store
                .conn
                .lock()
                .unwrap()
                .execute(
                    "UPDATE jobs SET priority = NULL, state = ?1",
                    [super::job_state_code(row_state)],
                )
                .unwrap();
            store
        };
        for event in [&created(1, 50), &listener, &task_listener, &updated(1, 50)] {
            let store = row();
            store.export(&[event]).unwrap();
            assert_eq!(
                job_row(&store, 1).priority,
                want,
                "{row_state:?} row, {event:?}"
            );
        }

        let mut retained = job(1, 50);
        retained.state = row_state;
        let mut state = State::default();
        state.jobs.insert(1, retained);
        let store = row();
        store.reconcile_from_engine_state(&state).unwrap();
        assert_eq!(
            job_row(&store, 1).priority,
            want,
            "{row_state:?} row, snapshot"
        );
    }
}

/// An errored job whose instance still runs accepts a priority update. The
/// update reaches the store as an event, or inside an adopted snapshot when
/// the shard missed the event.
#[test]
fn an_update_reaches_an_errored_job_that_had_no_priority() {
    let row = || {
        let store = ReadStore::open(None).unwrap();
        store.export(&[&created(1, 50), &errored(1)]).unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute("UPDATE jobs SET priority = NULL", [])
            .unwrap();
        assert_eq!(job_row(&store, 1).state, JobState::Errored);
        store
    };
    let store = row();
    apply_at(&store, &updated(1, 80), 2_000);
    let got = job_row(&store, 1);
    assert_eq!((got.priority, got.last_update_ms), (Some(80), Some(2_000)));

    let mut errored_job = job(1, 80);
    errored_job.state = JobState::Errored;
    let mut state = State::default();
    state.jobs.insert(1, errored_job);
    let store = row();
    store.reconcile_from_engine_state(&state).unwrap();
    assert_eq!(job_row(&store, 1).priority, Some(80), "snapshot");
}

#[test]
fn an_upgraded_store_fills_live_jobs_and_leaves_ended_ones_unknown() {
    let path = std::env::temp_dir().join(format!(
        "nanobpm-job-priority-backfill-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let store = ReadStore::open(Some(&path)).unwrap();
    store
        .export(&[
            &created(1, 5),
            &created(2, 5),
            &completed(2),
            &created(3, 5),
            &created(4, 5),
            &created(5, 5),
            &errored(5),
        ])
        .unwrap();
    // Wind it back to the version before the column existed.
    store
        .conn
        .lock()
        .unwrap()
        .execute_batch(&format!(
            "UPDATE jobs SET priority = NULL; \
             UPDATE meta SET v = {} WHERE k = 'schema_version';",
            super::JOB_PRIORITY_SCHEMA_VERSION - 1
        ))
        .unwrap();
    drop(store);

    let store = ReadStore::open(Some(&path)).unwrap();
    let mut state = State::default();
    // The running instance retains its ended jobs, 4 in a journal tail this
    // store has not projected yet.
    for (key, job_state) in [
        (1, JobState::Created),
        (2, JobState::Completed),
        (3, JobState::Failed),
        (4, JobState::Canceled),
        (5, JobState::Errored),
    ] {
        let mut job = job(key, 50);
        job.state = job_state;
        state.jobs.insert(key, job);
    }
    let filled = [
        (1, Some(50)),
        (2, None),
        (3, Some(50)),
        (4, None),
        (5, Some(50)),
    ];
    assert!(store.backfill_pending_event_waits(&state).unwrap());
    for (key, want) in filled {
        assert_eq!(job_row(&store, key).priority, want, "job {key}");
    }
    assert!(!store.backfill_pending_event_waits(&state).unwrap(), "once");
    // A snapshot adopted later still retains the ended jobs.
    store.reconcile_from_engine_state(&state).unwrap();
    for (key, want) in filled {
        assert_eq!(job_row(&store, key).priority, want, "adopted, job {key}");
    }
    drop(store);
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
}
