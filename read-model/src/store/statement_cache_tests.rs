//! The export hot path never re-prepares SQL in the steady state (#4515).
//!
//! The exporter runs every statement through rusqlite's per-connection LRU
//! statement cache (`prepare_cached`, `cexecute`, `cquery_row`). When the
//! number of distinct statements one export cycles through exceeds the
//! cache's capacity, the LRU evicts each statement just before it is needed
//! again, so every statement of every event is compiled from scratch. That is
//! a cliff, not a slope: one extra statement on the hot path (#2704 added the
//! origin lookup and the taken-flow upsert, #4119) took the projection from
//! about 0.3 s to 0.6 s per 300 steady-load instances, below the rate a
//! 300 creates/s load needs, so the export backlog, and with it the time a
//! new user task takes to become visible in search, grew without bound.
//!
//! The guard counts statement compilations through SQLite's authorizer, which
//! runs only while a statement is prepared, never when a cached one is
//! executed. It asserts no timings.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use nanobpmn_engine_core::{Command, Engine, Event, ProcessBuilder, Value};
use rusqlite::hooks::{AuthAction, Authorization};

use super::ReadStore;

/// The steady-load shape: service-task instances worked to completion, and
/// user-task instances whose tasks are assigned and completed with variables.
pub(super) struct Load {
    engine: Engine,
    now: u64,
}

impl Load {
    pub(super) fn new() -> (Self, Vec<Event>) {
        let mut engine = Engine::new();
        let svc = ProcessBuilder::new("svc")
            .start_event("s")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let ut = ProcessBuilder::new("ut")
            .start_event("s")
            .user_task("u")
            .end_event("e")
            .connect("s", "u")
            .connect("u", "e")
            .build()
            .unwrap();
        let mut events = engine.apply_command(Command::DeployProcess(svc)).unwrap();
        events.extend(engine.apply_command(Command::DeployProcess(ut)).unwrap());
        (Self { engine, now: 1_000 }, events)
    }

    /// One round: `services` service-task instances run to completion and one
    /// user-task instance created, assigned and completed.
    pub(super) fn round(&mut self, services: usize) -> Vec<Event> {
        let e = &mut self.engine;
        let mut events = Vec::new();
        let vars = BTreeMap::from([
            ("n".to_string(), Value::Int(1)),
            ("s".to_string(), Value::Str("x".into())),
        ]);
        for _ in 0..services {
            events.extend(
                e.apply_command(Command::create_instance_with("svc", vars.clone()))
                    .unwrap(),
            );
        }
        let created = e.apply_command(Command::create_instance("ut")).unwrap();
        let task = created.iter().find_map(|ev| match ev {
            Event::UserTaskCreated { user_task_key, .. } => Some(*user_task_key),
            _ => None,
        });
        events.extend(created);
        self.now += 1_000;
        let activated = e
            .apply_command(Command::activate_jobs(
                "work", "w", services, 60_000, self.now,
            ))
            .unwrap();
        let jobs: Vec<u64> = activated
            .iter()
            .filter_map(|ev| match ev {
                Event::JobActivated { job_key, .. } => Some(*job_key),
                _ => None,
            })
            .collect();
        events.extend(activated);
        for job in jobs {
            events.extend(
                e.apply_command(Command::complete_job_with(job, vars.clone()))
                    .unwrap(),
            );
        }
        let task = task.unwrap();
        events.extend(
            e.apply_command(Command::assign_user_task(task, "demo"))
                .unwrap(),
        );
        events.extend(
            e.apply_command(Command::complete_user_task_with(task, vars))
                .unwrap(),
        );
        events
    }
}

pub(super) fn export(store: &ReadStore, events: &[Event]) {
    let refs: Vec<&Event> = events.iter().collect();
    store.export(&refs).unwrap();
}

/// Statement compilations (authorizer calls) while `store` exports `events`
/// as one batch.
fn compilations(store: &ReadStore, events: &[Event]) -> usize {
    let compiled = Arc::new(AtomicUsize::new(0));
    {
        let seen = Arc::clone(&compiled);
        let mut conn = store.conn.lock().unwrap();
        conn.authorizer(Some(move |_: rusqlite::hooks::AuthContext<'_>| {
            seen.fetch_add(1, Ordering::Relaxed);
            Authorization::Allow
        }))
        .unwrap();
    }
    export(store, events);
    store
        .conn
        .lock()
        .unwrap()
        .authorizer(None::<fn(rusqlite::hooks::AuthContext<'_>) -> Authorization>)
        .unwrap();
    compiled.load(Ordering::Relaxed)
}

/// A steady-state export compiles a fixed number of statements per batch (its
/// per-batch bookkeeping), never per event: a batch carrying six times the
/// instances compiles exactly as much SQL as a small one.
fn steady_load_export_prepares_nothing_per_event(store: &ReadStore) {
    let (mut load, deployed) = Load::new();
    export(store, &deployed);
    // Warm-up: every statement the shape uses is prepared once.
    for _ in 0..3 {
        let round = load.round(4);
        export(store, &round);
    }
    // Installing (and removing) an authorizer expires every prepared
    // statement, so each measurement runs on an already-measured shape.
    let (small, large) = (load.round(2), load.round(12));
    compilations(store, &small);
    let per_small = compilations(store, &load.round(2));
    compilations(store, &large);
    let per_large = compilations(store, &load.round(12));
    assert_eq!(
        per_large, per_small,
        "a steady-state export compiled SQL per event ({per_small} authorizer calls \
         for 2 instances, {per_large} for 12): a hot-path statement is not cached, \
         or the distinct statements no longer fit STATEMENT_CACHE_CAPACITY, so \
         every event re-prepares its SQL (#4515)"
    );
}

#[test]
fn steady_state_export_compiles_no_sql_per_event_in_memory() {
    steady_load_export_prepares_nothing_per_event(&ReadStore::open(None).unwrap());
}

#[test]
fn steady_state_export_compiles_no_sql_per_event_on_disk() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-stmt-cache-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("read.db");
    {
        let store = ReadStore::open(Some(&path)).unwrap();
        steady_load_export_prepares_nothing_per_event(&store);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Capturing a completed instance into the terminal archive expires none of
/// the projection's statements: once warm, an export that completes an
/// instance compiles no more SQL than one that completes nothing. Attaching
/// the archive on the projection's connection made every small batch
/// re-compile the whole hot path (#4515).
#[test]
fn capturing_a_completed_instance_expires_no_projection_statement() {
    let dir = std::env::temp_dir().join(format!("nanobpmn-stmt-capture-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = ReadStore::open(Some(&dir.join("read.db"))).unwrap();
        let (mut load, deployed) = Load::new();
        export(&store, &deployed);
        let compiled = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&compiled);
        // Installed once: it expires every statement itself.
        store
            .conn
            .lock()
            .unwrap()
            .authorizer(Some(move |ctx: rusqlite::hooks::AuthContext<'_>| {
                // A capture's progress commits on this connection (#4571).
                // Its BEGIN, COMMIT and checkpoint pragmas are compiled each
                // time but expire no statement, so they are not counted.
                let control = matches!(
                    ctx.action,
                    AuthAction::Transaction { .. }
                        | AuthAction::Pragma {
                            pragma_name: "wal_autocheckpoint",
                            ..
                        }
                );
                seen.fetch_add(usize::from(!control), Ordering::Relaxed);
                Authorization::Allow
            }))
            .unwrap();
        for _ in 0..3 {
            export(&store, &load.round(4));
        }
        let count = |events: &[Event]| {
            let before = compiled.load(Ordering::Relaxed);
            export(&store, events);
            compiled.load(Ordering::Relaxed) - before
        };
        // One batch per event, as an exporter that keeps up sees them.
        let round = load.round(1);
        let (mut after_completion, mut baseline, mut previous) = (0, usize::MAX, false);
        let mut completions = 0;
        for event in &round {
            let n = count(std::slice::from_ref(event));
            if previous {
                after_completion = after_completion.max(n);
            } else {
                baseline = baseline.min(n);
            }
            previous = matches!(event, Event::ProcessInstanceCompleted { .. });
            completions += usize::from(previous);
        }
        // The round ends with a completion; look at the batch behind it too.
        after_completion = after_completion.max(count(&load.round(1)));
        assert_eq!(completions, 2, "the load no longer completes its instances");
        assert_eq!(
            after_completion, baseline,
            "an export after a completed instance re-compiled SQL (authorizer calls)"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Measurement, not a gate: export throughput under a steady load in which
/// every batch completes instances, as an exporter that keeps up sees it.
/// `TMPDIR=<a real disk> cargo test --release --lib
/// export_cost_per_round_probe -- --ignored --nocapture`. `ROUNDS`, `CHUNK`
/// (events per batch) and `SERVICES` (instances per round) override the
/// defaults. `CAPTURE` is `on` (the default: copied after each export), `off`
/// (queued, never copied), `timed` (as `on`, timed apart from the projection),
/// `paced` (as the exporter runs it when it keeps up, #4534) or `behind` (the
/// same when more batches wait).
#[test]
#[ignore = "measurement; prints timings"]
fn export_cost_per_round_probe() {
    let dir = std::env::temp_dir().join(format!("nanobpmn-vislag-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let store = ReadStore::open(Some(&dir.join("read.db"))).unwrap();
    let env = |k: &str, d: usize| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let (rounds, chunk) = (env("ROUNDS", 60), env("CHUNK", 1024).max(1));
    let services = env("SERVICES", 300);
    let mode = std::env::var("CAPTURE").unwrap_or_else(|_| "on".into());
    if mode == "off" || mode == "timed" {
        super::CAPTURE_PASS_HOLDS.with(|c| c.set(Some(0)));
    }
    let (mut load, deployed) = Load::new();
    export(&store, &deployed);
    let (mut events_in, mut events_all) = (0usize, 0usize);
    let (mut projected, mut captured) = (std::time::Duration::ZERO, std::time::Duration::ZERO);
    let (mut projected_all, mut captured_all) = (projected, captured);
    for r in 1..=rounds {
        let events = load.round(services);
        events_in += events.len();
        for part in events.chunks(chunk) {
            let started = Instant::now();
            if mode == "paced" || mode == "behind" {
                let refs: Vec<&Event> = part.iter().collect();
                store.export_at_deferring_capture(None, &refs).unwrap();
                store.pace_terminal_captures(mode == "behind").unwrap();
            } else {
                export(&store, part);
            }
            projected += started.elapsed();
            if mode == "timed" {
                let started = Instant::now();
                store.drain_terminal_captures(16).unwrap();
                captured += started.elapsed();
            }
        }
        if r % (rounds / 5).max(1) == 0 || r == rounds {
            let spent = (projected + captured).as_secs_f64();
            eprintln!(
                "round {r:>5}: {:.0} events/s, export {projected:?}, capture {captured:?}",
                events_in as f64 / spent
            );
            events_all += events_in;
            projected_all += projected;
            captured_all += captured;
            (events_in, projected, captured) = Default::default();
        }
    }
    let spent = (projected_all + captured_all).as_secs_f64();
    eprintln!(
        "round total: {:.0} events/s, export {projected_all:?}, capture {captured_all:?}",
        events_all as f64 / spent
    );
    super::CAPTURE_PASS_HOLDS.with(|c| c.set(None));
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
