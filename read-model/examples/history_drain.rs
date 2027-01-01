//! Drains a backlog through the read model and reports what it cost, with or
//! without separate history files (ADR 0075,
//! <https://github.com/nanobpm/nano-bpm/issues/4593>).
//!
//! `cargo run --release --example history_drain -- <instances> <off|split> [batch|rate=<n>]`
//!
//! With `rate=<n>`, `n` instances are created and completed each second until
//! there were `instances` of them (#4975). The result says whether the mover
//! keeps up (`waiting` is what was completed and had not moved at the end),
//! and how late the projection was.
//!
//! Every result with the split says how long the mover held the store's locks
//! per instance it moved.
//!
//! With `batch`, the projection is behind from the start (#4974): instances are
//! created and completed first, then all their events are projected in batches
//! of that many (`0`: all that is queued), and the result says how the
//! projection and the mover share the write lock, and what an event costs in
//! each stage. On a busy machine the elapsed times vary more than the
//! projector's CPU time.
//!
//! An engine creates all instances first, each with one job. The drain then
//! completes the jobs in batches of 2048 and exports every batch, while a
//! second thread moves completed instances, as in the server. The journal,
//! HTTP and the worker are left out, so the rate is that of the engine and the
//! exporter alone.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (examples)"
)]

use std::collections::BTreeMap;
use std::num::{NonZeroUsize, ParseIntError};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use nanobpmn_engine_core::{Command, Engine, Event, ProcessBuilder, Value};
use nanobpmn_read_model::{ExportStages, ReadStore};

const BATCH: usize = 2048;

fn export(store: &ReadStore, events: &[Event]) {
    store.export(&events.iter().collect::<Vec<_>>()).unwrap();
}

/// Bytes this process wrote to storage; 0 where the system does not tell.
fn written() -> u64 {
    std::fs::read_to_string("/proc/self/io")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("write_bytes: ")?.parse().ok())
        })
        .unwrap_or(0)
}

fn size(dir: &Path, history: bool) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.file_name().to_string_lossy().contains(".history") == history)
        .map(|e| e.metadata().unwrap().len())
        .sum()
}

fn open(path: &Path, split: bool) -> ReadStore {
    if split {
        // BEGIN split
        use nanobpmn_read_model::history::split::{LogRange, SplitConfig};
        let log = LogRange { floor: 0, end: 0 };
        return ReadStore::open_split(path, SplitConfig::default(), log, 0, Box::new(|| None))
            .unwrap();
        // END split
    }
    ReadStore::open(Some(path)).unwrap()
}

/// What the mover held the locks for, per instance it moved.
fn locked(store: &ReadStore) -> String {
    // BEGIN split
    if let Some(s) = store.mover_stats() {
        let per = s.locked.as_secs_f64() * 1e3 / s.moved.max(1) as f64;
        return format!("locked-ms/moved={per:.3}");
    }
    // END split
    let _ = store;
    "locked-ms/moved=-".to_string()
}

/// What the third argument asks for.
#[derive(Debug, PartialEq)]
enum Mode {
    UpFront,
    /// Events per batch; `0` is all that is queued.
    Backlog(usize),
    /// Instances per second. None would never end.
    Steady(NonZeroUsize),
}

fn mode(arg: Option<&str>) -> Result<Mode, ParseIntError> {
    let Some(arg) = arg else {
        return Ok(Mode::UpFront);
    };
    match arg.strip_prefix("rate=") {
        Some(rate) => rate.parse().map(Mode::Steady),
        None => arg.parse().map(Mode::Backlog),
    }
}

/// Moves what is completed until nothing is left and `done` is set. When the
/// projection is what is measured (`batch` is given), `done` alone ends it.
/// Adds what it moves to `total`.
fn mover(store: &ReadStore, done: &AtomicBool, total: &AtomicUsize) {
    loop {
        let last = done.load(Ordering::Acquire);
        // BEGIN split
        let backlog = std::env::args().nth(3).is_some();
        loop {
            let moved = store.move_completed_sharing().unwrap().moved;
            total.fetch_add(moved, Ordering::Relaxed);
            if moved == 0 {
                break;
            }
            if backlog && done.load(Ordering::Acquire) {
                return;
            }
        }
        // END split
        let _ = (store, total);
        if last {
            return;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn main() {
    // Every result is per instance, so there must be one.
    let n = std::env::args().nth(1).expect("the number of instances");
    let n: NonZeroUsize = n.parse().expect("at least one instance");
    let n = n.get();
    let split = match std::env::args().nth(2).as_deref() {
        Some("split") => true,
        Some("off") => false,
        other => panic!("expected `off` or `split`, got {other:?}"),
    };
    let mode = mode(std::env::args().nth(3).as_deref()).expect("a batch, or a rate of at least 1");
    let dir = std::env::temp_dir().join(format!("nano-history-drain-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(open(&dir.join("read-model.sqlite"), split));

    let def = ProcessBuilder::new("bench")
        .start_event("start")
        .service_task("task", "job")
        .end_event("end")
        .connect("start", "task")
        .connect("task", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    export(
        &store,
        &engine.apply_command(Command::DeployProcess(def)).unwrap(),
    );
    let variables = BTreeMap::from([("data".to_string(), Value::Str("x".repeat(256)))]);
    let create = |engine: &mut Engine| {
        let command = Command::create_instance_with("bench", variables.clone());
        engine.apply_command_at(command, 1_000).unwrap()
    };
    let behind = match mode {
        Mode::Backlog(batch) => Some(batch),
        _ => None,
    };
    let behind = behind.map(|batch| {
        let mut queued = Vec::new();
        for i in 1..=n {
            queued.extend(create(&mut engine));
            if i % BATCH == 0 || i == n {
                queued.extend(complete_all(&mut engine));
            }
        }
        (queued, batch)
    });
    let mut events = Vec::new();
    let began = Instant::now();
    for i in 1..=if mode == Mode::UpFront { n } else { 0 } {
        events.extend(create(&mut engine));
        if i % BATCH == 0 || i == n {
            export(&store, &events);
            events.clear();
        }
    }

    eprintln!("created after {:?}", began.elapsed());

    let done = Arc::new(AtomicBool::new(false));
    let total_moved = Arc::new(AtomicUsize::new(0));
    let thread = split.then(|| {
        let (store, done) = (Arc::clone(&store), Arc::clone(&done));
        let total = Arc::clone(&total_moved);
        std::thread::spawn(move || mover(&store, &done, &total))
    });
    if let Some((events, batch)) = behind {
        backlog(&store, &total_moved, &events, batch);
        done.store(true, Ordering::Release);
        if let Some(t) = thread {
            t.join().unwrap();
        }
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
        return;
    }
    if let Mode::Steady(rate) = mode {
        steady(&store, &total_moved, &mut engine, &create, n, rate.get());
        done.store(true, Ordering::Release);
        if let Some(t) = thread {
            t.join().unwrap();
        }
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
        return;
    }
    let before = written();
    let start = Instant::now();
    let (mut exporting, mut completed) = (Duration::ZERO, 0);
    let (mut slice, mut slowest) = (Instant::now(), f64::MAX);
    while completed < n {
        let (activated, jobs) = activate(&mut engine);
        events.extend(activated);
        for job in &jobs {
            events.extend(
                engine
                    .apply_command_at(Command::complete_job(*job), 3_000)
                    .unwrap(),
            );
        }
        let t = Instant::now();
        export(&store, &events);
        exporting += t.elapsed();
        events.clear();
        let tenth = (n / 10).max(1);
        if completed / tenth != (completed + jobs.len()) / tenth {
            slowest = slowest.min(tenth as f64 / slice.elapsed().as_secs_f64());
            slice = Instant::now();
        }
        completed += jobs.len();
    }
    let drained = start.elapsed();
    eprintln!(
        "drained: {:.0}/s, slowest tenth {slowest:.0}/s",
        n as f64 / drained.as_secs_f64()
    );
    done.store(true, Ordering::Release);
    if let Some(t) = thread {
        t.join().unwrap();
    }
    let moved = start.elapsed();
    let rate = |d: Duration| n as f64 / d.as_secs_f64();
    println!(
        "n={n} split={split} drain/s={:.0} slowest-tenth/s={slowest:.0} export-only/s={:.0} \
         all-moved/s={:.0} written-B/instance={} main-MiB={} history-MiB={} {}",
        rate(drained),
        rate(exporting),
        rate(moved),
        (written() - before) / n as u64,
        size(&dir, false) >> 20,
        size(&dir, true) >> 20,
        locked(&store),
    );
    drop(store);
    if std::env::var_os("KEEP").is_none() {
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Completes every job there is.
fn complete_all(engine: &mut Engine) -> Vec<Event> {
    let mut events = Vec::new();
    loop {
        let (activated, jobs) = activate(engine);
        events.extend(activated);
        if jobs.is_empty() {
            return events;
        }
        for job in jobs {
            let command = Command::complete_job(job);
            events.extend(engine.apply_command_at(command, 3_000).unwrap());
        }
    }
}

/// Projects the queued `events`, `batch` at a time, while the mover counts what
/// it moves in `total_moved`.
fn backlog(store: &Arc<ReadStore>, total_moved: &AtomicUsize, events: &[Event], batch: usize) {
    let batch = if batch == 0 { events.len() } else { batch };
    let encoded: usize = events
        .iter()
        .map(|e| serde_json::to_vec(e).unwrap().len())
        .sum();
    let (cpu, start) = (thread_cpu(), Instant::now());
    let mut longest = Duration::ZERO;
    let mut sum = ExportStages::default();
    // Archives beside the projection, as in the server (#4495).
    let captured = Arc::new(AtomicU64::new(0));
    let observed = Arc::clone(&captured);
    let worker = store
        .start_capture_worker(Box::new(move |took| {
            observed.fetch_add(took.as_nanos() as u64, Ordering::Relaxed);
        }))
        .unwrap();
    let mut left = events.len();
    for part in events.chunks(batch) {
        let refs: Vec<_> = part.iter().collect();
        store.export_at_deferring_capture(None, &refs).unwrap();
        let stages = store.last_export_stages();
        sum.lock_wait += stages.lock_wait;
        sum.apply += stages.apply;
        sum.commit += stages.commit;
        sum.after += stages.after;
        longest = longest.max(stages.apply + stages.commit + stages.after);
        left -= part.len();
        store.set_projection_behind(left > 0);
    }
    // Read before the mover can go on with what is left.
    let moved = total_moved.load(Ordering::Relaxed);
    let (took, cpu) = (start.elapsed(), thread_cpu().saturating_sub(cpu));
    let capture = Duration::from_nanos(captured.load(Ordering::Relaxed));
    drop(worker);
    let secs = took.as_secs_f64();
    let per_event = |d: Duration| d.as_secs_f64() * 1e3 / events.len() as f64;
    println!(
        "events={} bytes/event={} batch={batch} events/s={:.0} waited={:.1}% \
         longest-hold={longest:.2?} moved/s={:.0} ms/event: cpu={:.4} apply={:.4} \
         commit={:.4} after={:.4} capture={:.4} {}",
        events.len(),
        encoded / events.len(),
        events.len() as f64 / secs,
        100.0 * sum.lock_wait.as_secs_f64() / secs,
        moved as f64 / secs,
        per_event(cpu),
        per_event(sum.apply),
        per_event(sum.commit),
        per_event(sum.after),
        per_event(capture),
        locked(store),
    );
}

/// Creates and completes `rate` instances a second until there were `n`, with
/// one export for all that is due, at most every [`TICK`].
fn steady(
    store: &Arc<ReadStore>,
    total_moved: &AtomicUsize,
    engine: &mut Engine,
    create: &dyn Fn(&mut Engine) -> Vec<Event>,
    n: usize,
    rate: usize,
) {
    const TICK: Duration = Duration::from_millis(20);
    let worker = store.start_capture_worker(Box::new(|_| {})).unwrap();
    let (start, mut completed) = (Instant::now(), 0);
    let (mut lags, mut lock_wait) = (Vec::new(), Duration::ZERO);
    let mut half = 0;
    while completed < n {
        let due = ((start.elapsed().as_secs_f64() * rate as f64) as usize).min(n);
        if due == completed {
            std::thread::sleep(TICK);
            continue;
        }
        // When the oldest of them was due.
        let oldest = Duration::from_secs_f64((completed + 1) as f64 / rate as f64);
        let mut events = Vec::new();
        for _ in completed..due {
            events.extend(create(engine));
        }
        events.extend(complete_all(engine));
        store
            .export_at_deferring_capture(None, &events.iter().collect::<Vec<_>>())
            .unwrap();
        lock_wait += store.last_export_stages().lock_wait;
        lags.push(start.elapsed().saturating_sub(oldest));
        completed = due;
        if completed < n / 2 {
            half = completed - total_moved.load(Ordering::Relaxed).min(completed);
        }
        std::thread::sleep(TICK);
    }
    let moved = total_moved.load(Ordering::Relaxed);
    let secs = start.elapsed().as_secs_f64();
    drop(worker);
    lags.sort_unstable();
    println!(
        "rate={rate} projected/s={:.0} moved/s={:.0} waiting: half-way={half} end={} \
         lag: p50={:.1?} p99={:.1?} max={:.1?} projection-waited={:.1}% {}",
        n as f64 / secs,
        moved as f64 / secs,
        n - moved.min(n),
        lags[lags.len() / 2],
        lags[lags.len() * 99 / 100],
        lags[lags.len() - 1],
        100.0 * lock_wait.as_secs_f64() / secs,
        locked(store),
    );
}

/// CPU time of this thread so far; 0 where the system does not tell.
fn thread_cpu() -> Duration {
    let ns = std::fs::read_to_string("/proc/thread-self/schedstat")
        .ok()
        .and_then(|s| s.split_whitespace().next()?.parse().ok());
    Duration::from_nanos(ns.unwrap_or(0))
}

fn activate(engine: &mut Engine) -> (Vec<Event>, Vec<u64>) {
    let command = Command::ActivateJobs {
        job_type: "job".to_string(),
        worker: "w".to_string(),
        max_jobs: BATCH,
        timeout: 60_000,
        now: 2_000,
        fetch_variables: Vec::new(),
        with_lease: false,
    };
    let events = engine.apply_command_at(command, 2_000).unwrap();
    let jobs = events
        .iter()
        .filter_map(|e| match e {
            Event::JobActivated { job_key, .. } => Some(*job_key),
            _ => None,
        })
        .collect();
    (events, jobs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rate_of_zero_is_rejected() {
        assert!(mode(Some("rate=0")).is_err());
        let rate = NonZeroUsize::new(150).unwrap();
        assert_eq!(mode(Some("rate=150")), Ok(Mode::Steady(rate)));
        assert_eq!(mode(Some("0")), Ok(Mode::Backlog(0)));
        assert_eq!(mode(None), Ok(Mode::UpFront));
    }
}
