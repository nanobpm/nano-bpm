//! Drains a backlog through the read model and reports what it cost, with or
//! without separate history files (ADR 0075,
//! <https://github.com/nanobpm/nano-bpm/issues/4593>).
//!
//! `cargo run --release --example history_drain -- <instances> <off|split> [batch]`
//!
//! With `batch`, the projection is behind from the start (#4974): all events of
//! the drain are queued first and projected in batches of that many (`0`: all
//! that is queued), and the result says how the projection and the mover share
//! the write lock.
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
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use nanobpmn_engine_core::{Command, Engine, Event, ProcessBuilder, Value};
use nanobpmn_read_model::ReadStore;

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

/// Moves what is completed until nothing is left and `done` is set. When the
/// projection is what is measured (`batch` is given), `done` alone ends it.
fn mover(store: &ReadStore, done: &AtomicBool) {
    loop {
        let last = done.load(Ordering::Acquire);
        // BEGIN split
        let backlog = std::env::args().nth(3).is_some();
        while store.move_completed_sharing().unwrap().moved > 0 {
            if backlog && done.load(Ordering::Acquire) {
                return;
            }
        }
        // END split
        let _ = store;
        if last {
            return;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn main() {
    let n: usize = std::env::args().nth(1).unwrap().parse().unwrap();
    let split = std::env::args().nth(2).as_deref() == Some("split");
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
    let mut events = Vec::new();
    let began = Instant::now();
    for i in 1..=n {
        let command = Command::create_instance_with("bench", variables.clone());
        events.extend(engine.apply_command_at(command, 1_000).unwrap());
        if i % BATCH == 0 || i == n {
            export(&store, &events);
            events.clear();
        }
    }

    eprintln!("created after {:?}", began.elapsed());

    let done = Arc::new(AtomicBool::new(false));
    let thread = split.then(|| {
        let (store, done) = (Arc::clone(&store), Arc::clone(&done));
        std::thread::spawn(move || mover(&store, &done))
    });
    if let Some(batch) = std::env::args().nth(3) {
        backlog(&store, &mut engine, batch.parse().unwrap());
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
         all-moved/s={:.0} written-B/instance={} main-MiB={} history-MiB={}",
        rate(drained),
        rate(exporting),
        rate(moved),
        (written() - before) / n as u64,
        size(&dir, false) >> 20,
        size(&dir, true) >> 20,
    );
    drop(store);
    if std::env::var_os("KEEP").is_none() {
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Completes every job, then projects the queued events `batch` at a time.
fn backlog(store: &ReadStore, engine: &mut Engine, batch: usize) {
    let mut events = Vec::new();
    loop {
        let (activated, jobs) = activate(engine);
        events.extend(activated);
        if jobs.is_empty() {
            break;
        }
        for job in jobs {
            let command = Command::complete_job(job);
            events.extend(engine.apply_command_at(command, 3_000).unwrap());
        }
    }
    let batch = if batch == 0 { events.len() } else { batch };
    let hot = || store.instance_count();
    let (before, start) = (hot(), Instant::now());
    let (mut waited, mut longest) = (Duration::ZERO, Duration::ZERO);
    for part in events.chunks(batch) {
        export(store, part);
        let stages = store.last_export_stages();
        waited += stages.lock_wait;
        longest = longest.max(stages.apply + stages.commit + stages.after);
    }
    let took = start.elapsed();
    // Read before the mover can go on with what is left.
    let moved = before.saturating_sub(hot());
    let secs = took.as_secs_f64();
    println!(
        "events={} batch={batch} events/s={:.0} events/s-of-hold={:.0} waited={:.1}% \
         longest-hold={longest:?} moved/s={:.0}",
        events.len(),
        events.len() as f64 / secs,
        events.len() as f64 / (took - waited).as_secs_f64(),
        100.0 * waited.as_secs_f64() / secs,
        moved as f64 / secs,
    );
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
