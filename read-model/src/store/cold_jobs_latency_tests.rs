//! Job search latency during a cold-job backlog move (#4340, #4322).
//!
//! Reproduces the post-upgrade shape: a store with many finished jobs and no
//! `jobs_cold` rows. One thread drains the backlog the way the server's
//! archiver does (`COLD_JOB_BATCH` jobs per write transaction); two others run
//! job searches meanwhile (shared `conn` and pooled read-only connection, each
//! in its own thread) and records, per search, how long it waited for the
//! shard's `conn` mutex and how long the query itself took. The drain runs
//! twice: back to back (before #4327) and paced by [`ColdJobPacing::DEFAULT`]
//! (after #4327).
//!
//! The full measurement is `#[ignore]`d (1M jobs, about a minute per run):
//!
//! ```text
//! cd read-model && NANOBPMN_COLD_JOB_LATENCY_JOBS=1000000 \
//!   cargo test --release cold_job_backlog_latency_report -- --ignored --nocapture
//! ```
//!
//! Results are recorded in `docs/upgrading/cold-job-backlog.md`. The
//! non-ignored smoke test runs the same harness on a small store so it
//! cannot rot; it asserts only correctness, never timings.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use rusqlite::params;

use super::{COLD_JOB_BATCH, ColdJobPacing, ReadStore};

/// Jobs per process instance in the seeded store.
const JOBS_PER_INSTANCE: i64 = 10;

/// A temporary on-disk store (the backlog shape needs a real file: WAL,
/// page cache misses), removed on drop.
struct TempStore {
    store: Arc<ReadStore>,
    path: std::path::PathBuf,
}

impl Drop for TempStore {
    fn drop(&mut self) {
        // `ReadStore::open` also creates the sibling terminal archive; remove
        // it (and both files' WAL sidecars) too.
        let archive = ReadStore::terminal_archive_path(&self.path);
        for base in [&self.path, &archive] {
            for suffix in ["", "-wal", "-shm"] {
                let mut p = base.clone().into_os_string();
                p.push(suffix);
                let _ = std::fs::remove_file(p);
            }
        }
    }
}

/// A store holding `jobs` COMPLETED jobs, all ended long ago, and no
/// `jobs_cold` rows.
fn seed(jobs: i64, tag: &str) -> TempStore {
    let path = std::env::temp_dir().join(format!(
        "nanobpmn-cold-latency-{}-{tag}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    let store = Arc::new(ReadStore::open(Some(&path)).unwrap());
    // File-backed, so `with_read_conn` uses the read-only pool (the REST
    // job-search path), not the `conn` fallback.
    assert!(store.read_pool.is_some());
    {
        let mut conn = store.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                     job_type, state, retries, process_definition_id, \
                     process_definition_key, end_ms) \
                     VALUES (?1, ?2, ?1 + 1, 'task', 'work', 4, 3, 'p', '1', 1000)",
                )
                .unwrap();
            for key in 0..jobs {
                stmt.execute(params![
                    key * 2 + 1,
                    1_000_000_000 + key / JOBS_PER_INSTANCE
                ])
                .unwrap();
            }
        }
        tx.commit().unwrap();
    }
    TempStore { store, path }
}

/// Latency samples of one search kind, in microseconds.
#[derive(Default)]
struct Samples(Vec<u64>);

impl Samples {
    fn push(&mut self, d: Duration) {
        self.0
            .push(u64::try_from(d.as_micros()).unwrap_or(u64::MAX));
    }

    fn pct(&self, p: usize) -> Duration {
        let mut v = self.0.clone();
        v.sort_unstable();
        match v.len() {
            0 => Duration::ZERO,
            n => Duration::from_micros(v[(n - 1) * p / 100]),
        }
    }

    fn summary(&self) -> String {
        format!(
            "n={:>6} p50={:>9.1?} p99={:>9.1?} max={:>9.1?}",
            self.0.len(),
            self.pct(50),
            self.pct(99),
            self.pct(100)
        )
    }
}

struct Report {
    moved: usize,
    drain: Duration,
    /// `jobs_of_instance` end to end, the API's job search by instance.
    search: Samples,
    /// Time a search waited for the `conn` mutex.
    lock_wait: Samples,
    /// Time the same search's query took once it held the mutex.
    query: Samples,
    /// The same count through [`ReadStore::with_read_conn`]: the pooled
    /// read-only WAL connection `POST /v2/jobs/search` uses on a file-backed
    /// store (the `conn` mutex path above is the shared-connection control).
    pooled: Samples,
}

const COUNT_SQL: &str = "SELECT (SELECT COUNT(*) FROM jobs WHERE instance_key = ?1) \
                         + (SELECT COUNT(*) FROM jobs_cold WHERE instance_key = ?1)";

/// Drains the whole backlog in `COLD_JOB_BATCH` batches, pausing between
/// batches per `pacing` (`None`: back to back), while a reader searches.
fn measure(jobs: i64, pacing: Option<ColdJobPacing>, tag: &str) -> Report {
    let tmp = seed(jobs, tag);
    let instances = (jobs / JOBS_PER_INSTANCE).max(1);
    let done = Arc::new(AtomicBool::new(false));
    // Drain + two independent readers: the shared-connection reader and the
    // pooled reader each run their own loop, so a stall on the `conn` mutex
    // never pauses the pooled probes.
    let start = Arc::new(Barrier::new(3));
    let expected = JOBS_PER_INSTANCE.min(jobs);
    let instance_of = move |i: i64| 1_000_000_000 + (i * 7_919) % instances;

    let reader = {
        let store = Arc::clone(&tmp.store);
        let done = Arc::clone(&done);
        let start = Arc::clone(&start);
        std::thread::spawn(move || {
            let (mut search, mut lock_wait, mut query) =
                (Samples::default(), Samples::default(), Samples::default());
            let mut i: i64 = 0;
            loop {
                // Deterministic spread over the instances.
                let instance = instance_of(i);
                i += 1;
                let t = Instant::now();
                let rows = store.jobs_of_instance(instance as u64);
                search.push(t.elapsed());
                assert_eq!(rows.len() as i64, expected);

                // The same search split into lock wait and query work.
                let t = Instant::now();
                let conn = store.conn.lock().unwrap();
                lock_wait.push(t.elapsed());
                let t = Instant::now();
                let n: i64 = conn
                    .query_row(COUNT_SQL, params![instance], |r| r.get(0))
                    .unwrap();
                query.push(t.elapsed());
                drop(conn);
                assert_eq!(n, expected);
                // Handshake: the drain starts only after each reader's first
                // full search, so every run checks at least one result.
                if i == 1 {
                    start.wait();
                }
                if done.load(Ordering::Acquire) {
                    break;
                }
            }
            (search, lock_wait, query)
        })
    };

    // The production REST path (the pooled read-only connection), in its own
    // thread so it samples the whole drain window independently.
    let pooled_reader = {
        let store = Arc::clone(&tmp.store);
        let done = Arc::clone(&done);
        let start = Arc::clone(&start);
        std::thread::spawn(move || {
            let mut pooled = Samples::default();
            let mut i: i64 = 0;
            loop {
                let instance = instance_of(i);
                i += 1;
                let t = Instant::now();
                let n: i64 = store
                    .with_read_conn(|c| {
                        c.query_row(COUNT_SQL, params![instance], |r| r.get(0))
                            .map_err(crate::query::ReadModelError::Sqlite)
                    })
                    .unwrap();
                pooled.push(t.elapsed());
                assert_eq!(n, expected);
                if i == 1 {
                    start.wait();
                }
                if done.load(Ordering::Acquire) {
                    break;
                }
            }
            pooled
        })
    };

    start.wait();
    let began = Instant::now();
    let mut moved = 0usize;
    loop {
        let t = Instant::now();
        let n = tmp
            .store
            .archive_cold_jobs(u64::MAX, COLD_JOB_BATCH)
            .unwrap();
        moved += n;
        if n < COLD_JOB_BATCH {
            break;
        }
        if let Some(p) = pacing {
            std::thread::sleep(p.pause_after(t.elapsed()));
        }
    }
    let drain = began.elapsed();
    done.store(true, Ordering::Release);
    let (search, lock_wait, query) = reader.join().unwrap();
    let pooled = pooled_reader.join().unwrap();
    Report {
        moved,
        drain,
        search,
        lock_wait,
        query,
        pooled,
    }
}

fn print(label: &str, r: &Report) {
    println!("{label}: moved {} jobs in {:.1?}", r.moved, r.drain);
    println!("  search    {}", r.search.summary());
    println!("  lock wait {}", r.lock_wait.summary());
    println!("  query     {}", r.query.summary());
    println!("  pooled    {}", r.pooled.summary());
}

#[test]
fn cold_job_backlog_harness_drains_the_whole_backlog_while_searching() {
    let jobs = 3 * COLD_JOB_BATCH as i64 + 7;
    for (pacing, tag) in [
        (None, "smoke-unpaced"),
        (Some(ColdJobPacing::DEFAULT), "smoke-paced"),
    ] {
        let r = measure(jobs, pacing, tag);
        assert_eq!(r.moved as i64, jobs);
        assert!(!r.search.0.is_empty() && !r.query.0.is_empty() && !r.pooled.0.is_empty());
    }
}

#[test]
#[ignore = "measurement (#4340): 1M jobs, run with --release --ignored --nocapture"]
fn cold_job_backlog_latency_report() {
    let jobs: i64 = std::env::var("NANOBPMN_COLD_JOB_LATENCY_JOBS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);
    for (pacing, label) in [
        (None, "unpaced (before #4327)"),
        (
            Some(ColdJobPacing::DEFAULT),
            "paced (ColdJobPacing::DEFAULT)",
        ),
    ] {
        let r = measure(
            jobs,
            pacing,
            if pacing.is_some() { "paced" } else { "unpaced" },
        );
        assert_eq!(r.moved as i64, jobs);
        print(label, &r);
    }
    // Baseline: the same searches with no move running.
    let tmp = seed(jobs, "idle");
    let mut idle = Samples::default();
    for i in 0..10_000i64 {
        let t = Instant::now();
        let _ = tmp.store.jobs_of_instance(
            (1_000_000_000 + (i * 7_919) % (jobs / JOBS_PER_INSTANCE).max(1)) as u64,
        );
        idle.push(t.elapsed());
    }
    println!("idle (no move): search {}", idle.summary());
}
