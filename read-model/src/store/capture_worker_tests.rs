//! The dedicated terminal-capture worker (#4495): it archives without another
//! export or prune pass, and whoever projects never captures.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use nanobpmn_engine_core::{Event, Value};

use super::{
    ReadStore, RetentionSweep, TERMINAL_CAPTURE_EXPORT_HOLDS, TERMINAL_CAPTURE_HOLD_INSTANCES,
    TERMINAL_CAPTURE_HOLD_ROWS,
};

const DEADLINE: Duration = Duration::from_secs(120);

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "nanobpm-capture-worker-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn open(&self) -> Arc<ReadStore> {
        Arc::new(ReadStore::open(Some(&self.0.join("read-model.sqlite"))).unwrap())
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn completes(key: u64) -> [Event; 2] {
    [
        Event::ProcessInstanceCreated {
            instance_key: key,
            process_id: "p".to_string(),
            variables: BTreeMap::new(),
            created_at: 1,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 1,
            version: 1,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        },
        Event::ProcessInstanceCompleted { instance_key: key },
    ]
}

/// Projects without capturing, as the exporter does.
fn project(store: &ReadStore, events: &[Event]) {
    let events: Vec<&Event> = events.iter().collect();
    store.export_at_deferring_capture(None, &events).unwrap();
}

fn archived_at(archive: &Path) -> usize {
    let count = || -> rusqlite::Result<i64> {
        rusqlite::Connection::open_with_flags(archive, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?
            .query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))
    };
    // Not created before the first capture.
    usize::try_from(count().unwrap_or(0)).unwrap()
}

fn archived(store: &ReadStore) -> usize {
    archived_at(store.terminal_archive().unwrap())
}

fn eventually(what: &str, done: impl Fn() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < DEADLINE, "never happened: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A worker that reports each hold it ran.
fn start(store: &Arc<ReadStore>) -> (super::CaptureWorker, mpsc::Receiver<Duration>) {
    let (tx, holds) = mpsc::channel();
    let worker = store
        .start_capture_worker(Box::new(move |took| {
            let _ = tx.send(took);
        }))
        .unwrap()
        .expect("the store has an archive");
    (worker, holds)
}

/// The second limit of #4495: a capture of more rows than one export's holds
/// copy, left queued by an earlier process, finishes on an idle store.
#[test]
fn a_restarted_idle_store_finishes_a_capture_larger_than_one_exports_holds() {
    let rows = TERMINAL_CAPTURE_HOLD_ROWS * TERMINAL_CAPTURE_EXPORT_HOLDS + 1;
    let dir = Dir::new("restart");
    let store = dir.open();
    let [created, completed] = completes(10);
    let variables = (0..rows)
        .map(|i| (format!("v{i}"), Value::Int(1)))
        .collect();
    let filled = Event::VariablesUpdated {
        instance_key: 10,
        variables,
    };
    project(&store, &[created, filled, completed]);
    drop(store);

    let store = dir.open();
    let (_worker, holds) = start(&store);
    eventually("the capture is complete", || !store.captures_pending());
    assert_eq!(archived(&store), 1);
    let copied: i64 = rusqlite::Connection::open(store.terminal_archive().unwrap())
        .unwrap()
        .query_row("SELECT COUNT(*) FROM variables", [], |r| r.get(0))
        .unwrap();
    assert_eq!(copied, rows as i64);
    assert!(
        holds.try_iter().count() > TERMINAL_CAPTURE_EXPORT_HOLDS,
        "the capture stays split into bounded holds"
    );
}

/// The worker reports its last hold before it stops counting as pending, so
/// whoever waits for the captures has also seen every report.
#[test]
fn captures_stay_pending_until_the_last_hold_is_reported() {
    let dir = Dir::new("reported");
    let store = dir.open();
    project(&store, &completes(1));
    let (tx, reported) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let _worker = store
        .start_capture_worker(Box::new(move |_| {
            let _ = tx.send(());
            let _ = released.recv();
        }))
        .unwrap()
        .expect("the store has an archive");
    // Dropped before the worker, so a failure here does not block its thread.
    let release = release;
    reported.recv_timeout(DEADLINE).unwrap();
    assert_eq!(archived(&store), 1);
    assert!(store.captures_pending(), "done before the hold is reported");
    drop(release);
    eventually("the worker is idle", || !store.captures_pending());
}

/// An idle worker wakes for a projected completion, and for a write to the
/// queue that no projected batch announces.
#[test]
fn an_idle_worker_wakes_when_a_capture_is_queued() {
    let dir = Dir::new("wake");
    let store = dir.open();
    let (_worker, _holds) = start(&store);
    eventually("the worker is idle", || !store.captures_pending());
    project(&store, &completes(1));
    eventually("the completion is archived", || archived(&store) == 1);
    eventually("the worker is idle again", || !store.captures_pending());

    // The worker cannot finish looking while the connection is held.
    let conn = store.conn.lock().unwrap();
    conn.execute("UPDATE terminal_capture SET key = key", [])
        .unwrap();
    assert!(store.captures_pending(), "the write did not wake it");
    drop(conn);
    eventually("the worker looked", || !store.captures_pending());
}

/// A sweep that finds the archive recreated makes every finished capture stale
/// without writing the queue. That wakes an idle worker too, which archives
/// them again, so a later sweep can evict. Unix only: Windows cannot replace
/// the archive while the store has it open.
#[cfg(unix)]
#[test]
fn an_idle_worker_redoes_captures_a_sweep_invalidated() {
    let dir = Dir::new("invalidated");
    let store = dir.open();
    let (_worker, _holds) = start(&store);
    project(&store, &completes(1));
    project(&store, &completes(2));
    eventually("the worker is idle", || !store.captures_pending());
    assert_eq!(archived(&store), 2);

    // A new archive file: the same schema, no rows and no capture epoch.
    let archive = store.terminal_archive().unwrap().to_path_buf();
    let fresh = Dir::new("invalidated-fresh");
    let other = fresh.open();
    project(&other, &completes(1));
    other.drain_terminal_captures(usize::MAX).unwrap();
    let new = other.terminal_archive().unwrap().to_path_buf();
    drop(other);
    rusqlite::Connection::open(&new)
        .unwrap()
        .execute_batch("DELETE FROM process_instances; DELETE FROM meta;")
        .unwrap();
    for sidecar in ["-wal", "-shm"] {
        let mut path = archive.clone().into_os_string();
        path.push(sidecar);
        let _ = std::fs::remove_file(path);
    }
    std::fs::rename(&new, &archive).unwrap();
    assert_eq!(archived(&store), 0);

    let evicted = store.prune_terminal_instances(1, 0).unwrap();
    assert_eq!(evicted.count, 0, "evicted against a recreated archive");
    eventually("both are archived again", || archived(&store) == 2);
    eventually("the worker is idle again", || !store.captures_pending());
    assert_eq!(store.prune_terminal_instances(1, 0).unwrap().count, 1);
}

/// The first limit of #4495: with a worker, neither an export (of any kind)
/// nor a retention sweep runs a capture hold. The sweep keeps what is not
/// archived yet and says so.
#[test]
fn exports_and_sweeps_leave_captures_to_the_worker() {
    let dir = Dir::new("inline");
    let store = dir.open();
    store.set_projection_behind(true);
    let (worker, _holds) = start(&store);
    let few = TERMINAL_CAPTURE_HOLD_INSTANCES;
    let events: Vec<Event> = (1..=few as u64).flat_map(completes).collect();
    // The worker defers so few while the projection is behind, so whatever
    // is archived here, the caller archived.
    store.export(&events.iter().collect::<Vec<_>>()).unwrap();
    assert_eq!(archived(&store), 0, "the export captured");
    let mut sweep = RetentionSweep::new(usize::MAX);
    while !sweep.is_done() {
        store.prune_terminal_step(1, &mut sweep).unwrap();
    }
    assert_eq!(archived(&store), 0, "the sweep captured");
    assert!(sweep.kept_uncaptured());
    assert_eq!(store.instance_count(), few);

    store.set_projection_behind(false);
    eventually("everything is archived", || archived(&store) == few);
    drop(worker);

    // Without a worker the export captures again.
    store
        .export(&completes(1_000).iter().collect::<Vec<_>>())
        .unwrap();
    assert_eq!(archived(&store), few + 1);
}

/// A caller already waiting for the write lock, as a projection does, goes
/// before the worker's next hold.
#[test]
fn a_waiting_projection_goes_before_the_next_hold() {
    let dir = Dir::new("yield");
    let store = dir.open();
    let events: Vec<Event> = (1..=2 * TERMINAL_CAPTURE_HOLD_INSTANCES as u64)
        .flat_map(completes)
        .collect();
    project(&store, &events);
    let held = store.write_lock.lock().unwrap();
    std::thread::scope(|s| {
        let blocked = store.write_lock.blocked();
        let projection = s.spawn(|| {
            let _write = store.write_lock.lock().unwrap();
            archived(&store)
        });
        eventually("the projection waits", || {
            store.write_lock.blocked() > blocked
        });
        let (_worker, holds) = start(&store);
        // Long enough for the worker to want its first hold.
        std::thread::sleep(2 * super::CAPTURE_IDLE);
        assert_eq!(holds.try_iter().count(), 0);
        drop(held);
        assert_eq!(projection.join().unwrap(), 0, "a hold went first");
        eventually("the captures go on", || !store.captures_pending());
    });
    assert_eq!(archived(&store), 2 * TERMINAL_CAPTURE_HOLD_INSTANCES);
}

/// A capture that fails stays queued and is retried without a new batch.
#[test]
fn a_failed_capture_is_retried_on_an_idle_store() {
    let dir = Dir::new("retry");
    let store = dir.open();
    project(&store, &completes(1));
    let archive = store.terminal_archive().unwrap().to_path_buf();
    let aside = dir.0.join("aside");
    std::fs::rename(&archive, &aside).unwrap();
    // SQLite cannot open a directory.
    std::fs::create_dir(&archive).unwrap();
    let (_worker, holds) = start(&store);
    std::thread::sleep(2 * super::CAPTURE_IDLE);
    assert!(store.captures_pending());
    assert_eq!(holds.try_iter().count(), 0);
    std::fs::remove_dir(&archive).unwrap();
    std::fs::rename(&aside, &archive).unwrap();
    eventually("the capture is retried", || archived(&store) == 1);
}

/// One worker per store. Dropping it ends its thread, also while the
/// projection is behind, and another can then take over.
#[test]
fn a_store_has_one_worker_and_dropping_it_stops_it() {
    let dir = Dir::new("stop");
    let store = dir.open();
    store.set_projection_behind(true);
    let (worker, holds) = start(&store);
    assert!(
        store
            .start_capture_worker(Box::new(|_| {}))
            .unwrap()
            .is_none()
    );
    drop(worker);
    assert_eq!(
        holds.recv_timeout(DEADLINE),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "the thread still runs"
    );
    assert_eq!(Arc::strong_count(&store), 1);
    project(&store, &completes(1));
    assert!(!store.captures_pending(), "nobody captures");
    let (worker, _holds) = start(&store);
    eventually("the next worker archives", || archived(&store) == 1);
    eventually("the next worker is idle", || !store.captures_pending());
    let finished = store.captures_finished();
    assert!(finished > 0, "a finished hold is counted");
    drop(worker);
    let (_worker, _holds) = start(&store);
    assert_eq!(
        store.captures_finished(),
        finished,
        "the count started over"
    );

    let in_memory = Arc::new(ReadStore::open(None).unwrap());
    let none = in_memory.start_capture_worker(Box::new(|_| {})).unwrap();
    assert!(none.is_none(), "no archive, no worker");
}
