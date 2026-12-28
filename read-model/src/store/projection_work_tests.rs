//! What one event costs to project does not grow with the store (#4571).
//!
//! A partition's projection thread keeps up with a steady load only while the
//! cost of an event stays flat. Three things made it rise as the store grew:
//! the projection's page cache was SQLite's 2 MiB default, every terminal
//! capture hold emptied that cache by committing on another connection, and
//! statement journals above 64 KiB moved to a temporary file, which every later
//! statement of the batch then wrote its pages to.
//!
//! These guards count work (page-cache misses, journal files opened), never
//! time, for the same batches on a small and on a grown store.

use std::cell::Cell;
use std::os::raw::{c_char, c_int};
use std::sync::OnceLock;

use nanobpmn_engine_core::Event;
use rusqlite::{Connection, ffi};

use super::ReadStore;
use super::statement_cache_tests::{Load, export};

/// Service-task instances per round. One round exports as one batch.
const SERVICES: usize = 50;
/// Rounds that grow the store well past SQLite's 2 MiB default cache.
const GROW: usize = 80;
/// Rounds measured at each size.
const MEASURE: usize = 8;

thread_local! {
    static STATEMENT_JOURNALS: Cell<usize> = const { Cell::new(0) };
}

type XOpen = unsafe extern "C" fn(
    *mut ffi::sqlite3_vfs,
    ffi::sqlite3_filename,
    *mut ffi::sqlite3_file,
    c_int,
    *mut c_int,
) -> c_int;
static REAL_OPEN: OnceLock<XOpen> = OnceLock::new();

unsafe extern "C" fn counting_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    if flags & ffi::SQLITE_OPEN_SUBJOURNAL != 0 {
        STATEMENT_JOURNALS.with(|c| c.set(c.get() + 1));
    }
    match REAL_OPEN.get() {
        // SAFETY: the arguments are SQLite's own, passed through unchanged.
        Some(open) => unsafe { open(vfs, name, file, flags, out) },
        None => ffi::SQLITE_CANTOPEN,
    }
}

/// Makes the default VFS count, per thread, the statement-journal files it
/// opens. Everything else is the platform's VFS, so other tests of the process
/// are unaffected.
fn count_statement_journal_files() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        // SAFETY: the copied VFS struct is leaked, so it outlives every
        // connection, and `REAL_OPEN` is set before SQLite can call the copy.
        unsafe {
            let real = ffi::sqlite3_vfs_find(std::ptr::null());
            assert!(!real.is_null());
            let mut vfs = Box::new(std::ptr::read(real));
            REAL_OPEN.set(vfs.xOpen.unwrap()).unwrap();
            vfs.zName = c"nano-counting".as_ptr().cast::<c_char>();
            vfs.pNext = std::ptr::null_mut();
            vfs.xOpen = Some(counting_open);
            assert_eq!(ffi::sqlite3_vfs_register(Box::leak(vfs), 1), ffi::SQLITE_OK);
        }
    });
}

/// Pages `conn` had to read because its cache lacked them, since the last call.
fn cache_misses(conn: &Connection) -> usize {
    let (mut misses, mut high) = (0, 0);
    // SAFETY: the handle is live for the call and both out-pointers are valid.
    let rc = unsafe {
        ffi::sqlite3_db_status(
            conn.handle(),
            ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut misses,
            &mut high,
            1,
        )
    };
    assert_eq!(rc, ffi::SQLITE_OK);
    usize::try_from(misses).unwrap()
}

struct Work {
    events: usize,
    projection_misses: usize,
    capture_misses: usize,
    journal_files: usize,
}

impl Work {
    fn misses_per_1000(&self) -> usize {
        self.projection_misses * 1000 / self.events
    }
}

/// Projects `rounds` batches as the exporter does, with paced captures.
fn project(store: &ReadStore, load: &mut Load, rounds: usize) -> Work {
    let capture_misses = || {
        let slot = store.capture_conn.0.lock().unwrap();
        slot.as_ref().map_or(0, |c| cache_misses(&c.conn))
    };
    cache_misses(&store.conn.lock().unwrap());
    capture_misses();
    STATEMENT_JOURNALS.with(|c| c.set(0));
    let mut events = 0;
    for _ in 0..rounds {
        let batch = load.round(SERVICES);
        let refs: Vec<&Event> = batch.iter().collect();
        store.export_at_deferring_capture(None, &refs).unwrap();
        store.pace_terminal_captures(false).unwrap();
        events += refs.len();
    }
    Work {
        events,
        projection_misses: cache_misses(&store.conn.lock().unwrap()),
        capture_misses: capture_misses(),
        journal_files: STATEMENT_JOURNALS.with(Cell::get),
    }
}

#[test]
fn work_per_event_does_not_grow_with_the_store() {
    count_statement_journal_files();
    let dir = tempfile_dir();
    let store = ReadStore::open(Some(&dir.0.join("read-model.sqlite"))).unwrap();
    let (mut load, deployed) = Load::new();
    export(&store, &deployed);
    // Past the first capture, which opens its connection.
    project(&store, &mut load, 4);

    let small = project(&store, &mut load, MEASURE);
    project(&store, &mut load, GROW);
    let large = project(&store, &mut load, MEASURE);
    assert!(small.events > 1000, "{} events", small.events);
    assert_eq!(
        (small.journal_files, large.journal_files),
        (0, 0),
        "a statement journal moved to a temporary file"
    );
    // The working set fits the cache, and no capture hold empties it.
    assert!(
        small.misses_per_1000() < 50 && large.misses_per_1000() < 50,
        "the projection re-reads pages it should have cached: {} then {} per 1000 events",
        small.misses_per_1000(),
        large.misses_per_1000()
    );
    // A capture reads the projection's new pages afresh, but keeps the archive's.
    let capture = large.capture_misses * 1000 / large.events;
    assert!(
        capture < 160,
        "a capture re-reads the archive's pages: {capture} misses per 1000 events"
    );
}

/// The journal guard counts: SQLite's defaults do spill the same batches.
#[test]
fn the_statement_journal_guard_sees_a_spill() {
    count_statement_journal_files();
    let dir = tempfile_dir();
    let store = ReadStore::open(Some(&dir.0.join("read-model.sqlite"))).unwrap();
    store
        .conn
        .lock()
        .unwrap()
        .pragma_update(None, "temp_store", "FILE")
        .unwrap();
    let (mut load, deployed) = Load::new();
    export(&store, &deployed);
    assert!(project(&store, &mut load, 8).journal_files > 0);
}

struct Dir(std::path::PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn tempfile_dir() -> Dir {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("nanobpmn-work-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    Dir(dir)
}
