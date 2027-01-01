//! Base copy (#4329): inventory, consistency at `B`, refusal of incomplete or
//! corrupt copies, and SQLite copies under the cold-jobs archiver.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use nanobpmn_engine_core::{Command, Event, ProcessBuilder, ProcessDefinition, Value};
use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::history::Scope;
use nanobpmn_read_model::history::copy::digest_files;
use nanobpmn_read_model::history::split::{LogRange, RetentionLimits, RetentionMode, SplitConfig};

use super::*;
use crate::journal::Journal;
use crate::seglog::{compact, write_snapshot};

pub(crate) fn demo() -> ProcessDefinition {
    ProcessBuilder::new("demo")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid demo process")
}

pub(crate) fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-basecopy-{tag}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// A loaded single-partition node directory: a compacted prefix (cold
/// archive), a snapshot, sealed segments and an active tail. The read model
/// projects every event but the last `unexported`.
pub(crate) struct Node {
    pub(crate) dir: PathBuf,
    journal: Journal,
    shared: Arc<SegShared>,
    store: ReadStore,
    pub(crate) events: Vec<Event>,
    exported: usize,
}

impl Node {
    pub(crate) fn loaded(tag: &str, unexported: usize) -> Self {
        Self::loaded_with(tag, unexported, |path| {
            ReadStore::open(Some(path)).expect("read model")
        })
    }

    fn loaded_with(tag: &str, unexported: usize, open: impl Fn(&Path) -> ReadStore) -> Self {
        let dir = temp_dir(tag);
        let (journal, recovery) = Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);
        let store = open(&dir.join("read-model.sqlite"));
        let mut node = Node {
            dir,
            journal,
            shared,
            store,
            events: Vec::new(),
            exported: 0,
        };
        node.apply(Command::DeployProcess(demo()));
        // Round 1: sealed, snapshotted and compacted into the cold archive.
        node.instances(10);
        node.checkpoint(true);
        // Round 2: sealed and snapshotted (the newest snapshot, C).
        node.instances(10);
        node.checkpoint(false);
        // Round 3: a sealed segment past C, then the active tail.
        node.instances(10);
        let _ = node.journal.snapshot_and_rotate().expect("rotate");
        node.instances(10);
        node.export_up_to(node.events.len() - unexported);
        node
    }

    fn apply(&mut self, command: Command) {
        let events = self.journal.apply_synced(command).expect("apply");
        self.events.extend(events.iter().cloned());
    }

    fn instances(&mut self, n: usize) {
        for _ in 0..n {
            self.apply(Command::create_instance("demo"));
        }
    }

    /// Snapshot + rotate, publishing the snapshot; with `compact_too` also
    /// compacts the covered prefix into the cold archive.
    fn checkpoint(&mut self, compact_too: bool) {
        let (snap, covered) = self.journal.snapshot_and_rotate().expect("rotate");
        write_snapshot(&self.dir, snap, covered).expect("write snapshot");
        // The read model must cover a snapshot before its prefix compacts.
        self.export_up_to(self.events.len());
        if compact_too {
            assert!(compact(&self.shared, covered) >= 1, "prefix compacted");
        }
    }

    fn export_up_to(&mut self, upto: usize) {
        let batch: Vec<&Event> = self.events[self.exported..upto].iter().collect();
        self.store.export(&batch).expect("export");
        self.exported = upto;
    }

    fn permit(&self) -> CheckpointPermit {
        self.shared.try_checkpoint_permit().expect("gate free")
    }

    fn sources(&self) -> BaseCopySources {
        BaseCopySources {
            read_model: self.dir.join("read-model.sqlite"),
            ..BaseCopySources::default()
        }
    }

    pub(crate) fn copy(&self, dest: &Path) -> io::Result<Manifest> {
        self.copy_with(dest, &self.sources(), &|_| {})
    }

    fn copy_with(
        &self,
        dest: &Path,
        sources: &BaseCopySources,
        stage: &dyn Fn(CopyStage),
    ) -> io::Result<Manifest> {
        create_base_copy(
            &self.shared,
            self.permit(),
            &self.store,
            dest,
            sources,
            stage,
        )
    }
}

/// Every table of a SQLite file, row by row, in a stable order.
pub(crate) fn dump_tables(db: &Path) -> Vec<(String, Vec<String>)> {
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    tables.retain(|t| !t.starts_with("sqlite_"));
    tables
        .into_iter()
        .map(|t| {
            let mut stmt = conn.prepare(&format!("SELECT * FROM \"{t}\"")).unwrap();
            let cols = stmt.column_count();
            let mut rows: Vec<String> = stmt
                .query_map([], |r| {
                    let mut row = Vec::with_capacity(cols);
                    for i in 0..cols {
                        let v: rusqlite::types::Value = r.get(i)?;
                        row.push(format!("{v:?}"));
                    }
                    Ok(row.join("|"))
                })
                .unwrap()
                .map(Result::unwrap)
                .collect();
            rows.sort();
            (t, rows)
        })
        .collect()
}

pub(crate) fn engine_json(engine: &Engine) -> serde_json::Value {
    serde_json::to_value(engine.snapshot()).unwrap()
}

#[test]
fn a_loaded_node_directory_holds_only_classified_files() {
    let node = Node::loaded("inventory", 0);
    let names: Vec<String> = fs::read_dir(&node.dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    // The fixture really has every journal shape the copy must handle.
    assert!(
        names.iter().any(|n| n.starts_with("journal.cold.")),
        "{names:?}"
    );
    assert!(
        names.iter().any(|n| n.starts_with("snapshot.")),
        "{names:?}"
    );
    assert!(
        names.iter().any(|n| n.starts_with("journal.seg.")),
        "{names:?}"
    );
    assert_eq!(unclassified(&node.dir).unwrap(), Vec::<String>::new());
}

#[test]
fn an_unclassified_file_fails_the_copy() {
    let node = Node::loaded("unknown-file", 0);
    fs::write(node.dir.join("mystery.dat"), b"?").unwrap();
    assert_eq!(unclassified(&node.dir).unwrap(), vec!["mystery.dat"]);
    let dest = temp_dir("unknown-file-dest");
    let err = node.copy(&dest).unwrap_err();
    assert!(err.to_string().contains("mystery.dat"), "{err}");
    assert!(verify_base_copy(&dest).is_err(), "no manifest was written");
}

#[test]
fn a_pending_read_model_reseed_refuses_the_copy() {
    let node = Node::loaded("reseed", 0);
    fs::write(node.dir.join(format!("{RESEED_PENDING_PREFIX}0.1")), b"x").unwrap();
    let dest = temp_dir("reseed-dest");
    let err = node.copy(&dest).unwrap_err();
    assert!(err.to_string().contains("refused"), "{err}");
}

#[test]
fn the_copy_needs_the_permit_of_the_journal_it_copies() {
    let node = Node::loaded("permit", 0);
    let other = SegShared::legacy(node.dir.join("other.jsonl"));
    let foreign = other.try_checkpoint_permit().unwrap();
    let err = create_base_copy(
        &node.shared,
        foreign,
        &node.store,
        &temp_dir("permit-dest"),
        &node.sources(),
        &|_| {},
    )
    .unwrap_err();
    assert!(err.to_string().contains("checkpoint permit"), "{err}");
}

/// The copy's engine and read model are the source's at `B = R`, even with
/// durable events past `R` that the read model has not projected yet.
#[test]
fn the_copy_recovers_the_source_state_at_the_base_position() {
    for unexported in [0, 7] {
        let node = Node::loaded(&format!("at-b-{unexported}"), unexported);
        let dest = temp_dir(&format!("at-b-{unexported}-dest"));
        let manifest = node.copy(&dest).unwrap();
        let b = (node.events.len() - unexported) as u64;
        assert_eq!(manifest.base_position, b);
        assert!(manifest.snapshot_covered > 0 && manifest.snapshot_covered <= b);

        let (engine, recovery, _) = recover_base_copy(&dest, None).unwrap();
        assert_eq!(recovery.total_events, b);
        let reference = Engine::replay(node.events[..b as usize].iter().cloned());
        assert_eq!(engine_json(&engine), engine_json(&reference), "engine at B");
        assert_eq!(
            dump_tables(&dest.join("read-model.sqlite")),
            dump_tables(&node.dir.join("read-model.sqlite")),
            "every read-model table, dates included"
        );
    }
}

#[test]
fn an_incomplete_or_corrupt_copy_is_refused() {
    let node = Node::loaded("refuse", 3);
    let dest = temp_dir("refuse-dest");
    let manifest = node.copy(&dest).unwrap();
    verify_base_copy(&dest).unwrap();

    // Corrupt: one flipped byte in the journal.
    let target = dest.join(ACTIVE_NAME);
    let mut bytes = fs::read(&target).unwrap();
    let last = bytes.len() - 2;
    bytes[last] ^= 0x01;
    fs::write(&target, &bytes).unwrap();
    assert!(matches!(
        verify_base_copy(&dest),
        Err(BaseCopyError::Corrupt(_))
    ));
    assert!(recover_base_copy(&dest, None).is_err());
    bytes[last] ^= 0x01;
    fs::write(&target, &bytes).unwrap();
    verify_base_copy(&dest).unwrap();

    // Corrupt: a listed file is missing.
    let snap = manifest
        .files
        .iter()
        .find(|f| f.path.starts_with("snapshot."))
        .unwrap();
    let saved = fs::read(dest.join(&snap.path)).unwrap();
    fs::remove_file(dest.join(&snap.path)).unwrap();
    assert!(matches!(
        verify_base_copy(&dest),
        Err(BaseCopyError::Corrupt(_))
    ));
    fs::write(dest.join(&snap.path), saved).unwrap();

    // Incomplete: the in-progress marker is back (cut off after the manifest).
    fs::write(dest.join(IN_PROGRESS_NAME), b"").unwrap();
    assert!(matches!(
        verify_base_copy(&dest),
        Err(BaseCopyError::Incomplete)
    ));
    assert!(matches!(
        startup_check(&dest, None),
        Err(BaseCopyError::Incomplete)
    ));
    fs::remove_file(dest.join(IN_PROGRESS_NAME)).unwrap();
    verify_base_copy(&dest).unwrap();

    // Incomplete: no manifest (the copy was cut off before its last step).
    fs::remove_file(dest.join(MANIFEST_NAME)).unwrap();
    assert!(matches!(
        verify_base_copy(&dest),
        Err(BaseCopyError::Incomplete)
    ));
    assert!(recover_base_copy(&dest, None).is_err());
}

#[test]
fn the_destination_must_be_empty() {
    let node = Node::loaded("dest-empty", 0);
    let dest = temp_dir("dest-empty-dest");
    fs::create_dir_all(&dest).unwrap();
    fs::write(dest.join("old"), b"x").unwrap();
    let err = node.copy(&dest).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
}

/// A destination inside a directory the copy reads (the journal directory or
/// an external source, also through a symlink alias) is refused before any
/// file is copied: the copy would otherwise read its own output.
#[test]
fn a_destination_inside_a_copied_source_is_refused() {
    let node = Node::loaded("nested-dest", 0);
    let ext = temp_dir("nested-dest-ext");
    fs::create_dir_all(&ext).unwrap();
    fs::write(ext.join("a"), b"x").unwrap();
    let alias = temp_dir("nested-dest-alias");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&ext, &alias).unwrap();
    let opts = BaseCopySources {
        external: vec![("history-archive".into(), ext.clone())],
        ..node.sources()
    };
    let _ = &alias;
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut dests = vec![ext.join("copy"), node.dir.join("copy")];
    #[cfg(unix)]
    dests.push(alias.join("copy"));
    for dest in dests {
        let before_src = listing(&node.dir);
        let before_ext = listing(&ext);
        let err = node.copy_with(&dest, &opts, &|_| {}).unwrap_err();
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidInput,
            "{}: {err}",
            dest.display()
        );
        assert!(verify_base_copy(&dest).is_err(), "no manifest was written");
        assert!(
            !dest.exists(),
            "{}: a refused copy creates nothing",
            dest.display()
        );
        assert_eq!(listing(&node.dir), before_src, "the source is unchanged");
        assert_eq!(
            listing(&ext),
            before_ext,
            "the external source is unchanged"
        );
    }
}

/// A restored copy carries the managed `external/` layout; copying that node
/// again must not fail its own inventory.
#[test]
fn a_restored_copy_with_external_stores_can_be_copied_again() {
    assert!(classify("external").is_some());
    let node = Node::loaded("external-layout", 0);
    fs::create_dir_all(node.dir.join("external/history-archive")).unwrap();
    assert!(unclassified(&node.dir).unwrap().is_empty());
}

/// The operator's requirement on #4329: jobs the background archiver moves
/// from `jobs` to `jobs_cold` while the copy runs are neither lost nor held
/// twice, because each SQLite copy is one committed state.
#[test]
fn sqlite_copies_hold_every_job_once_while_the_archiver_moves_them() {
    let dir = temp_dir("cold-jobs");
    fs::create_dir_all(&dir).unwrap();
    let db = dir.join("read-model.sqlite");
    let store = Arc::new(ReadStore::open(Some(&db)).unwrap());
    let (mut journal, _) = Journal::open_segmented(dir.join("journal")).unwrap();
    let mut node_events: Vec<Event> = Vec::new();
    let mut run = |command: Command| -> Vec<Event> {
        let events = journal.apply_synced(command).expect("apply");
        node_events.extend(events.iter().cloned());
        events.to_vec()
    };
    run(Command::DeployProcess(demo()));
    let mut jobs = BTreeSet::new();
    for _ in 0..300 {
        for e in run(Command::create_instance("demo")) {
            if let Event::JobCreated { job_key, .. } = e {
                jobs.insert(job_key);
                run(Command::activate_jobs("demo-work", "w", 1, 60_000, 1));
                run(Command::complete_job(job_key));
            }
        }
    }
    let batch: Vec<&Event> = node_events.iter().collect();
    store.export(&batch).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let archiver = {
        let (store, stop) = (Arc::clone(&store), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut moved = 0;
            while !stop.load(Ordering::Relaxed) {
                // A cutoff in the future: every completed job is eligible; a
                // small batch keeps the archiver moving for the whole test.
                let n = store.archive_cold_jobs(u64::MAX / 2, 3).unwrap();
                moved += n;
                if n == 0 {
                    break;
                }
            }
            moved
        })
    };
    let mut copies = 0;
    while !archiver.is_finished() || copies < 3 {
        let dest = dir.join(format!("copy-{copies}.sqlite"));
        PinnedDb::open(&db)
            .unwrap()
            .backup_to(&dest, u64::MAX, &[])
            .unwrap();
        let conn = Connection::open(&dest).unwrap();
        let keys = |table: &str| -> Vec<u64> {
            conn.prepare(&format!("SELECT key FROM {table}"))
                .unwrap()
                .query_map([], |r| r.get::<_, i64>(0))
                .unwrap()
                .map(|k| k.unwrap() as u64)
                .collect()
        };
        let (hot, cold) = (keys("jobs"), keys("jobs_cold"));
        let union: BTreeSet<u64> = hot.iter().chain(cold.iter()).copied().collect();
        assert_eq!(hot.len() + cold.len(), union.len(), "a job held twice");
        assert_eq!(union, jobs, "a job lost in copy {copies}");
        copies += 1;
    }
    stop.store(true, Ordering::Relaxed);
    assert!(archiver.join().unwrap() > 0, "the archiver moved jobs");
}

/// Settles the ADR 0074 open point "whether the rebase floor must carry
/// over": it is copied. A floor says the journal before it lacks an adopted
/// base, so a copy without it could replay that incomplete history; the copy
/// keeps the floor and the newest snapshot that satisfies it, and the normal
/// recovery accepts the copy.
#[test]
fn the_rebase_floor_is_copied_and_recovery_accepts_the_copy() {
    let node = Node::loaded("rebase-floor", 0);
    crate::seglog::write_rebase_floor(&node.dir, None, 1).unwrap();
    let dest = temp_dir("rebase-floor-dest");
    let manifest = node.copy(&dest).unwrap();
    assert_eq!(
        std::fs::read(dest.join("journal.rebase-floor")).unwrap(),
        std::fs::read(node.dir.join("journal.rebase-floor")).unwrap()
    );
    let (_, recovery, _) = recover_base_copy(&dest, None).unwrap();
    assert_eq!(recovery.total_events, manifest.base_position);
}

fn listing(dir: &Path) -> Vec<std::ffi::OsString> {
    let mut v: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    v.sort();
    v
}

/// ADR 0074 (b): the copy holds the whole journal a replay needs, so a copy
/// whose snapshot a newer build cannot load migrates by replay instead of
/// failing for want of the events before the snapshot.
#[test]
fn a_copy_whose_snapshot_cannot_be_loaded_migrates_by_replay() {
    let node = Node::loaded("migrate", 2);
    let dest = temp_dir("migrate-dest");
    let manifest = node.copy(&dest).unwrap();
    let b = manifest.base_position;
    // The copy holds the hot segments before the snapshot, too.
    let hot_before_c = manifest.files.iter().any(|f| {
        seglog::is_seg_file(&f.path).is_some_and(|start| start < manifest.snapshot_covered)
    });
    assert!(hot_before_c, "{:?}", manifest.files);
    retire_startup_check(&dest).unwrap();
    crate::seglog::tests::bump_snapshot_header_to_future(
        &dest.join(format!("snapshot.{:020}.bin", manifest.snapshot_covered)),
    );
    let (engine, recovery) = seglog::recover(&dest).unwrap();
    assert_eq!(recovery.total_events, b);
    let reference = Engine::replay(node.events[..b as usize].iter().cloned());
    assert_eq!(engine_json(&engine), engine_json(&reference));
}

/// ADR 0074 (c): `B` inside a SEALED segment (the read model behind the last
/// seal): that segment's first events are streamed into the copy's active
/// segment and the rest of the journal is left out.
#[test]
fn a_base_inside_a_sealed_segment_is_cut_record_by_record() {
    let mut node = Node::loaded("straddle", 0);
    let active_start = node.shared.active_start.load(Ordering::Acquire) as usize;
    // Rebuild the read model three events short of the last seal.
    drop(std::mem::replace(
        &mut node.store,
        ReadStore::open(None).unwrap(),
    ));
    for suffix in ["", "-wal", "-shm"] {
        let _ = fs::remove_file(node.dir.join(format!("read-model.sqlite{suffix}")));
    }
    node.store = ReadStore::open(Some(&node.dir.join("read-model.sqlite"))).unwrap();
    node.exported = 0;
    node.export_up_to(active_start - 3);
    let dest = temp_dir("straddle-dest");
    let manifest = node.copy(&dest).unwrap();
    let b = manifest.base_position;
    assert_eq!(b as usize, active_start - 3);
    let (engine, recovery, _) = recover_base_copy(&dest, None).unwrap();
    assert_eq!(recovery.total_events, b);
    let reference = Engine::replay(node.events[..b as usize].iter().cloned());
    assert_eq!(engine_json(&engine), engine_json(&reference));
}

/// ADR 0074 (h): the copy is the state at the barrier, whatever the node does
/// after it: compared with a reference taken at `B`, no exemption for rows the
/// node touches later.
#[test]
fn the_copy_is_the_state_at_the_barrier_while_the_node_keeps_writing() {
    let node = Node::loaded("at-barrier", 9);
    let db = node.dir.join("read-model.sqlite");
    let dest = temp_dir("at-barrier-dest");
    let reference = std::cell::RefCell::new(None);
    let store = &node.store;
    let rest: Vec<&Event> = node.events[node.exported..].iter().collect();
    let manifest = node
        .copy_with(&dest, &node.sources(), &|stage| match stage {
            CopyStage::Pinned => *reference.borrow_mut() = Some(dump_tables(&db)),
            // The node projects the rest and moves jobs while the copy runs.
            CopyStage::Copying => {
                store.export(&rest).unwrap();
                store.archive_cold_jobs(u64::MAX / 2, 100).unwrap();
            }
        })
        .unwrap();
    assert_eq!(manifest.base_position, node.exported as u64);
    let reference = reference.into_inner().expect("reference taken at B");
    assert_ne!(dump_tables(&db), reference, "the source moved on");
    assert_eq!(dump_tables(&dest.join("read-model.sqlite")), reference);
    recover_base_copy(&dest, None).unwrap();
}

/// #5039: a copy of a busy node succeeds while a command is applied but not
/// yet written: the read model must not have its events before the journal.
#[test]
fn the_copy_of_a_node_with_a_write_in_flight_succeeds() {
    let mut node = Node::loaded("in-flight", 0);
    let (tx, exported) = std::sync::mpsc::channel();
    node.journal.set_exporter(tx, Arc::default());
    let project = |store: &ReadStore| {
        while let Ok(batch) = exported.try_recv() {
            let batch: crate::journal::ExportBatch = batch;
            store
                .export(&batch.events.iter().collect::<Vec<_>>())
                .unwrap();
        }
    };
    let shared = Arc::clone(&node.shared);
    let held = shared.write_gate.pause();
    let (events, commit) = node
        .journal
        .apply_command_at(Command::create_instance("demo"), 1)
        .unwrap();
    project(&node.store);
    let written = node.events.len() as u64;
    let manifest = node.copy(&temp_dir("in-flight-dest")).unwrap();
    assert_eq!(manifest.base_position, written);

    drop(held);
    commit.blocking_wait();
    project(&node.store);
    let manifest = node.copy(&temp_dir("in-flight-dest-2")).unwrap();
    assert_eq!(manifest.base_position, written + events.len() as u64);
}

/// #5039: a read model that holds events the journal does not is refused.
#[test]
fn a_read_model_ahead_of_the_journal_refuses_the_copy() {
    let node = Node::loaded("ahead", 0);
    node.store.export(&[&node.events[0]]).unwrap();
    let err = node.copy(&temp_dir("ahead-dest")).unwrap_err();
    assert!(
        err.to_string().contains("past the durable journal end"),
        "{err}"
    );
}

/// ADR 0074 (e): a copy cut off mid-way holds the in-progress marker and is
/// refused, by verification and by the startup check, before anything opens it.
#[test]
fn a_copy_cut_off_midway_is_refused_at_startup() {
    let node = Node::loaded("cut-off", 0);
    let dest = temp_dir("cut-off-dest");
    let cut = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        node.copy_with(&dest, &node.sources(), &|stage| {
            if stage == CopyStage::Copying {
                panic!("killed mid-copy");
            }
        })
    }));
    assert!(cut.is_err());
    assert!(dest.join(IN_PROGRESS_NAME).exists());
    assert!(matches!(
        startup_check(&dest, None),
        Err(BaseCopyError::Incomplete)
    ));
    assert!(recover_base_copy(&dest, None).is_err());
    // A copy is not a source: the marker refuses a copy of it.
    assert_eq!(classify(IN_PROGRESS_NAME), Some(Disposition::Refused));
}

/// ADR 0074 (e): a complete copy is verified once, and the check retires
/// itself before any store opens: a start that crashes after opening (and so
/// changing) a copied store does not make every later start refuse the copy.
#[test]
fn the_startup_check_retires_itself_before_the_stores_open() {
    let node = Node::loaded("retire", 0);
    startup_check(&node.dir, None).unwrap();
    let dest = temp_dir("retire-dest");
    node.copy(&dest).unwrap();
    // A corrupt copy is refused, and keeps its manifest.
    let saved = fs::read(dest.join(ACTIVE_NAME)).unwrap();
    fs::write(dest.join(ACTIVE_NAME), b"tampered\n").unwrap();
    assert!(matches!(
        startup_check(&dest, None),
        Err(BaseCopyError::Corrupt(_))
    ));
    assert!(dest.join(MANIFEST_NAME).exists());
    fs::write(dest.join(ACTIVE_NAME), saved).unwrap();
    startup_check(&dest, None).unwrap();
    assert!(!dest.join(MANIFEST_NAME).exists());
    // The first start opens a store (switching it to WAL) and crashes.
    let conn = Connection::open(dest.join("read-model.sqlite")).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    drop(conn);
    startup_check(&dest, None).unwrap();
}

/// ADR 0074 (a): the budget covers every store still pinned, not only the one
/// being backed up: a store whose turn has not come yet aborts the copy.
#[test]
fn a_wal_past_the_budget_on_a_waiting_store_aborts_the_copy() {
    let node = Node::loaded("wal-waiting", 0);
    let first = node.dir.join("var-store.sqlite");
    let big = Connection::open(&first).unwrap();
    big.execute_batch("CREATE TABLE t(v BLOB);").unwrap();
    for _ in 0..256 {
        big.execute("INSERT INTO t VALUES (zeroblob(16384))", [])
            .unwrap();
    }
    drop(big);
    let spill = node.dir.join("var-spill.sqlite");
    let writer = Connection::open(&spill).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(v BLOB);")
        .unwrap();
    let dest = temp_dir("wal-waiting-dest");
    let sources = BaseCopySources {
        sqlite: vec![
            ("var-store.sqlite".into(), first.clone()),
            ("var-spill.sqlite".into(), spill.clone()),
        ],
        wal_budget_bytes: 256 * 1024,
        ..node.sources()
    };
    let err = node
        .copy_with(&dest, &sources, &|stage| {
            if stage == CopyStage::Copying {
                for _ in 0..64 {
                    writer
                        .execute("INSERT INTO t VALUES (zeroblob(16384))", [])
                        .unwrap();
                }
            }
        })
        .unwrap_err();
    assert!(err.to_string().contains("budget"), "{err}");
    // Aborted while backing up the first store, before the spill's turn.
    assert!(!dest.join("var-spill.sqlite").exists());
}

/// A store configured under a custom basename in the journal directory is
/// classified with its sidecars, not refused as an unknown file.
#[test]
fn a_configured_store_with_a_custom_basename_is_copied() {
    let node = Node::loaded("custom-name", 0);
    let custom = node.dir.join("history-spill.sqlite");
    let w = Connection::open(&custom).unwrap();
    w.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(v); INSERT INTO t VALUES (1);")
        .unwrap();
    let dest = temp_dir("custom-name-dest");
    let sources = BaseCopySources {
        sqlite: vec![("var-spill.sqlite".into(), custom.clone())],
        ..node.sources()
    };
    node.copy_with(&dest, &sources, &|_| {}).unwrap();
    drop(w);
    verify_base_copy(&dest).unwrap();
    assert_eq!(
        classify_configured("history-spill.sqlite-wal", &["history-spill.sqlite".into()]),
        Some(Disposition::Transient)
    );
    assert_eq!(
        classify_configured("other.sqlite", &["history-spill.sqlite".into()]),
        None
    );
}

/// B on a sealed-segment boundary while the journal has sealed further: the
/// segment starting at B supplies the empty tail, no false journal gap.
#[test]
fn a_base_on_a_sealed_boundary_with_later_seals_is_copied() {
    let mut node = Node::loaded("seal-at-b", 0);
    let boundary = node.shared.active_start.load(Ordering::Acquire) as usize;
    drop(std::mem::replace(
        &mut node.store,
        ReadStore::open(None).unwrap(),
    ));
    for suffix in ["", "-wal", "-shm"] {
        let _ = fs::remove_file(node.dir.join(format!("read-model.sqlite{suffix}")));
    }
    node.store = ReadStore::open(Some(&node.dir.join("read-model.sqlite"))).unwrap();
    node.exported = 0;
    node.export_up_to(boundary);
    // Seal the segment starting at B, and write past it.
    let _ = node.journal.snapshot_and_rotate().expect("rotate");
    node.instances(3);
    let dest = temp_dir("seal-at-b-dest");
    let manifest = node.copy(&dest).unwrap();
    assert_eq!(manifest.base_position as usize, boundary);
    let (engine, recovery, _) = recover_base_copy(&dest, None).unwrap();
    assert_eq!(recovery.total_events as usize, boundary);
    let reference = Engine::replay(node.events[..boundary].iter().cloned());
    assert_eq!(engine_json(&engine), engine_json(&reference));
}

/// A history-archive append still in flight at the barrier (one that outlived
/// its timeout) is waited out before the archive is pinned.
#[test]
fn an_in_flight_archive_append_is_waited_out_before_pinning() {
    let node = Node::loaded("ext-inflight", 0);
    let ext = temp_dir("ext-inflight-src");
    fs::create_dir_all(ext.join("p0")).unwrap();
    fs::write(ext.join("p0/manifest.ndjson"), b"{\"seg\":1}\n").unwrap();
    let key = crate::history_archive::in_flight_key(&ext);
    assert!(crate::history_archive::in_flight_try_register(&key));
    let sources = BaseCopySources {
        external: vec![("history-archive".into(), ext.clone())],
        ..node.sources()
    };
    let dest = temp_dir("ext-inflight-dest");
    let finished = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            std::thread::sleep(std::time::Duration::from_millis(300));
            // The late append completes its write, then deregisters.
            fs::write(ext.join("p0/seg-1.ndjson.gz"), b"segment").unwrap();
            finished.store(true, Ordering::SeqCst);
            crate::history_archive::in_flight_release(&key);
        });
        node.copy_with(&dest, &sources, &|stage| {
            if stage == CopyStage::Pinned {
                assert!(finished.load(Ordering::SeqCst), "pinned mid-append");
            }
        })
        .unwrap();
    });
    assert!(
        dest.join("external/history-archive/p0/seg-1.ndjson.gz")
            .exists()
    );
}

/// ADR 0074 (a): a pinned store whose WAL grows past the budget aborts the
/// copy, and the cut-off copy is refused.
#[test]
fn a_wal_past_the_budget_aborts_the_copy() {
    let node = Node::loaded("wal-budget", 0);
    let spill = node.dir.join("var-spill.sqlite");
    let writer = Connection::open(&spill).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(v BLOB);")
        .unwrap();
    let dest = temp_dir("wal-budget-dest");
    let sources = BaseCopySources {
        sqlite: vec![("var-spill.sqlite".into(), spill.clone())],
        wal_budget_bytes: 256 * 1024,
        ..node.sources()
    };
    // The node keeps writing the pinned store while the copy runs.
    let err = node
        .copy_with(&dest, &sources, &|stage| {
            if stage == CopyStage::Copying {
                for _ in 0..64 {
                    writer
                        .execute("INSERT INTO t VALUES (zeroblob(16384))", [])
                        .unwrap();
                }
            }
        })
        .unwrap_err();
    assert!(err.to_string().contains("budget"), "{err}");
    assert!(matches!(
        startup_check(&dest, None),
        Err(BaseCopyError::Incomplete)
    ));
}

/// #4537: the budget is for what a WAL grows while the copy pins it. SQLite
/// keeps a WAL file at its largest size, so an old burst must not refuse
/// every later copy.
#[test]
fn a_wal_that_was_large_before_the_copy_does_not_abort_it() {
    let node = Node::loaded("wal-old", 0);
    let spill = node.dir.join("var-spill.sqlite");
    let writer = Connection::open(&spill).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(v BLOB);")
        .unwrap();
    for _ in 0..64 {
        writer
            .execute("INSERT INTO t VALUES (zeroblob(16384))", [])
            .unwrap();
    }
    let dest = temp_dir("wal-old-dest");
    let sources = BaseCopySources {
        sqlite: vec![("var-spill.sqlite".into(), spill.clone())],
        wal_budget_bytes: 256 * 1024,
        ..node.sources()
    };
    assert!(fs::metadata(wal_path(&spill)).unwrap().len() > sources.wal_budget_bytes);
    node.copy_with(&dest, &sources, &|_| {}).unwrap();
    verify_base_copy(&dest).unwrap();
}

/// ADR 0074 (a), (d): the history archive is copied as it stood at the
/// barrier: bytes appended after it are not in the copy.
#[test]
fn an_external_directory_is_copied_as_it_stood_at_the_barrier() {
    let node = Node::loaded("ext-prefix", 0);
    let ext = temp_dir("ext-prefix-src");
    fs::create_dir_all(ext.join("p0")).unwrap();
    fs::write(ext.join("p0/manifest.ndjson"), b"{\"seg\":1}\n").unwrap();
    fs::write(ext.join("p0/seg-1.ndjson.gz"), b"segment").unwrap();
    let sources = BaseCopySources {
        external: vec![("history-archive".into(), ext.clone())],
        ..node.sources()
    };
    let dest = temp_dir("ext-prefix-dest");
    node.copy_with(&dest, &sources, &|stage| {
        if stage == CopyStage::Copying {
            use std::io::Write as _;
            let mut m = OpenOptions::new()
                .append(true)
                .open(ext.join("p0/manifest.ndjson"))
                .unwrap();
            m.write_all(b"{\"seg\":2}\n").unwrap();
            fs::write(ext.join("p0/seg-2.ndjson.gz"), b"later").unwrap();
        }
    })
    .unwrap();
    let copied = dest.join("external/history-archive/p0");
    assert_eq!(
        fs::read(copied.join("manifest.ndjson")).unwrap(),
        b"{\"seg\":1}\n"
    );
    assert!(copied.join("seg-1.ndjson.gz").exists());
    assert!(!copied.join("seg-2.ndjson.gz").exists());
    verify_base_copy(&dest).unwrap();
}

/// A history archive configured inside the journal directory passes the
/// inventory and is copied under `external/`.
#[test]
fn an_external_directory_inside_the_journal_directory_is_classified() {
    let node = Node::loaded("ext-inside", 0);
    let ext = node.dir.join("history");
    fs::create_dir_all(ext.join("p0")).unwrap();
    fs::write(ext.join("p0/manifest.ndjson"), b"{\"seg\":1}\n").unwrap();
    let sources = BaseCopySources {
        external: vec![("history-archive".into(), ext.clone())],
        ..node.sources()
    };
    let dest = temp_dir("ext-inside-dest");
    node.copy_with(&dest, &sources, &|_| {}).unwrap();
    assert!(
        dest.join("external/history-archive/p0/manifest.ndjson")
            .exists()
    );
    assert!(!dest.join("history").exists());
    verify_base_copy(&dest).unwrap();
}

/// An unrelated directory in the journal directory is still refused.
#[test]
fn an_unconfigured_directory_in_the_journal_directory_is_refused() {
    let node = Node::loaded("ext-unknown", 0);
    fs::create_dir_all(node.dir.join("history")).unwrap();
    let dest = temp_dir("ext-unknown-dest");
    let err = node.copy(&dest).unwrap_err();
    assert!(err.to_string().contains("history"), "{err}");
}

/// ADR 0074 (a): the barrier stops the cold-jobs archiver and projection.
#[test]
fn the_copy_barrier_stops_the_writers() {
    let node = Node::loaded("barrier", 0);
    let store = &node.store;
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        let barrier = store.copy_barrier();
        let mover = s.spawn(|| {
            store.archive_cold_jobs(u64::MAX / 2, 10).unwrap();
            done.store(true, Ordering::SeqCst);
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(!done.load(Ordering::SeqCst), "a move ran under the barrier");
        drop(barrier);
        mover.join().unwrap();
    });
    assert!(done.load(Ordering::SeqCst));
}

/// Recovery can rewrite the snapshot (a format migration), so the helper
/// retires the manifest before recovering: the next normal start must not
/// check the copy against a manifest that no longer describes it.
#[test]
fn recovering_a_copy_retires_its_manifest() {
    let node = Node::loaded("recover-retires", 0);
    let dest = temp_dir("recover-retires-dest");
    node.copy(&dest).unwrap();
    recover_base_copy(&dest, None).unwrap();
    assert!(!dest.join(MANIFEST_NAME).exists(), "manifest retired");
    startup_check(&dest, None).unwrap();
}

/// A copy already running in the destination holds the marker: a second copy
/// is refused and leaves that marker in place.
#[test]
fn a_running_copy_keeps_the_destination() {
    let node = Node::loaded("dest-claimed", 0);
    let dest = temp_dir("dest-claimed-dest");
    fs::create_dir_all(&dest).unwrap();
    fs::write(dest.join(IN_PROGRESS_NAME), b"").unwrap();
    let err = node.copy(&dest).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    assert!(
        dest.join(IN_PROGRESS_NAME).exists(),
        "the other copy's claim stays"
    );
}

/// A delayed contender that claims the destination after another copy has
/// finished (and removed its marker) finds that copy's files and backs off
/// without disturbing it.
#[test]
fn a_delayed_contender_backs_off_a_finished_copy() {
    let node = Node::loaded("dest-delayed", 0);
    let dest = temp_dir("dest-delayed-dest");
    node.copy(&dest).unwrap();
    let err = claim_dest(&dest).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    assert!(!dest.join(IN_PROGRESS_NAME).exists());
    verify_base_copy(&dest).unwrap();
}

/// The source's history-archive id and the copied archive's id (#4329): the
/// read model names its archive by an id derived from the archive's path.
const SOURCE_ARCHIVE: u64 = 0x5eed_0001;
const COPIED_ARCHIVE: u64 = 0x5eed_0002;
/// A deleted instance whose tombstone the copy must keep.
const DELETED: u64 = 9_999_999;

/// An upgraded shard bound to the source's history archive, with a recorded
/// deletion-coverage boundary (entry 1), a tombstone and cold history.
fn archived_node(tag: &str) -> (Node, BaseCopySources) {
    let mut node = Node::loaded(tag, 0);
    {
        // Partial coverage, as a v31 -> v32 upgrade leaves it: boundary pending.
        let conn = Connection::open(node.dir.join("read-model.sqlite")).unwrap();
        for (k, v) in [
            ("instance_history_deletion_coverage_from_ms", 1_i64),
            ("instance_history_deletion_coverage_from_seq", -1),
        ] {
            conn.execute(
                "INSERT INTO meta (k, v) VALUES (?1, ?2) \
                 ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                rusqlite::params![k, v],
            )
            .unwrap();
        }
    }
    assert!(
        node.store
            .bind_instance_history_deletion_coverage_archive(SOURCE_ARCHIVE)
            .unwrap()
    );
    assert!(
        node.store
            .record_instance_history_deletion_boundary(1)
            .unwrap()
    );
    node.apply(Command::DeleteProcessInstanceHistory {
        instance_key: DELETED,
    });
    node.export_up_to(node.events.len());
    let archive = temp_dir(&format!("{tag}-archive"));
    fs::create_dir_all(archive.join("p0")).unwrap();
    fs::write(
        archive.join("p0/manifest.ndjson"),
        b"{\"seg\":1}\n{\"seg\":2}\n",
    )
    .unwrap();
    fs::write(archive.join("p0/seg-1.ndjson.gz"), b"one").unwrap();
    fs::write(archive.join("p0/seg-2.ndjson.gz"), b"two").unwrap();
    let sources = BaseCopySources {
        external: vec![(HISTORY_ARCHIVE_LABEL.into(), archive)],
        history_archive_id: Some(SOURCE_ARCHIVE),
        ..node.sources()
    };
    (node, sources)
}

fn copied_binding(dest: &Path) -> ArchiveBinding {
    ArchiveBinding {
        dir: dest.join("external").join(HISTORY_ARCHIVE_LABEL),
        id: COPIED_ARCHIVE,
    }
}

fn provenance(dir: &Path) -> [Option<u64>; 2] {
    nanobpmn_read_model::instance_history_archive_provenance(&dir.join("read-model.sqlite"))
        .unwrap()
}

/// The adopted copy serves the cold history past the boundary and keeps
/// every deleted instance deleted, bound to its own archive.
fn assert_serves_copied_archive(dest: &Path) {
    let store = ReadStore::open(Some(&dest.join("read-model.sqlite"))).unwrap();
    assert!(
        store
            .bind_instance_history_deletion_coverage_archive(COPIED_ARCHIVE)
            .unwrap(),
        "the boundary names the copied archive"
    );
    assert!(
        store.try_instance_history_deletion_covers(2).unwrap(),
        "cold history served"
    );
    assert!(!store.try_instance_history_deletion_covers(1).unwrap());
    assert!(store.try_is_instance_history_deleted(DELETED).unwrap());
    assert!(store.instance_history_tombstones_reclaimable().unwrap());
}

/// #4329 review: a copy restored under another directory translates its read
/// model's archive provenance to the copied archive, so its cold history is
/// served and deleted instances stay deleted. The source is untouched.
#[test]
fn a_copy_restored_under_another_directory_serves_its_cold_history() {
    let (node, sources) = archived_node("adopt");
    let dest = temp_dir("adopt-dest");
    let manifest = node.copy_with(&dest, &sources, &|_| {}).unwrap();
    assert_eq!(manifest.source_history_archive_id, Some(SOURCE_ARCHIVE));
    assert_eq!(provenance(&dest), [Some(SOURCE_ARCHIVE); 2]);
    {
        // Without the translation the copy would fail closed.
        let scratch = temp_dir("adopt-untranslated");
        fs::create_dir_all(&scratch).unwrap();
        reference_copy(&dest.join("read-model.sqlite"), &scratch.join("rm.sqlite")).unwrap();
        let store = ReadStore::open(Some(&scratch.join("rm.sqlite"))).unwrap();
        assert!(
            !store
                .bind_instance_history_deletion_coverage_archive(COPIED_ARCHIVE)
                .unwrap()
        );
        assert!(!store.try_instance_history_deletion_covers(2).unwrap());
    }

    let (_, recovery, _) = recover_base_copy(&dest, Some(&copied_binding(&dest))).unwrap();
    assert_eq!(recovery.total_events, manifest.base_position);
    assert_eq!(provenance(&dest), [Some(COPIED_ARCHIVE); 2]);
    assert!(!dest.join(ADOPTING_NAME).exists());
    assert!(!dest.join(MANIFEST_NAME).exists());
    assert_eq!(
        provenance(&node.dir),
        [Some(SOURCE_ARCHIVE); 2],
        "source untouched"
    );
    assert_serves_copied_archive(&dest);
    // A later start is an ordinary start.
    startup_check(&dest, Some(&copied_binding(&dest))).unwrap();
}

/// #4329 review: adoption is repeatable. A start that crashes after the
/// manifest is retired and before the translation, or after the translation
/// and before the store is opened, adopts again on the next start.
#[test]
fn an_adoption_cut_off_by_a_crash_completes_on_the_next_start() {
    let (node, sources) = archived_node("adopt-crash");
    let binding = |dest: &Path| copied_binding(dest);
    let marker = serde_json::to_vec(&Adopting {
        source_history_archive_id: SOURCE_ARCHIVE,
        partitions: 0,
    })
    .unwrap();

    // Crash before the translation: marker written, manifest retired.
    let before = temp_dir("adopt-crash-before");
    node.copy_with(&before, &sources, &|_| {}).unwrap();
    verify_base_copy(&before).unwrap();
    fs::write(before.join(ADOPTING_NAME), &marker).unwrap();
    retire_startup_check(&before).unwrap();
    startup_check(&before, Some(&binding(&before))).unwrap();
    assert_eq!(provenance(&before), [Some(COPIED_ARCHIVE); 2]);
    assert!(!before.join(ADOPTING_NAME).exists());
    assert_serves_copied_archive(&before);

    // Crash after the translation, before the marker is removed and the
    // store is opened: the translated ids count as done.
    let after = temp_dir("adopt-crash-after");
    node.copy_with(&after, &sources, &|_| {}).unwrap();
    startup_check(&after, Some(&binding(&after))).unwrap();
    fs::write(after.join(ADOPTING_NAME), &marker).unwrap();
    startup_check(&after, Some(&binding(&after))).unwrap();
    assert_eq!(provenance(&after), [Some(COPIED_ARCHIVE); 2]);
    assert!(!after.join(ADOPTING_NAME).exists());
    assert_serves_copied_archive(&after);
}

/// #4329 review: a crash after the adoption marker is staged and before its
/// rename leaves only the staging file next to a valid copy; the next start
/// adopts it. Any other unlisted file is still refused.
#[test]
fn an_adoption_cut_off_before_the_marker_rename_completes_on_the_next_start() {
    let (node, sources) = archived_node("adopt-staged");
    let dest = temp_dir("adopt-staged-dest");
    node.copy_with(&dest, &sources, &|_| {}).unwrap();
    fs::write(
        dest.join(ADOPTING_TMP_NAME),
        b"{\"source_history_archive_id\":",
    )
    .unwrap();
    verify_base_copy(&dest).unwrap();
    startup_check(&dest, Some(&copied_binding(&dest))).unwrap();
    assert_eq!(provenance(&dest), [Some(COPIED_ARCHIVE); 2]);
    assert!(!dest.join(ADOPTING_NAME).exists());
    assert_serves_copied_archive(&dest);

    let other = temp_dir("adopt-staged-other");
    node.copy_with(&other, &sources, &|_| {}).unwrap();
    fs::write(other.join("base-copy.adopting.json.tmp2"), b"x").unwrap();
    assert!(matches!(
        verify_base_copy(&other),
        Err(BaseCopyError::Corrupt(_))
    ));
}

/// #4329 review: a provenance id that is neither the source's nor the copied
/// archive's refuses the start and is never overwritten; so does a copy that
/// names an archive while the node is not configured with the copied one.
#[test]
fn an_unknown_archive_id_refuses_the_adoption() {
    let (node, sources) = archived_node("adopt-unknown");
    let dest = temp_dir("adopt-unknown-dest");
    node.copy_with(&dest, &sources, &|_| {}).unwrap();

    // Not configured with the copied archive: refused, nothing changed.
    let elsewhere = ArchiveBinding {
        dir: temp_dir("adopt-unknown-elsewhere"),
        id: COPIED_ARCHIVE,
    };
    for archive in [None, Some(&elsewhere)] {
        assert!(matches!(
            startup_check(&dest, archive),
            Err(BaseCopyError::Adoption(_))
        ));
        assert_eq!(provenance(&dest), [Some(SOURCE_ARCHIVE); 2]);
        assert!(
            dest.join(ADOPTING_NAME).exists(),
            "the adoption stays pending"
        );
    }

    // An unknown tombstone archive: refused in one transaction (the
    // deletion-coverage id is not rewritten either), on every start.
    {
        let conn = Connection::open(dest.join("read-model.sqlite")).unwrap();
        conn.execute(
            "UPDATE meta SET v = 77 WHERE k = 'instance_history_tombstone_archive_id'",
            [],
        )
        .unwrap();
    }
    for _ in 0..2 {
        let err = startup_check(&dest, Some(&copied_binding(&dest))).unwrap_err();
        assert!(matches!(err, BaseCopyError::Adoption(_)), "{err}");
        assert!(
            err.to_string()
                .contains("instance_history_tombstone_archive_id")
        );
        assert_eq!(provenance(&dest), [Some(SOURCE_ARCHIVE), Some(77)]);
    }
    assert_eq!(classify(ADOPTING_NAME), Some(Disposition::Refused));
}

/// A copy of a shard that never bound an archive has nothing to translate,
/// whatever archive the node is configured with.
#[test]
fn a_copy_without_archive_provenance_needs_no_archive() {
    let node = Node::loaded("adopt-none", 0);
    let archive = temp_dir("adopt-none-archive");
    fs::create_dir_all(&archive).unwrap();
    let sources = BaseCopySources {
        external: vec![(HISTORY_ARCHIVE_LABEL.into(), archive)],
        history_archive_id: Some(SOURCE_ARCHIVE),
        ..node.sources()
    };
    let dest = temp_dir("adopt-none-dest");
    node.copy_with(&dest, &sources, &|_| {}).unwrap();
    assert!(
        dest.join("external").join(HISTORY_ARCHIVE_LABEL).is_dir(),
        "empty archive copied"
    );
    startup_check(&dest, None).unwrap();
    assert_eq!(provenance(&dest), [None, None]);
    assert!(!dest.join(ADOPTING_NAME).exists());
}

/// An archive id without the archive directory is refused before anything is
/// written.
#[test]
fn an_archive_id_without_its_directory_is_refused() {
    let node = Node::loaded("adopt-no-dir", 0);
    let sources = BaseCopySources {
        history_archive_id: Some(SOURCE_ARCHIVE),
        ..node.sources()
    };
    let dest = temp_dir("adopt-no-dir-dest");
    assert!(node.copy_with(&dest, &sources, &|_| {}).is_err());
    assert!(!dest.exists());
}

/// Every input recovery or the stores read must be listed: an unlisted sealed
/// segment, snapshot, SQLite sidecar or stray directory refuses the copy
/// before any store is opened or the manifest retired.
#[test]
fn an_unlisted_recovery_input_is_refused() {
    let node = Node::loaded("unlisted", 3);
    let dest = temp_dir("unlisted-dest");
    node.copy(&dest).unwrap();
    verify_base_copy(&dest).unwrap();
    for extra in [
        "seg.00000000000000099999.log",
        "snapshot.99999.bin",
        "read-model.sqlite-wal",
        "read-model.sqlite-journal",
        "external/history-archive/stray",
    ] {
        let path = dest.join(extra);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&path, b"x").unwrap();
        assert!(
            matches!(verify_base_copy(&dest), Err(BaseCopyError::Corrupt(_))),
            "{extra} must be refused"
        );
        assert!(startup_check(&dest, None).is_err(), "{extra}");
        assert!(dest.join(MANIFEST_NAME).exists(), "{extra}");
        fs::remove_file(&path).unwrap();
    }
    fs::create_dir_all(dest.join("raft")).unwrap();
    assert!(matches!(
        verify_base_copy(&dest),
        Err(BaseCopyError::Corrupt(_))
    ));
    fs::remove_dir(dest.join("raft")).unwrap();
    verify_base_copy(&dest).unwrap();
}

/// #4455 review: attach takes the data-directory lock before recovery
/// verifies the copy, so the root-level lock file is not an unlisted input.
/// A lock-named directory, or one below the root, is still refused.
#[test]
fn the_data_directory_lock_file_does_not_refuse_the_copy() {
    let node = Node::loaded("dirlock", 3);
    let dest = temp_dir("dirlock-dest");
    node.copy(&dest).unwrap();
    let lock = crate::basecopy_transfer::DATA_DIR_LOCK_NAME;
    fs::write(dest.join(lock), b"").unwrap();
    verify_base_copy(&dest).unwrap();
    fs::remove_file(dest.join(lock)).unwrap();
    fs::create_dir_all(dest.join(lock)).unwrap();
    assert!(matches!(
        verify_base_copy(&dest),
        Err(BaseCopyError::Corrupt(_))
    ));
    fs::remove_dir(dest.join(lock)).unwrap();
    let nested = dest.join("external/history-archive").join(lock);
    fs::create_dir_all(nested.parent().unwrap()).unwrap();
    fs::write(&nested, b"").unwrap();
    assert!(matches!(
        verify_base_copy(&dest),
        Err(BaseCopyError::Corrupt(_))
    ));
}

/// The copy is private to its owner whatever the umask, also when the
/// destination already existed (empty) with a wider mode.
#[cfg(unix)]
#[test]
fn the_destination_is_private_to_its_owner() {
    use std::os::unix::fs::PermissionsExt;
    let node = Node::loaded("private", 1);
    let dest = temp_dir("private-dest");
    fs::create_dir_all(&dest).unwrap();
    fs::set_permissions(&dest, fs::Permissions::from_mode(0o755)).unwrap();
    node.copy(&dest).unwrap();
    let mode = fs::metadata(&dest).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o700);
}

/// A configured external directory that is missing is refused, not copied as
/// an empty archive.
#[test]
fn a_missing_external_directory_refuses_the_copy() {
    let node = Node::loaded("ext-missing", 0);
    let ext = temp_dir("ext-missing-src").join("gone");
    let sources = BaseCopySources {
        external: vec![(HISTORY_ARCHIVE_LABEL.into(), ext)],
        ..node.sources()
    };
    let dest = temp_dir("ext-missing-dest");
    assert!(node.copy_with(&dest, &sources, &|_| {}).is_err());
}

/// A symlinked entry in an external directory is refused, not silently
/// omitted while the manifest naming it is copied.
#[cfg(unix)]
#[test]
fn a_symlinked_external_entry_refuses_the_copy() {
    let node = Node::loaded("ext-symlink", 0);
    let ext = temp_dir("ext-symlink-src");
    fs::create_dir_all(ext.join("p0")).unwrap();
    let target = temp_dir("ext-symlink-target").join("seg");
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, b"segment").unwrap();
    std::os::unix::fs::symlink(&target, ext.join("p0/seg-1.ndjson.gz")).unwrap();
    let sources = BaseCopySources {
        external: vec![(HISTORY_ARCHIVE_LABEL.into(), ext)],
        ..node.sources()
    };
    let dest = temp_dir("ext-symlink-dest");
    assert!(node.copy_with(&dest, &sources, &|_| {}).is_err());
}

/// Ruling R9133: a source whose older cold generation was pruned is copied
/// from its first retained event, recorded in the manifest; the snapshot
/// covers everything before it, so the copy recovers to `B`.
#[test]
fn a_pruned_cold_prefix_is_copied_from_its_first_retained_event() {
    let node = Node::loaded("pruned-cold", 0);
    let cold: Vec<String> = listing(&node.dir)
        .into_iter()
        .map(|n| n.to_string_lossy().into_owned())
        .filter(|n| seglog::is_cold_file(n).is_some())
        .collect();
    assert!(!cold.is_empty(), "the fixture has a cold generation");
    let mut retained_from = 0;
    for name in &cold {
        retained_from = retained_from.max(seglog::is_cold_file(name).unwrap().1);
        fs::remove_file(node.dir.join(name)).unwrap();
    }
    let dest = temp_dir("pruned-cold-dest");
    let manifest = node.copy(&dest).unwrap();
    assert_eq!(manifest.first_retained_event, retained_from);
    assert!(manifest.first_retained_event > 0);
    assert!(manifest.first_retained_event <= manifest.snapshot_covered);
    let (_, recovery, _) = recover_base_copy(&dest, None).unwrap();
    assert_eq!(recovery.total_events, manifest.base_position);

    // An unpruned copy records the cold archive's first event.
    let full = Node::loaded("full-cold", 0);
    let full_dest = temp_dir("full-cold-dest");
    assert_eq!(full.copy(&full_dest).unwrap().first_retained_event, 0);
}

/// Ruling R9133: a gap in the retained journal refuses the copy before
/// anything is written.
#[test]
fn a_gap_in_the_retained_journal_refuses_the_copy() {
    let node = Node::loaded("cold-gap", 0);
    let cold = listing(&node.dir)
        .into_iter()
        .map(|n| n.to_string_lossy().into_owned())
        .find(|n| seglog::is_cold_file(n).is_some())
        .unwrap();
    let (start, end) = seglog::is_cold_file(&cold).unwrap();
    assert!(end > start + 1);
    // The generation now ends one event early: [end - 1, end) is missing.
    let short = format!("journal.cold.{start:020}.{:020}.jsonl.z", end - 1);
    fs::rename(node.dir.join(&cold), node.dir.join(short)).unwrap();
    let dest = temp_dir("cold-gap-dest");
    let err = node.copy(&dest).unwrap_err();
    assert!(err.to_string().contains("gap"), "{err}");
    assert!(!dest.exists(), "nothing written");
}

/// The pure retained-journal check, case by case.
#[test]
fn the_retained_journal_check_refuses_every_gap() {
    // (cold, hot, active_start, covered, base) -> Ok(first) / Err
    type Ranges = &'static [(u64, u64)];
    type Case = (Ranges, Ranges, u64, u64, u64, Option<u64>);
    let cases: &[Case] = &[
        (&[(0, 10)], &[(10, 20)], 20, 10, 25, Some(0)),
        (&[], &[(10, 20)], 20, 10, 25, Some(10)),
        (&[], &[(10, 20)], 20, 9, 25, None),
        (&[(0, 9)], &[(10, 20)], 20, 10, 25, None),
        (&[(0, 5), (6, 10)], &[(10, 20)], 20, 10, 25, None),
        (&[(0, 5), (5, 10)], &[(10, 20)], 20, 10, 25, Some(0)),
        (&[], &[(10, 20)], 21, 10, 25, None),
        (&[], &[], 30, 30, 30, Some(30)),
    ];
    for &(cold, hot, active, covered, base, want) in cases {
        let got = first_retained_event(cold, hot, active, covered, base).ok();
        assert_eq!(got, want, "{cold:?} {hot:?} {active} {covered} {base}");
    }
}

/// Ruling R9133: the copy reads only regular files and directories. A
/// symlink in the journal directory, a symlinked store or a symlinked
/// external directory refuses the copy before anything is written.
#[cfg(unix)]
#[test]
fn every_non_regular_input_refuses_the_copy_before_writing() {
    use std::os::unix::fs::symlink;
    type Setup = fn(&Node, &mut BaseCopySources);
    let cases: &[(&str, Setup)] = &[
        ("journal-file", |node, _| {
            let target = temp_dir("nonreg-target-1");
            fs::write(&target, b"x").unwrap();
            symlink(&target, node.dir.join("console-settings.json")).unwrap();
        }),
        ("store", |node, sources| {
            let link = temp_dir("nonreg-store").join("var-store.sqlite");
            fs::create_dir_all(link.parent().unwrap()).unwrap();
            symlink(node.dir.join("read-model.sqlite"), &link).unwrap();
            sources.sqlite.push(("var-store.sqlite".into(), link));
        }),
        ("external-dir", |_, sources| {
            let real = temp_dir("nonreg-ext-real");
            fs::create_dir_all(&real).unwrap();
            let link = temp_dir("nonreg-ext-link");
            symlink(&real, &link).unwrap();
            sources.external.push((HISTORY_ARCHIVE_LABEL.into(), link));
        }),
    ];
    for (tag, setup) in cases {
        let node = Node::loaded(&format!("nonreg-{tag}"), 0);
        let mut sources = node.sources();
        setup(&node, &mut sources);
        let dest = temp_dir(&format!("nonreg-{tag}-dest"));
        let err = node.copy_with(&dest, &sources, &|_| {}).unwrap_err();
        assert!(err.to_string().contains("refused"), "{tag}: {err}");
        assert!(!dest.exists(), "{tag}: nothing written");
    }
}

thread_local! {
    /// The persisted step that fails as a crash would, counted from 0.
    static CRASH_AT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// Persisted steps passed since [`crash_at`].
    static STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Called at every persisted step, before a crash there.
    static ON_STEP: std::cell::RefCell<Option<StepHook>> = const { std::cell::RefCell::new(None) };
}

type StepHook = Box<dyn FnMut(&'static str)>;

/// Arms (or with `None` disarms) the crash at the n-th persisted step.
pub(super) fn crash_at(n: Option<usize>) {
    CRASH_AT.with(|c| c.set(n));
    STEPS.with(|s| s.set(0));
}

pub(super) fn persisted_step(step: &'static str) -> io::Result<()> {
    ON_STEP.with(|h| {
        if let Some(hook) = h.borrow_mut().as_mut() {
            hook(step);
        }
    });
    let n = STEPS.with(|s| {
        let n = s.get();
        s.set(n + 1);
        n
    });
    if CRASH_AT.with(|c| c.get()) == Some(n) {
        return Err(io::Error::other(format!("injected crash after {step}")));
    }
    Ok(())
}

fn injected(e: &impl std::fmt::Display) -> bool {
    e.to_string().contains("injected crash")
}

/// Ruling R9133: crash windows as a class. The copy and then the adoption
/// stop at every persisted step in turn, and the node restarts:
/// - a copy stopped before its last step is refused at startup (never an
///   incomplete copy started), and the source still copies afterwards;
/// - a copy stopped at its last step is complete and verifies;
/// - an adoption stopped at any step completes on the next start and serves
///   the copied data, at the same state as the source at `B`.
#[test]
fn every_persisted_step_of_the_copy_and_adoption_survives_a_crash() {
    let (node, sources) = archived_node("crash-table");
    let binding = |dest: &Path| copied_binding(dest);

    // The copy.
    let mut copy_steps = 0;
    loop {
        let dest = temp_dir(&format!("crash-copy-{copy_steps}"));
        crash_at(Some(copy_steps));
        let out = node.copy_with(&dest, &sources, &|_| {});
        crash_at(None);
        match out {
            Err(e) if injected(&e) => {
                let finished = !dest.join(IN_PROGRESS_NAME).exists();
                if finished {
                    verify_base_copy(&dest).unwrap();
                } else {
                    assert!(
                        matches!(
                            startup_check(&dest, Some(&binding(&dest))),
                            Err(BaseCopyError::Incomplete)
                        ),
                        "step {copy_steps}: a cut-off copy is refused"
                    );
                    assert!(recover_base_copy(&dest, None).is_err());
                }
                copy_steps += 1;
            }
            Err(e) => panic!("step {copy_steps}: {e}"),
            Ok(_) => break,
        }
    }
    assert!(copy_steps >= 5, "the copy has {copy_steps} persisted steps");

    // The adoption.
    let mut adopt_steps = 0;
    loop {
        let dest = temp_dir(&format!("crash-adopt-{adopt_steps}"));
        node.copy_with(&dest, &sources, &|_| {}).unwrap();
        crash_at(Some(adopt_steps));
        let out = startup_check(&dest, Some(&binding(&dest)));
        crash_at(None);
        match out {
            Err(e) if injected(&e) => adopt_steps += 1,
            Err(e) => panic!("adoption step {adopt_steps}: {e}"),
            Ok(()) => break,
        }
        // Restart.
        startup_check(&dest, Some(&binding(&dest))).unwrap();
        assert_eq!(provenance(&dest), [Some(COPIED_ARCHIVE); 2]);
        assert!(!dest.join(ADOPTING_NAME).exists());
        assert!(!dest.join(MANIFEST_NAME).exists());
        let (journal, recovery) = Journal::open_segmented(&dest).unwrap();
        assert_eq!(recovery.total_events, node.events.len() as u64);
        drop(journal);
        assert_serves_copied_archive(&dest);
    }
    assert_eq!(adopt_steps, 5, "every persisted step of the adoption");
}

/// #4438: removing a stale copy stops after every step in turn. What is left
/// is always known as a base copy (its manifest or its marker), or is empty,
/// so the source may remove it again and take a new copy.
#[test]
fn a_removal_cut_off_anywhere_leaves_a_removable_copy() {
    let (node, sources) = archived_node("crash-remove");
    let mut steps = 0;
    loop {
        let dir = temp_dir(&format!("crash-remove-{steps}"));
        node.copy_with(&dir, &sources, &|_| {}).unwrap();
        crash_at(Some(steps));
        let out = remove_base_copy(&dir);
        crash_at(None);
        match out {
            Err(e) if injected(&e) => {
                let left: Vec<_> = fs::read_dir(&dir)
                    .unwrap()
                    .map(|e| e.unwrap().file_name())
                    .collect();
                let known = dir.join(IN_PROGRESS_NAME).exists() || dir.join(MANIFEST_NAME).exists();
                assert!(known || left.is_empty(), "step {steps}: {left:?}");
                if dir.join(IN_PROGRESS_NAME).exists() {
                    assert!(verify_base_copy(&dir).is_err(), "step {steps}");
                }
                remove_base_copy(&dir).unwrap();
                assert!(!dir.exists(), "step {steps}");
                steps += 1;
            }
            Err(e) => panic!("step {steps}: {e}"),
            Ok(()) => break,
        }
        node.copy_with(&dir, &sources, &|_| {}).unwrap();
    }
    assert!(steps > 5, "the removal has {steps} steps");
}

/// A removal holds no handle of its marker at any step: on Windows a deleted
/// file can keep its name until its last handle closes, and the directory
/// could then not go. Unix is where a test can list the open handles.
#[cfg(unix)]
#[test]
fn a_removal_keeps_no_handle_of_its_marker() {
    use std::os::unix::fs::MetadataExt;
    use std::sync::Mutex;

    let dir = temp_dir("remove-handle");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(MANIFEST_NAME), b"{}").unwrap();
    // A second name keeps the inode number from being reused.
    let marker = dir.join(IN_PROGRESS_NAME);
    let kept = temp_dir("remove-handle-kept");
    fs::write(&marker, b"").unwrap();
    fs::hard_link(&marker, &kept).unwrap();
    let id = fs::metadata(&kept).map(|m| (m.dev(), m.ino())).unwrap();
    let is_open = move || {
        let fds: Vec<i32> = fs::read_dir("/dev/fd")
            .unwrap()
            .filter_map(|e| e.unwrap().file_name().to_str()?.parse().ok())
            .collect();
        fds.into_iter().any(|fd| {
            // SAFETY: `fstat` only writes to `stat`, and is read only if it
            // succeeded; a descriptor closed meanwhile is an error.
            let stat = unsafe {
                let mut stat = std::mem::zeroed::<libc::stat>();
                (libc::fstat(fd, &mut stat) == 0).then_some(stat)
            };
            #[allow(clippy::unnecessary_cast, reason = "the types differ per platform")]
            stat.is_some_and(|s| (s.st_dev as u64, s.st_ino as u64) == id)
        })
    };
    let held = fs::File::open(&marker).unwrap();
    assert!(is_open(), "the check sees an open handle");
    drop(held);

    let steps = Arc::new(Mutex::new(Vec::new()));
    let seen = steps.clone();
    let hook: StepHook = Box::new(move |step| seen.lock().unwrap().push((step, is_open())));
    ON_STEP.with(|h| *h.borrow_mut() = Some(hook));
    let out = remove_base_copy(&dir);
    ON_STEP.with(|h| *h.borrow_mut() = None);
    out.unwrap();
    assert!(!dir.exists());
    fs::remove_file(&kept).unwrap();
    assert_eq!(
        *steps.lock().unwrap(),
        [
            ("stale copy marked", false),
            ("stale entry removed", false),
            ("stale copy emptied", false),
            ("stale copy unmarked", false),
        ],
        "(step, marker still open)"
    );
}

/// A removal never writes or deletes through a link: a linked directory (its
/// path with or without a trailing slash) loses its link only, and a file
/// that shares its inode with the marker keeps its bytes.
#[cfg(unix)]
#[test]
fn a_removal_never_reaches_through_a_link() {
    let root = temp_dir("remove-link");
    for (name, files) in [
        ("empty", &[][..]),
        ("stale", &[MANIFEST_NAME, "journal.jsonl"]),
        ("cut-off", &[IN_PROGRESS_NAME, "journal.jsonl"]),
    ] {
        let target = root.join(name);
        fs::create_dir_all(&target).unwrap();
        for file in files {
            fs::write(target.join(file), b"kept").unwrap();
        }
        let link = root.join(format!("{name}-link"));
        for path in [link.clone(), link.join("")] {
            std::os::unix::fs::symlink(&target, &link).unwrap();
            remove_base_copy(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            assert!(fs::symlink_metadata(&link).is_err(), "{name}: still linked");
            assert_eq!(fs::read_dir(&target).unwrap().count(), files.len());
            for file in files {
                assert_eq!(fs::read(target.join(file)).unwrap(), b"kept", "{name}");
            }
        }
    }

    let foreign = root.join("foreign");
    fs::write(&foreign, b"kept").unwrap();
    let dir = root.join("copy");
    fs::create_dir(&dir).unwrap();
    fs::hard_link(&foreign, dir.join(IN_PROGRESS_NAME)).unwrap();
    remove_base_copy(&dir).unwrap();
    assert!(!dir.exists());
    assert_eq!(fs::read(&foreign).unwrap(), b"kept");
    fs::remove_dir_all(&root).unwrap();
}

/// #4424: the persisted steps of a pull ([`crate::basecopy_transfer`]'s
/// `start` and `finish`) and of the attach's recovery
/// ([`crate::basecopy_transfer::recover_pulled_copy`], then
/// [`crate::basecopy_transfer::finish_recovery`]) stop in turn, and the attach
/// runs again: it ends at the source's state at `B`, with the copied archive
/// adopted and no recovery record left. A crash once the pull finished moves
/// no bytes again.
#[test]
fn every_persisted_step_of_the_pull_and_its_recovery_survives_a_crash() {
    use crate::basecopy_transfer::{
        DirSource, PullOptions, check_attached, finish_recovery, pull_base_copy, record_attached,
        recover_pulled_copy,
    };
    let (node, sources) = archived_node("crash-pull");
    let outbox = temp_dir("crash-pull-outbox");
    let manifest = node.copy_with(&outbox, &sources, &|_| {}).unwrap();
    let total: u64 = manifest.files.iter().map(|f| f.bytes).sum();
    let b = manifest.base_position;
    let pull =
        |dest: &Path| pull_base_copy(&mut DirSource::new(&outbox), dest, &PullOptions::default());
    // One attach: the pull, then the recovery, then the record goes.
    let attach = |dest: &Path| -> io::Result<u64> {
        let moved = pull(dest)
            .map_err(|e| io::Error::other(e.to_string()))?
            .transferred;
        let (_, recovery, m) = recover_pulled_copy(dest, Some(&copied_binding(dest)))?;
        assert_eq!(m, manifest);
        assert_eq!(recovery.total_events, b);
        // As `standby attach` ends: the attach record, then the recovery
        // record goes, as the last durable step.
        record_attached(dest, "http://source.example.com", "journal", None)?;
        finish_recovery(dest)?;
        Ok(moved)
    };
    let attached = |dest: &Path, step: usize| {
        assert!(!dest.join(RECOVERING_NAME).exists(), "step {step}");
        assert!(!dest.join(MANIFEST_NAME).exists(), "step {step}");
        assert!(!dest.join(ADOPTING_NAME).exists(), "step {step}");
        assert!(!dest.join(IN_PROGRESS_NAME).exists(), "step {step}");
        check_attached(dest, "http://source.example.com").unwrap();
        assert_eq!(provenance(dest), [Some(COPIED_ARCHIVE); 2], "step {step}");
        let (engine, recovery) = crate::seglog::recover(dest).unwrap();
        assert_eq!(recovery.total_events, b, "step {step}");
        let reference =
            nanobpmn_engine_core::Engine::replay(node.events[..b as usize].iter().cloned());
        assert_eq!(engine_json(&engine), engine_json(&reference), "step {step}");
    };

    let mut steps = 0;
    let mut pulled_at = None;
    loop {
        let dest = temp_dir(&format!("crash-pull-{steps}"));
        crash_at(Some(steps));
        let out = attach(&dest);
        crash_at(None);
        match out {
            Err(e) if injected(&e) => {
                // The pull ended once the in-progress marker is gone; every
                // byte is on disk once it wrote the manifest.
                let pulled = !dest.join(IN_PROGRESS_NAME).exists();
                let all_bytes = pulled
                    || dest.join(MANIFEST_NAME).exists()
                    || dest.join(RECOVERING_NAME).exists();
                if pulled && pulled_at.is_none() {
                    pulled_at = Some(steps);
                }
                if pulled && !dest.join(RECOVERING_NAME).exists() {
                    // Cut off at its last step: the attach is done.
                    check_attached(&dest, "http://source.example.com").unwrap();
                    attached(&dest, steps);
                    steps += 1;
                    continue;
                }
                // Run the attach again.
                let moved = attach(&dest).unwrap();
                if all_bytes {
                    assert_eq!(moved, 0, "step {steps}: no byte moves again");
                } else {
                    assert!(moved <= total, "step {steps}");
                }
                attached(&dest, steps);
                steps += 1;
            }
            Err(e) => panic!("step {steps}: {e}"),
            Ok(moved) => {
                assert_eq!(moved, total);
                attached(&dest, steps);
                break;
            }
        }
    }
    // start: 2, finish: 4, adoption: 5, finish_recovery: 1.
    assert_eq!(
        steps, 12,
        "every persisted step of the pull and its recovery"
    );
    assert_eq!(pulled_at, Some(5), "the pull ends at its last step");
}

/// A listed file replaced by a symlink (to a byte-identical file, so the
/// checksums still match) is refused: the restored node would open the link
/// target, e.g. the source's journal, for append.
#[cfg(unix)]
#[test]
fn a_listed_file_replaced_by_a_symlink_is_refused() {
    let node = Node::loaded("listed-symlink", 0);
    let dest = temp_dir("listed-symlink-dest");
    node.copy(&dest).unwrap();
    let target = dest.join(ACTIVE_NAME);
    let elsewhere = temp_dir("listed-symlink-target");
    fs::create_dir_all(&elsewhere).unwrap();
    let real = elsewhere.join("journal.jsonl");
    fs::copy(&target, &real).unwrap();
    fs::remove_file(&target).unwrap();
    std::os::unix::fs::symlink(&real, &target).unwrap();
    let err = verify_base_copy(&dest).unwrap_err();
    assert!(
        matches!(&err, BaseCopyError::Corrupt(m) if m.contains("not a regular file")),
        "{err}"
    );
}

#[cfg(unix)]
type Link = fn(&Path, &Path) -> io::Result<()>;

/// Plants `target` as a second name of a file outside the copy holding the
/// same bytes, so checksums still match.
#[cfg(unix)]
fn alias(target: &Path, outside: &Path, link: Link) {
    let bytes = fs::read(target).unwrap_or_else(|_| b"outside".to_vec());
    let _ = fs::remove_file(target);
    fs::write(outside, bytes).unwrap();
    link(outside, target).unwrap();
}

/// #4382: every file of a copy is the copy's own. Each file on disk in turn,
/// and each reserved name (the adoption staging file, which adoption writes
/// through, among them), is replaced by a symlink or a hard link to a
/// byte-identical file outside the copy: verification and the start refuse
/// it, and the outside file keeps its bytes.
#[cfg(unix)]
#[test]
fn a_file_shared_with_another_directory_is_refused() {
    let (node, sources) = archived_node("shared-file");
    let dest = temp_dir("shared-file-dest");
    let manifest = node.copy_with(&dest, &sources, &|_| {}).unwrap();
    let outside_dir = temp_dir("shared-file-outside");
    fs::create_dir_all(&outside_dir).unwrap();
    let outside = outside_dir.join("outside");

    let mut names: Vec<String> = manifest.files.iter().map(|f| f.path.clone()).collect();
    assert!(names.iter().any(|n| n == ACTIVE_NAME));
    assert!(names.iter().any(|n| n.starts_with("external/")));
    names.extend(RESERVED_NAMES.iter().map(|n| (*n).to_string()));
    let links: [(&str, Link); 2] = [
        ("not a regular file", |from, to| {
            std::os::unix::fs::symlink(from, to)
        }),
        ("hard link", |from, to| fs::hard_link(from, to)),
    ];
    for name in &names {
        let target = dest.join(name);
        let original = fs::read(&target).ok();
        for (reason, link) in links {
            alias(&target, &outside, link);
            let before = fs::read(&outside).unwrap();
            let err = verify_base_copy(&dest).unwrap_err();
            assert!(
                matches!(&err, BaseCopyError::Corrupt(m) if m.contains(name) && m.contains(reason)),
                "{name}: {err}"
            );
            assert!(
                startup_check(&dest, Some(&copied_binding(&dest))).is_err(),
                "{name}: {reason}"
            );
            assert!(dest.join(MANIFEST_NAME).exists(), "{name}: {reason}");
            assert_eq!(fs::read(&outside).unwrap(), before, "{name}: {reason}");
            fs::remove_file(&target).unwrap();
            fs::remove_file(&outside).unwrap();
            if let Some(bytes) = &original {
                fs::write(&target, bytes).unwrap();
            }
        }
    }
    // Untampered again, the copy is adopted.
    verify_base_copy(&dest).unwrap();
    startup_check(&dest, Some(&copied_binding(&dest))).unwrap();
    assert_serves_copied_archive(&dest);
}

/// #4382: a control file read before the directory walk (the manifest, the
/// adoption marker) is checked before it is opened, so a link to a device is
/// refused unread; and a dangling link counts as present, so it never passes
/// for an ordinary directory that needs no verification.
#[cfg(unix)]
#[test]
fn a_linked_control_file_is_refused_before_it_is_read() {
    let (node, sources) = archived_node("linked-control");
    let dest = temp_dir("linked-control-dest");
    node.copy_with(&dest, &sources, &|_| {}).unwrap();
    let missing = temp_dir("linked-control-missing").join("gone");
    let binding = copied_binding(&dest);
    let start = || startup_check(&dest, Some(&binding));
    let refused = |name: &str, r: Result<(), BaseCopyError>| {
        assert!(
            matches!(&r, Err(BaseCopyError::Corrupt(m))
                if m.contains(name) && m.contains("not a regular file")),
            "{name}: {r:?}"
        );
    };

    let manifest = dest.join(MANIFEST_NAME);
    let raw = fs::read(&manifest).unwrap();
    for to in [Path::new("/dev/null"), &missing] {
        fs::remove_file(&manifest).unwrap();
        std::os::unix::fs::symlink(to, &manifest).unwrap();
        refused(MANIFEST_NAME, verify_base_copy(&dest).map(|_| ()));
        refused(MANIFEST_NAME, start());
        let layout = StoreLayout {
            segmented: false,
            partitions: 1,
            single_node: true,
        };
        assert!(check_store_paths(&dest, None, None, layout).is_err());
    }
    fs::remove_file(&manifest).unwrap();
    fs::write(&manifest, &raw).unwrap();

    let marker = dest.join(ADOPTING_NAME);
    for to in [Path::new("/dev/null"), &missing] {
        std::os::unix::fs::symlink(to, &marker).unwrap();
        refused(ADOPTING_NAME, start());
        fs::remove_file(&marker).unwrap();
    }

    let in_progress = dest.join(IN_PROGRESS_NAME);
    std::os::unix::fs::symlink(&missing, &in_progress).unwrap();
    assert!(matches!(
        verify_base_copy(&dest),
        Err(BaseCopyError::Incomplete)
    ));
    assert!(matches!(start(), Err(BaseCopyError::Incomplete)));
    fs::remove_file(&in_progress).unwrap();

    let record = dest.join(RECOVERING_NAME);
    for to in [Path::new("/dev/null"), &missing] {
        std::os::unix::fs::symlink(to, &record).unwrap();
        refused(
            RECOVERING_NAME,
            read_own_file(&dest, RECOVERING_NAME).map(|_| ()),
        );
        fs::remove_file(&record).unwrap();
    }

    start().unwrap();
    assert_serves_copied_archive(&dest);
}

/// A torn console-settings read (the console writes it in place, outside the
/// barrier) refuses the copy instead of shipping bytes that fall back to
/// defaults on the restored node.
#[test]
fn torn_console_settings_refuse_the_copy() {
    let node = Node::loaded("torn-settings", 0);
    fs::write(node.dir.join("console-settings.json"), b"{\"term").unwrap();
    let dest = temp_dir("torn-settings-dest");
    let err = node.copy(&dest).unwrap_err();
    assert!(err.to_string().contains("not valid JSON"), "{err}");
    fs::write(node.dir.join("console-settings.json"), b"{}").unwrap();
    let dest = temp_dir("torn-settings-dest2");
    node.copy(&dest).unwrap();
}

/// #4329 review: a copy is adopted only by a node configured with the copied
/// journal and read model. Any other path is refused before the manifest is
/// retired, so correcting the configuration still adopts the copy.
#[test]
fn a_copy_is_refused_unless_the_node_opens_its_stores() {
    let own = StoreLayout {
        segmented: true,
        partitions: 1,
        single_node: true,
    };
    let other = StoreLayout {
        partitions: 2,
        ..own
    };
    let node = Node::loaded("store-paths", 0);
    let dest = temp_dir("store-paths-dest");
    let elsewhere = temp_dir("store-paths-elsewhere");
    fs::create_dir_all(&elsewhere).unwrap();
    node.copy(&dest).unwrap();
    let (journal, db) = (dest.join("journal.jsonl"), dest.join("read-model.sqlite"));
    for (j, d) in [
        (Some(journal.clone()), Some(dest.join("history.sqlite"))),
        (
            Some(journal.clone()),
            Some(elsewhere.join("read-model.sqlite")),
        ),
        (Some(journal.clone()), None),
        (Some(elsewhere.join("journal.jsonl")), Some(db.clone())),
        (None, Some(db.clone())),
    ] {
        assert!(
            matches!(
                check_store_paths(&dest, j.as_deref(), d.as_deref(), own),
                Err(BaseCopyError::Adoption(_))
            ),
            "{j:?} {d:?}"
        );
        assert!(dest.join(MANIFEST_NAME).exists());
    }
    // The legacy journal ignores the copied snapshot and segments; several
    // partitions or nodes open other read-model files.
    for layout in [
        StoreLayout {
            segmented: false,
            ..own
        },
        other,
        StoreLayout {
            single_node: false,
            ..own
        },
    ] {
        assert!(
            matches!(
                check_store_paths(&dest, Some(&journal), Some(&db), layout),
                Err(BaseCopyError::Adoption(_))
            ),
            "{layout:?}"
        );
        assert!(dest.join(MANIFEST_NAME).exists());
    }
    // The same directory under another spelling is still the copy.
    let spelled = dest.join(".").join("read-model.sqlite");
    check_store_paths(&dest, Some(&journal), Some(&spelled), own).unwrap();
    startup_check(&dest, None).unwrap();
    // An adopted copy, like any ordinary node directory, is not restricted.
    let renamed = dest.join("history.sqlite");
    check_store_paths(&dest, Some(&journal), Some(&renamed), other).unwrap();
    // A crash part-way through adoption keeps the restriction.
    fs::write(dest.join(ADOPTING_NAME), b"{}").unwrap();
    assert!(check_store_paths(&dest, Some(&journal), Some(&renamed), other).is_err());
}

/// #4548: a node that took documents over serves exactly those.
#[test]
fn handed_over_documents_must_be_the_configured_store() {
    let layout = StoreLayout {
        segmented: true,
        partitions: 1,
        single_node: true,
    };
    let dir = temp_dir("layout-documents");
    fs::create_dir_all(&dir).unwrap();
    let (journal, db) = (dir.join("journal.jsonl"), dir.join("read-model.sqlite"));
    let check =
        |documents: Option<&Path>| check_layout(&dir, Some(&journal), Some(&db), layout, documents);
    check(None).unwrap();
    check(Some(&dir.join("elsewhere"))).unwrap();
    let own = documents_dir(&dir);
    fs::create_dir_all(&own).unwrap();
    for other in [None, Some(dir.as_path())] {
        let err = check(other).unwrap_err().to_string();
        assert!(err.contains("NANOBPM_DOCUMENT_STORE_PATH"), "{err}");
    }
    check(Some(&own)).unwrap();
    check(Some(&dir.join("./external/documents"))).unwrap();
}

/// #4548: a recorded document handover fails closed when its store is gone.
#[test]
fn a_recorded_document_handover_requires_its_store() {
    let layout = StoreLayout {
        segmented: true,
        partitions: 1,
        single_node: true,
    };
    let dir = temp_dir("layout-documents-missing");
    fs::create_dir_all(&dir).unwrap();
    let (journal, db) = (dir.join("journal.jsonl"), dir.join("read-model.sqlite"));
    let check =
        |documents: Option<&Path>| check_layout(&dir, Some(&journal), Some(&db), layout, documents);
    let ticket = crate::handover::Ticket {
        attempt: "a".into(),
        position: 1,
        standby_id: "s".into(),
        documents: Some(3),
    };
    let own = documents_dir(&dir);
    // Also while the go-live is under way.
    for record in [
        crate::handover::Record::Applied {
            ticket: ticket.clone(),
            new_leader: "http://new.example.com".into(),
        },
        crate::handover::Record::FenceProof {
            ticket: ticket.clone(),
        },
        crate::handover::Record::Leading {
            ticket,
            source_unreachable: false,
            activated: false,
            documents_changed: false,
        },
    ] {
        crate::handover::store(&dir, &record).unwrap();
        for configured in [None, Some(own.as_path())] {
            let err = check(configured).unwrap_err().to_string();
            assert!(err.contains("missing"), "{err}");
        }
    }
    fs::create_dir_all(&own).unwrap();
    assert!(check(None).is_err());
    check(Some(&own)).unwrap();
}

/// #4548: whether a directory took documents over is its own history, not
/// the ticket of a later handover in which it was the source: a node that
/// took over from a source without a local store, and then handed over with
/// one kept elsewhere, still starts on that store after the rollback.
#[test]
fn a_later_handover_does_not_make_a_source_take_documents_over() {
    let layout = StoreLayout {
        segmented: true,
        partitions: 1,
        single_node: true,
    };
    for took in [false, true] {
        let dir = temp_dir("layout-documents-later-handover");
        fs::create_dir_all(&dir).unwrap();
        let (journal, db) = (dir.join("journal.jsonl"), dir.join("read-model.sqlite"));
        let ticket = |documents| crate::handover::Ticket {
            attempt: "a".into(),
            position: 1,
            standby_id: "s".into(),
            documents,
        };
        let leading = crate::handover::Record::Leading {
            ticket: ticket(took.then_some(2)),
            source_unreachable: false,
            activated: false,
            documents_changed: false,
        };
        crate::handover::store(&dir, &leading).unwrap();
        let fenced =
            crate::handover::fence(&dir, ticket(Some(3)), "http://new.example.com".into()).unwrap();
        assert_eq!(fenced.took_documents(), took);
        let crate::handover::Record::Fenced {
            ticket,
            took_over,
            took_documents,
            ..
        } = fenced
        else {
            panic!("not fenced");
        };
        let resumed = crate::handover::Record::Resumed {
            ticket,
            took_over,
            took_documents,
        };
        assert_eq!(resumed.took_documents(), took);
        crate::handover::store(&dir, &resumed).unwrap();
        let elsewhere = dir.join("elsewhere");
        let result = check_layout(&dir, Some(&journal), Some(&db), layout, Some(&elsewhere));
        if took {
            let err = result.unwrap_err().to_string();
            assert!(err.contains("missing"), "{err}");
        } else {
            result.unwrap();
        }
    }
}

#[test]
fn sync_dirs_under_parent_of_a_bare_relative_root_is_dot() {
    assert_eq!(parent_dir_of(Path::new("standby")), Path::new("."));
    assert_eq!(parent_dir_of(Path::new("a/standby")), Path::new("a"));
    let root = temp_dir("sync-parent");
    fs::create_dir_all(root.join("external/p0")).unwrap();
    let seen = std::cell::RefCell::new(Vec::new());
    sync_dirs_under_with(&root, &|d| {
        seen.borrow_mut().push(d.to_path_buf());
        Ok(())
    })
    .unwrap();
    let seen = seen.into_inner();
    assert_eq!(seen.last().map(PathBuf::as_path), root.parent());
    assert!(seen.contains(&root.join("external/p0")));
}

#[test]
fn sync_dirs_under_propagates_an_intermediate_sync_failure() {
    let root = temp_dir("sync-fail");
    let bad = root.join("external/history-archive/p0");
    fs::create_dir_all(&bad).unwrap();
    let err = sync_dirs_under_with(&root, &|d| {
        if d == bad {
            Err(io::Error::other("EIO"))
        } else {
            Ok(())
        }
    })
    .unwrap_err();
    assert_eq!(err.to_string(), "EIO");
}

/// #4454: the copy holds the pinned documents as `settle` leaves them at
/// `B`, whether or not the live store lies in the journal directory. The
/// server pins them by hard links, which the copy must not inherit (#4382).
#[test]
fn the_copy_holds_the_documents_settled_at_its_position() {
    let node = Node::loaded("documents", 2);
    let store = node.dir.join("documents");
    let pinned = store.join(".pinned");
    fs::create_dir_all(&pinned).unwrap();
    fs::write(store.join("live.bin"), b"live").unwrap();
    fs::write(pinned.join("a.bin"), b"a").unwrap();
    fs::write(pinned.join("a.json"), b"{}").unwrap();
    let (live, at) = (store.clone(), pinned.clone());
    let documents = |settle: SettleDocuments| BaseCopySources {
        documents: Some(DocumentsSource {
            store: store.clone(),
            pinned: pinned.clone(),
            settle,
        }),
        ..node.sources()
    };
    let dest = temp_dir("documents-dest");
    let settled = documents(std::sync::Arc::new(move |base| {
        fs::remove_file(at.join("a.bin"))?;
        fs::remove_file(at.join("a.json"))?;
        fs::write(live.join("b.bin"), base.to_string())?;
        fs::hard_link(live.join("b.bin"), at.join("b.bin"))?;
        Ok(42)
    }));
    let manifest = node.copy_with(&dest, &settled, &|_| {}).unwrap();
    assert_eq!(manifest.documents_seq, Some(42));
    let names: Vec<String> = fs::read_dir(documents_dir(&dest))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, ["b.bin"]);
    assert_eq!(
        fs::read_to_string(documents_dir(&dest).join("b.bin")).unwrap(),
        manifest.base_position.to_string()
    );
    verify_base_copy(&dest).unwrap();
    // The documents are checksummed like everything else.
    fs::write(documents_dir(&dest).join("b.bin"), b"x").unwrap();
    assert!(verify_base_copy(&dest).is_err());

    // A log that ended meanwhile refuses the copy, rather than write one
    // without the documents.
    let refused = documents(std::sync::Arc::new(|_| Err(io::Error::other("ended"))));
    let dest = temp_dir("documents-refused");
    assert!(node.copy_with(&dest, &refused, &|_| {}).is_err());
}

fn open_split(path: &Path, end: u64) -> ReadStore {
    open_split_shard(path, 0, end)
}

pub(super) fn open_split_shard(path: &Path, partition: u64, end: u64) -> ReadStore {
    let config = SplitConfig {
        partition,
        segment_instances: 2,
        batch_units: 2,
        ..SplitConfig::default()
    };
    let log = LogRange { floor: 0, end };
    ReadStore::open_split(path, config, log, 0, Box::new(|| None)).expect("split read model")
}

/// ADR 0075 (L3): a copy taken while instances move, and change after they
/// moved, holds each of them once and as they were at the barrier; the files
/// of the history are listed and verified like every other store.
#[test]
fn the_copy_of_a_split_read_model_fits_together_while_instances_move() {
    let mut node = Node::loaded_with("split", 0, |path| open_split(path, 0));
    let keys: Vec<u64> = node
        .store
        .split_view(Scope::All)
        .unwrap()
        .instances()
        .unwrap()
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    let total = keys.len();
    assert_eq!(total, 40);
    for key in &keys[..9] {
        node.apply(Command::cancel_instance(*key));
    }
    node.export_up_to(node.events.len());
    // Some have moved when the copy starts; the rest move while it runs.
    for _ in 0..2 {
        assert_eq!(node.store.move_completed().unwrap().moved, 2);
    }
    assert_eq!(unclassified(&node.dir).unwrap(), Vec::<String>::new());
    let places = |store: &ReadStore| {
        let mut list = store.split_view(Scope::All).unwrap().instances().unwrap();
        list.sort_by_key(|(key, _)| *key);
        list
    };
    let at_barrier = places(&node.store);

    let dest = temp_dir("split-dest");
    let manifest = node
        .copy_with(&dest, &node.sources(), &|stage| {
            if stage == CopyStage::Copying {
                while node.store.move_completed().unwrap().moved > 0 {}
            }
        })
        .unwrap();
    assert_ne!(places(&node.store), at_barrier, "the source moved on");
    let names: Vec<&str> = manifest.files.iter().map(|f| f.path.as_str()).collect();
    for name in [
        "read-model.history.ledger.sqlite",
        "read-model.history.1.sqlite",
    ] {
        assert!(names.contains(&name), "{name} is not in {names:?}");
    }
    verify_base_copy(&dest).unwrap();

    let copied = open_split(&dest.join("read-model.sqlite"), manifest.base_position);
    assert_eq!(places(&copied), at_barrier);
    while copied.move_completed().unwrap().moved > 0 {}
    assert_eq!(places(&copied).len(), total);
    drop(copied);

    // A copy whose history file is missing or changed is refused.
    let dest = temp_dir("split-tampered");
    node.copy(&dest).unwrap();
    let segment = dest.join("read-model.history.1.sqlite");
    fs::write(&segment, b"tampered").unwrap();
    assert!(verify_base_copy(&dest).is_err());
    fs::remove_file(&segment).unwrap();
    assert!(verify_base_copy(&dest).is_err());
}

/// #4899: a power loss while a split read model is copied leaves a copy that
/// is refused, or a whole one. Without the sync of a history file or of the
/// names in the copy, one of the disks is neither.
#[cfg(unix)]
#[test]
fn a_power_loss_while_a_split_read_model_is_copied_leaves_no_partial_copy() {
    use crate::powerloss::{Loss, Recorder};
    let mut node = Node::loaded_with("split-loss", 0, |path| open_split(path, 0));
    let instances = |store: &ReadStore| {
        let mut list = store.split_view(Scope::All).unwrap().instances().unwrap();
        list.sort_by_key(|(key, _)| *key);
        list
    };
    let keys: Vec<u64> = instances(&node.store).into_iter().map(|(k, _)| k).collect();
    for key in &keys[..5] {
        node.apply(Command::cancel_instance(*key));
    }
    node.export_up_to(node.events.len());
    while node.store.move_completed().unwrap().moved > 0 {}
    let want = instances(&node.store);

    let restored = temp_dir("split-loss-restored");
    let check = |ignored: Option<fn(&str) -> bool>| -> Result<(), String> {
        let dest = temp_dir("split-loss-dest");
        fs::create_dir_all(&dest).unwrap();
        let recorder = Recorder::start_with_stores(&dest);
        if let Some(ignored) = ignored {
            recorder.ignore_syncs(ignored);
        }
        let position = node.copy(&dest).unwrap().base_position;
        let images = recorder.take_images();
        drop(recorder);
        let last = images.iter().rposition(|i| i.loss == Loss::Everything);
        let (mut refused, mut whole) = (0, 0);
        for (n, image) in images.iter().enumerate() {
            image.restore(&restored);
            let at = format!(
                "image {n}, {:?} lost, left {:?}",
                image.loss,
                image.files.keys()
            );
            if image.files.is_empty() {
                continue;
            }
            // What the server asks before it opens a store.
            match startup_check(&restored, None) {
                Err(e) if Some(n) == last => return Err(format!("finished, but {e}: {at}")),
                Err(_) => {
                    assert!(verify_base_copy(&restored).is_err(), "{at}");
                    refused += 1;
                }
                Ok(()) => {
                    if !image.files.contains_key(MANIFEST_NAME) {
                        return Err(format!("a partial copy is started: {at}"));
                    }
                    let copied = open_split(&restored.join(READ_MODEL_NAME), position);
                    if instances(&copied) != want {
                        return Err(format!("the copy differs: {at}"));
                    }
                    whole += 1;
                }
            }
        }
        assert!(refused > 0 && whole > 0, "{refused} refused, {whole} whole");
        Ok(())
    };
    check(None).unwrap();
    let without_a_file = check(Some(|p| p.contains(".history.")));
    println!("{}", without_a_file.expect_err("a history file"));
    let without_the_names = check(Some(str::is_empty));
    println!("{}", without_the_names.expect_err("the names in the copy"));
}

/// A node with a split read model whose `keys` completed: 20 of 40, 12 moved.
fn split_node(tag: &str) -> (Node, Vec<u64>) {
    let mut node = Node::loaded_with(tag, 0, |path| open_split(path, 0));
    let keys: Vec<u64> = shown(&node.store).into_iter().take(20).collect();
    for key in &keys {
        node.apply(Command::cancel_instance(*key));
    }
    node.export_up_to(node.events.len());
    for _ in 0..6 {
        assert_eq!(node.store.move_completed().unwrap().moved, 2);
    }
    (node, keys)
}

fn shown(store: &ReadStore) -> Vec<u64> {
    let view = store.split_view(Scope::All).unwrap();
    let mut keys: Vec<u64> = view.instances().unwrap().iter().map(|i| i.0).collect();
    keys.sort_unstable();
    keys
}

fn digest(path: &Path) -> nanobpmn_read_model::digest::HistoryDigest {
    let conn = Connection::open(path).unwrap();
    let schema = nanobpmn_read_model::digest::schema_info(&conn).unwrap();
    let plan = nanobpmn_read_model::digest::DigestPlan::full(&schema);
    digest_files(path, &plan).unwrap()
}

/// Copies `node` while `meanwhile` runs, after the hot store was copied and
/// before the history files are, and checks that the copy is the state at the
/// barrier.
fn copy_split_during(node: &Node, tag: &str, meanwhile: impl Fn(&ReadStore)) -> PathBuf {
    let source = node.dir.join("read-model.sqlite");
    let before = (shown(&node.store), digest(&source));
    let dest = temp_dir(tag);
    let manifest = node
        .copy_with(&dest, &node.sources(), &|stage| {
            if stage == CopyStage::Copying {
                meanwhile(&node.store);
            }
        })
        .unwrap();
    verify_base_copy(&dest).unwrap();
    let copy = dest.join("read-model.sqlite");
    assert_ne!(digest(&source), before.1, "the source did not change");
    assert_eq!(digest(&copy), before.1);
    let copied = open_split(&copy, manifest.base_position);
    assert_eq!(shown(&copied), before.0);
    drop(copied);
    dest
}

/// ADR 0075 (L3): late changes, deletions, retention and new files during the
/// copy. The files are pinned with the hot store, so none of it reaches the
/// copy, not even in a file that is copied after it.
#[test]
fn every_writer_of_a_split_read_model_may_run_during_the_copy() {
    let (node, keys) = split_node("split-writers");
    let segments = || {
        let names = fs::read_dir(&node.dir).unwrap();
        names
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.starts_with("read-model.history.") && n.ends_with(".sqlite"))
            .collect::<BTreeSet<_>>()
    };
    let before = segments();
    copy_split_during(&node, "split-writers-dest", |store| {
        let late = Event::VariablesUpdated {
            instance_key: keys[0],
            variables: std::collections::BTreeMap::from([("late".to_string(), Value::Int(1))]),
        };
        let deletion = Event::ProcessInstanceHistoryDeleted {
            instance_key: keys[2],
        };
        store.export(&[&late, &deletion]).unwrap();
        while store.move_completed().unwrap().moved > 0 {}
        store.set_split_limits(RetentionLimits {
            mode: RetentionMode::Off,
            max_bytes: 0,
            max_instances: 6,
            max_age_ms: 0,
        });
        assert!(store.enforce_retention(None).unwrap().segments > 0);
    });
    let after = segments();
    assert!(before.difference(&after).next().is_some(), "none dropped");
    assert!(after.difference(&before).next().is_some(), "none created");
}

/// A wipe and the retraction of lost events during the copy leave it alone. A
/// copy that starts before the rebuild ended is refused.
#[test]
fn a_wipe_and_a_retraction_during_the_copy_do_not_reach_it() {
    let (node, keys) = split_node("split-wipe");
    // The log loses the last cancellations.
    let end = node.events.len() - 30;
    let log: Vec<&Event> = node.events[..end].iter().collect();
    let begin = |store: &ReadStore| {
        store.set_split_log_range(LogRange {
            floor: 0,
            end: end as u64,
        });
        store.reset().unwrap();
        store.begin_split_rebuild().unwrap();
    };
    copy_split_during(&node, "split-wipe-dest", |store| {
        begin(store);
        store.export(&log).unwrap();
        store.finish_split_rebuild().unwrap();
        while store.move_completed().unwrap().moved > 0 {}
    });
    assert_eq!(shown(&node.store).len(), 40);
    let moved = node.store.split_view(Scope::Instance(keys[19])).unwrap();
    assert!(
        moved
            .instances()
            .unwrap()
            .iter()
            .any(|(k, _)| *k == keys[19]),
        "the withdrawn completion hid its instance"
    );

    begin(&node.store);
    let dest = temp_dir("split-wipe-refused");
    let refused = node.copy(&dest).unwrap_err().to_string();
    assert!(refused.contains("rebuil"), "{refused}");
    assert!(verify_base_copy(&dest).is_err());
}

/// Retention deletes what is left of the terminal archive during the copy.
#[test]
fn the_incomplete_records_expire_during_the_copy_and_stay_in_it() {
    let (mut node, _) = split_node("split-incomplete");
    let path = node.dir.join("read-model.sqlite");
    let records = |dir: &Path| dir.join("read-model.incomplete.sqlite");
    let conn = Connection::open(records(&node.dir)).unwrap();
    conn.execute_batch(
        "CREATE TABLE process_instances (key INTEGER); \
         INSERT INTO process_instances VALUES (8), (9);",
    )
    .unwrap();
    drop(conn);
    node.store = ReadStore::open(None).unwrap();
    node.store = open_split(&path, node.events.len() as u64);
    assert_eq!(node.store.incomplete_records().unwrap().0, 2);
    let dest = copy_split_during(&node, "split-incomplete-dest", |store| {
        store.set_split_limits(RetentionLimits {
            mode: RetentionMode::Drop,
            max_bytes: 0,
            max_instances: 0,
            max_age_ms: 0,
        });
        assert_eq!(store.enforce_retention(None).unwrap().incomplete, 2);
    });
    assert!(!records(&node.dir).exists());
    assert_eq!(dump_tables(&records(&dest))[0].1.len(), 2);
}
