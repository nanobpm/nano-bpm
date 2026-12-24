//! Base copy (#4329): inventory, consistency at `B`, refusal of incomplete or
//! corrupt copies, and SQLite copies under the cold-jobs archiver.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use nanobpmn_engine_core::{Command, Event, ProcessBuilder, ProcessDefinition};
use nanobpmn_read_model::ReadStore;

use super::*;
use crate::journal::Journal;
use crate::seglog::{compact, write_snapshot};

fn demo() -> ProcessDefinition {
    ProcessBuilder::new("demo")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid demo process")
}

fn temp_dir(tag: &str) -> PathBuf {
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
struct Node {
    dir: PathBuf,
    journal: Journal,
    shared: Arc<SegShared>,
    store: ReadStore,
    events: Vec<Event>,
    exported: usize,
}

impl Node {
    fn loaded(tag: &str, unexported: usize) -> Self {
        let dir = temp_dir(tag);
        let (journal, recovery) = Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);
        let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).expect("read model");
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
}

/// Every table of a SQLite file, row by row, in a stable order.
fn dump_tables(db: &Path) -> Vec<(String, Vec<String>)> {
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

fn engine_json(engine: &Engine) -> serde_json::Value {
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
    let err = create_base_copy(
        &node.shared,
        &node.permit(),
        &dest,
        &BaseCopyOptions::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("mystery.dat"), "{err}");
    assert!(verify_base_copy(&dest).is_err(), "no manifest was written");
}

#[test]
fn a_pending_read_model_reseed_refuses_the_copy() {
    let node = Node::loaded("reseed", 0);
    fs::write(node.dir.join(format!("{RESEED_PENDING_PREFIX}0.1")), b"x").unwrap();
    let dest = temp_dir("reseed-dest");
    let err = create_base_copy(
        &node.shared,
        &node.permit(),
        &dest,
        &BaseCopyOptions::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("refused"), "{err}");
}

#[test]
fn the_copy_needs_the_permit_of_the_journal_it_copies() {
    let node = Node::loaded("permit", 0);
    let other = SegShared::legacy(node.dir.join("other.jsonl"));
    let foreign = other.try_checkpoint_permit().unwrap();
    let err = create_base_copy(
        &node.shared,
        &foreign,
        &temp_dir("permit-dest"),
        &BaseCopyOptions::default(),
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
        let manifest = create_base_copy(
            &node.shared,
            &node.permit(),
            &dest,
            &BaseCopyOptions::default(),
        )
        .unwrap();
        let b = (node.events.len() - unexported) as u64;
        assert_eq!(manifest.base_position, b);
        assert!(manifest.snapshot_covered > 0 && manifest.snapshot_covered <= b);

        let (engine, recovery, _) = recover_base_copy(&dest).unwrap();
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
    let manifest = create_base_copy(
        &node.shared,
        &node.permit(),
        &dest,
        &BaseCopyOptions::default(),
    )
    .unwrap();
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
    assert!(recover_base_copy(&dest).is_err());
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

    // Incomplete: no manifest (the copy was cut off before its last step).
    fs::remove_file(dest.join(MANIFEST_NAME)).unwrap();
    assert!(matches!(
        verify_base_copy(&dest),
        Err(BaseCopyError::Incomplete)
    ));
    assert!(recover_base_copy(&dest).is_err());
}

#[test]
fn the_destination_must_be_empty() {
    let node = Node::loaded("dest-empty", 0);
    let dest = temp_dir("dest-empty-dest");
    fs::create_dir_all(&dest).unwrap();
    fs::write(dest.join("old"), b"x").unwrap();
    let err = create_base_copy(
        &node.shared,
        &node.permit(),
        &dest,
        &BaseCopyOptions::default(),
    )
    .unwrap_err();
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
    let opts = BaseCopyOptions {
        external: vec![("history-archive".into(), ext.clone())],
    };
    let _ = &alias;
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut dests = vec![ext.join("copy"), node.dir.join("copy")];
    #[cfg(unix)]
    dests.push(alias.join("copy"));
    for dest in dests {
        let before_src = listing(&node.dir);
        let before_ext = listing(&ext);
        let err = create_base_copy(&node.shared, &node.permit(), &dest, &opts).unwrap_err();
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
        backup_sqlite(&db, &dest).unwrap();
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
    let manifest = create_base_copy(
        &node.shared,
        &node.permit(),
        &dest,
        &BaseCopyOptions::default(),
    )
    .unwrap();
    assert_eq!(
        std::fs::read(dest.join("journal.rebase-floor")).unwrap(),
        std::fs::read(node.dir.join("journal.rebase-floor")).unwrap()
    );
    let (_, recovery, _) = recover_base_copy(&dest).unwrap();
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
