//! Converts the data of a one-partition single node to the form a clustered node
//! opens (#4337, ADR 0076 G1).
//!
//! A single node with one partition keeps `snapshot.*.bin` and one read model. A
//! clustered node keeps `msnapshot.bin`, per-partition event counts and one read
//! model per partition. The journal itself is the same. With more than one
//! partition a single node already has the clustered form.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::durable_fs::sync_dir;
use crate::readstore::{ReadStore, archive_epoch_path, shard_db_path};
use crate::seglog;

/// Refuses to grow a cluster from data that a clustered node with `partitions`
/// partitions would not open completely. `journal` and `db` are the configured
/// paths. It only reads, and also accepts converted data.
pub fn check_source(journal: &Path, db: Option<&Path>, partitions: u64) -> io::Result<()> {
    let refuse = |why: String| Err(io::Error::new(io::ErrorKind::InvalidData, why));
    let dir = crate::basecopy::parent_dir(journal);
    // The unsegmented journal can have any name, the segmented one has only this.
    if journal
        .file_name()
        .is_some_and(|n| n != seglog::ACTIVE_NAME)
    {
        let len = match fs::metadata(journal) {
            Ok(m) => m.len(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        if len > 0 {
            return refuse(format!(
                "a cluster reads only {}, not the journal {}. If that one has the data of this \
                 node, rename it to {0}; if it is out of date, move it away",
                dir.join(seglog::ACTIVE_NAME).display(),
                journal.display()
            ));
        }
    }

    let (counts, events) = seglog::fewest_partitions(dir)?;
    let mut stored = u64::try_from(counts).unwrap_or(u64::MAX);
    let one = match db {
        Some(db) => db.try_exists()?,
        None => false,
    };
    if one || !seglog::list_checkpoints(dir)?.is_empty() {
        stored = stored.max(1);
    }
    for p in 0..=nanobpmn_engine_core::MAX_PARTITION_ID {
        if let Some(shard) = shard_db_path(db, p, false)
            && shard.try_exists()?
        {
            stored = stored.max(p + 1);
        }
    }
    // A partition without events is not in the journal, so that alone is only the
    // least there can be.
    let fits = partitions >= events && (stored == 0 || partitions == stored);
    if !fits {
        let stored = stored.max(events);
        return refuse(format!(
            "NANOBPMN_PARTITIONS is {partitions}, but the data in {} has {stored}. The number of \
             partitions cannot change: set NANOBPMN_PARTITIONS={stored} on all nodes",
            dir.display()
        ));
    }
    Ok(())
}

/// A file of a read model that `db` names: its own, of its history, or one of a
/// partition. For a node that must start without any.
pub fn read_model_file(db: &Path) -> io::Result<Option<PathBuf>> {
    if let Some((file, _)) = read_model_files(db, db)?.pop() {
        return Ok(Some(file));
    }
    for p in 0..=nanobpmn_engine_core::MAX_PARTITION_ID {
        let Some(shard) = shard_db_path(Some(db), p, false) else {
            continue;
        };
        for file in [ReadStore::terminal_archive_path(&shard), shard] {
            if file.try_exists()? {
                return Ok(Some(file));
            }
        }
    }
    Ok(None)
}

/// Converts `dir` and the read model at `db`. Returns whether there was anything
/// to convert.
///
/// A crash at any point is safe: the single node's snapshots go last, and while
/// one is left the next start converts again from the unchanged journal. The
/// caller holds the directory's lock, and calls this only for a directory whose
/// last writer was a one-partition single node.
pub fn convert_single_to_multi(dir: &Path, db: Option<&Path>) -> io::Result<bool> {
    convert_until(dir, db, usize::MAX)
}

/// [`convert_single_to_multi`] that stops after `steps` steps, as a crash would.
fn convert_until(dir: &Path, db: Option<&Path>, steps: usize) -> io::Result<bool> {
    let snapshots = seglog::list_checkpoints(dir)?;
    let files = match (db, shard_db_path(db, 0, false)) {
        (Some(from), Some(to)) => read_model_files(from, &to)?,
        _ => Vec::new(),
    };
    if snapshots.is_empty() && files.is_empty() {
        // A crash can leave only the floors, which go last. Without a snapshot
        // they then refuse the clustered start as they did the single one.
        if !seglog::has_single_floors(dir)? {
            return Ok(false);
        }
        seglog::carry_single_floors(dir)?;
        seglog::remove_single_floors(dir)?;
        return Ok(true);
    }
    for (from, to) in &files {
        if to.try_exists()? {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "both {} and {} exist, and only one can hold this node's history; move the \
                     one that is out of date away",
                    from.display(),
                    to.display()
                ),
            ));
        }
    }

    let mut left = steps;
    let mut crashed = || {
        let stop = left == 0;
        left = left.saturating_sub(1);
        stop
    };
    if crashed() {
        return Ok(true);
    }
    let (engine, recovery) = seglog::recover(dir)?;
    // Before the snapshot, which gets the identity of the floor it holds. After
    // `recover`, which can still raise one.
    seglog::carry_single_floors(dir)?;
    if crashed() {
        return Ok(true);
    }
    for (start, _) in seglog::list_sealed(dir)? {
        seglog::write_pp_meta(&dir.join(seglog::pp_meta_name(start)), &[start])?;
    }
    let active_start = recovery
        .shared
        .active_start
        .load(std::sync::atomic::Ordering::Acquire);
    seglog::write_pphead(&dir.join(seglog::PPHEAD_NAME), &[active_start])?;
    sync_dir(dir)?;
    if crashed() {
        return Ok(true);
    }
    seglog::write_multi_snapshot(dir, vec![(0, recovery.total_events, engine.snapshot())])?;
    if crashed() {
        return Ok(true);
    }
    for (from, _) in &files {
        merge_wal(from)?;
    }
    for (from, to) in &files {
        fs::rename(from, to)?;
        if crashed() {
            return Ok(true);
        }
    }
    if let Some((_, to)) = files.last() {
        sync_dir(crate::basecopy::parent_dir(to))?;
    }
    if crashed() {
        return Ok(true);
    }
    // `recover` may have written one. Newest last: it is what a repeat needs.
    for snapshot in seglog::list_checkpoints(dir)?.iter().rev() {
        fs::remove_file(&snapshot.path)?;
        if crashed() {
            return Ok(true);
        }
    }
    sync_dir(dir)?;
    if crashed() {
        return Ok(true);
    }
    seglog::remove_single_floors(dir)?;
    Ok(true)
}

/// Every file of the read model at `from` that exists, with its path at `to`. A
/// repeat after a crash finds the ones that are left.
fn read_model_files(from: &Path, to: &Path) -> io::Result<Vec<(PathBuf, PathBuf)>> {
    let mut files = ReadStore::files_to_move(from, to)?;
    let epoch = archive_epoch_path(from);
    if epoch.try_exists()? {
        files.insert(0, (epoch, archive_epoch_path(to)));
    }
    Ok(files)
}

/// Copies the write-ahead log of a closed database back into it: the log would not
/// follow a rename. Not with [`ReadStore::open`], which makes the files that a
/// crash already moved again, empty.
fn merge_wal(db: &Path) -> io::Result<()> {
    let beside = |suffix: &str| {
        let mut name = db.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    };
    let has_changes = |log: &Path| match fs::metadata(log) {
        Ok(m) => Ok(m.len() > 0),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    };
    let logs = [beside("-wal"), beside("-journal")];
    let mut open = false;
    for log in &logs {
        open |= has_changes(log)?;
    }
    if open {
        let conn = rusqlite::Connection::open(db).map_err(io::Error::other)?;
        // The first read rolls an unfinished transaction back.
        conn.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()))
            .and_then(|()| conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())))
            .map_err(io::Error::other)?;
    }
    for log in &logs {
        if has_changes(log)? {
            return Err(io::Error::other(format!(
                "{} still has unmerged changes; is another process using the read model?",
                db.display()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::{Command, Event, ProcessBuilder};

    use super::*;
    use crate::journal::{Journal, SharedWriter};
    use crate::varstore::VarStore;

    struct Dir(PathBuf);

    impl Dir {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "nanobpmn-single-to-multi-{tag}-{}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn db(&self) -> PathBuf {
            self.0.join("read-model.db")
        }

        fn archive(&self) -> PathBuf {
            self.0.join("read-model.terminal-archive.db")
        }
    }

    /// More than the steps of any conversion here.
    const STEPS: usize = 16;

    /// An instance that finished before the oldest snapshot.
    const FINISHED: u64 = 42;

    fn count(db: &Path, sql: &str) -> i64 {
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
        let conn = rusqlite::Connection::open_with_flags(db, flags).unwrap();
        conn.query_row(sql, [], |r| r.get(0)).unwrap()
    }

    fn finished_in(db: &Path) -> i64 {
        count(
            db,
            &format!("SELECT count(*) FROM process_instances WHERE key = {FINISHED}"),
        )
    }

    fn rows_in(db: &Path, table: &str) -> i64 {
        count(db, &format!("SELECT count(*) FROM {table}"))
    }

    /// A read model with [`FINISHED`] in its archive only, and the other files that
    /// can be beside it.
    fn read_model(dir: &Dir) {
        let store = ReadStore::open(Some(&dir.db())).unwrap();
        let created = Event::ProcessInstanceCreated {
            instance_key: FINISHED,
            process_id: "demo".into(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let completed = Event::ProcessInstanceCompleted {
            instance_key: FINISHED,
        };
        store.export(&[&created, &completed]).unwrap();
        store.reset().unwrap();
        store.cover_raft_index(7).unwrap();
        drop(store);
        assert_eq!(finished_in(&dir.archive()), 1);
        assert_eq!(finished_in(&dir.db()), 0);
        fs::write(archive_epoch_path(&dir.db()), b"epoch").unwrap();
        for rest in ["history.ledger", "history.3", "incomplete"] {
            let db = dir.0.join(format!("read-model.{rest}.sqlite"));
            let conn = rusqlite::Connection::open(db).unwrap();
            conn.execute_batch("CREATE TABLE t (a); INSERT INTO t VALUES (1);")
                .unwrap();
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// A single node's directory: a compacted prefix, a snapshot, sealed segments
    /// after it and a tail. Returns the engine state and the event count.
    fn single_node(dir: &Dir) -> (serde_json::Value, u64) {
        let process = ProcessBuilder::new("demo")
            .start_event("start")
            .service_task("work", "demo-work")
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .unwrap();
        let (mut journal, recovery) = Journal::open_segmented(&dir.0).unwrap();
        journal
            .apply_synced(Command::DeployProcess(process))
            .unwrap();
        let create = |j: &mut Journal| {
            j.apply_synced(Command::create_instance("demo")).unwrap();
        };
        create(&mut journal);
        let (snapshot, covered) = journal.snapshot_and_rotate().unwrap();
        seglog::write_snapshot(&dir.0, snapshot, covered).unwrap();
        assert!(seglog::compact(&recovery.shared, covered) > 0);
        create(&mut journal);
        journal.snapshot_and_rotate().unwrap();
        create(&mut journal);
        drop(journal);
        // Without the cold archive only the snapshot has the compacted prefix.
        assert!(seglog::prune_cold_archive(&dir.0, covered) > 0);
        read_model(dir);

        let (engine, recovery) = seglog::recover(&dir.0).unwrap();
        assert!(recovery.first_index > 0);
        (
            serde_json::to_value(engine.snapshot()).unwrap(),
            recovery.total_events,
        )
    }

    fn assert_clustered(dir: &Dir, state: &serde_json::Value, total: u64, vars: Option<&VarStore>) {
        let (_writer, recovery) =
            SharedWriter::open_segmented_log_deployed(&dir.0, &[0], 1, vars, &[0]).unwrap();
        let (_, engine) = &recovery.engines[0];
        assert_eq!(&serde_json::to_value(engine.snapshot()).unwrap(), state);
        assert_eq!(
            recovery.shared.per_partition_total[0].load(std::sync::atomic::Ordering::Acquire),
            total
        );
        let shard = shard_db_path(Some(&dir.db()), 0, false).unwrap();
        assert!(!dir.db().exists());
        assert!(!dir.archive().exists());
        // The archive is the only place that has this instance.
        let archive = dir.0.join("read-model.p0.terminal-archive.db");
        assert_eq!(finished_in(&archive), 1);
        assert_eq!(finished_in(&shard), 0);
        assert_eq!(fs::read(archive_epoch_path(&shard)).unwrap(), b"epoch");
        for rest in ["history.ledger", "history.3", "incomplete"] {
            assert!(!dir.0.join(format!("read-model.{rest}.sqlite")).exists());
            let moved = dir.0.join(format!("read-model.p0.{rest}.sqlite"));
            assert_eq!(rows_in(&moved, "t"), 1, "{rest}");
            // A store without the history split does not open beside them.
            fs::remove_file(moved).unwrap();
        }
        assert_eq!(
            ReadStore::open(Some(&shard))
                .unwrap()
                .raft_cursor()
                .unwrap(),
            Some(7)
        );
    }

    /// A crash after any step, and the next start, end in the same cluster data:
    /// nothing is lost and nothing is rewound.
    #[test]
    fn a_conversion_survives_a_crash_at_every_step() {
        for steps in 0..STEPS {
            let dir = Dir::new(&format!("crash-{steps}"));
            let (state, total) = single_node(&dir);
            convert_until(&dir.0, Some(&dir.db()), steps).unwrap();
            convert_single_to_multi(&dir.0, Some(&dir.db())).unwrap();
            assert_clustered(&dir, &state, total, None);
            assert!(
                !convert_single_to_multi(&dir.0, Some(&dir.db())).unwrap(),
                "nothing is left to convert"
            );
        }
    }

    /// The state of an adopted snapshot is not in the journal, so without the
    /// converted snapshot the node must refuse to start, not replay the journal.
    #[test]
    fn the_floors_of_an_adopted_snapshot_move_too() {
        for steps in 0..STEPS {
            let dir = Dir::new(&format!("floor-{steps}"));
            let process = ProcessBuilder::new("demo")
                .start_event("start")
                .end_event("end")
                .connect("start", "end")
                .build()
                .unwrap();
            let (mut journal, _) = Journal::open_segmented(&dir.0).unwrap();
            journal
                .apply_synced(Command::DeployProcess(process))
                .unwrap();
            // The whole history stays, so only the floor can refuse a replay.
            let (snapshot, covered) = journal.snapshot_and_rotate().unwrap();
            drop(journal);
            seglog::write_rebase_floor(&dir.0, None, covered).unwrap();
            seglog::raise_backfill_floor(&dir.0, None, covered).unwrap();
            seglog::write_snapshot(&dir.0, snapshot, covered).unwrap();
            read_model(&dir);

            convert_until(&dir.0, Some(&dir.db()), steps).unwrap();
            convert_single_to_multi(&dir.0, Some(&dir.db())).unwrap();
            assert!(!convert_single_to_multi(&dir.0, Some(&dir.db())).unwrap());
            for file in files(&dir.0).keys() {
                let name = file.file_name().unwrap().to_string_lossy();
                assert!(!crate::basecopy::is_other_layout(&name, true), "{name}");
            }
            assert_eq!(seglog::read_backfill_floor(&dir.0, Some(0)), covered);
            let open =
                || SharedWriter::open_segmented_log_deployed(&dir.0, &[0], 1, None, &[0]).err();
            assert!(open().is_none(), "{steps}");
            fs::remove_file(dir.0.join(seglog::MULTI_SNAP_NAME)).unwrap();
            let previous =
                crate::snapstream::previous_checkpoint_path(&dir.0.join(seglog::MULTI_SNAP_NAME));
            let _ = fs::remove_file(previous);
            let e = open().expect("the adopted state is lost").to_string();
            assert!(e.contains("partition 0 was rebased"), "{e}");
        }
    }

    #[test]
    fn a_converted_directory_opens_with_lean_snapshots() {
        let dir = Dir::new("lean");
        let (state, total) = single_node(&dir);
        assert!(convert_single_to_multi(&dir.0, Some(&dir.db())).unwrap());
        let vars = VarStore::open(Some(&dir.0.join("var-store.sqlite"))).unwrap();
        assert_clustered(&dir, &state, total, Some(&vars));
    }

    #[test]
    fn two_read_models_are_refused_before_anything_changes() {
        let dir = Dir::new("two");
        single_node(&dir);
        let shard = shard_db_path(Some(&dir.db()), 0, false).unwrap();
        drop(ReadStore::open(Some(&shard)).unwrap());
        let error = convert_single_to_multi(&dir.0, Some(&dir.db())).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert!(dir.db().exists());
        assert!(!dir.0.join(seglog::MULTI_SNAP_NAME).exists());
    }

    /// A process that was killed leaves its last changes in the write-ahead logs. They
    /// move too, also when the conversion is interrupted.
    #[test]
    fn unmerged_changes_of_a_killed_process_move_too() {
        for steps in 0..STEPS {
            let source = Dir::new(&format!("wal-source-{steps}"));
            single_node(&source);
            let dir = Dir::new(&format!("wal-{steps}"));
            let dbs = [source.db(), source.archive()];
            let open = dbs.map(|db| {
                let conn = rusqlite::Connection::open(db).unwrap();
                conn.execute_batch(
                    "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;
                     CREATE TABLE late (a); INSERT INTO late VALUES (1);",
                )
                .unwrap();
                conn
            });
            for entry in fs::read_dir(&source.0).unwrap() {
                let entry = entry.unwrap();
                let name = entry.file_name();
                if entry.file_type().unwrap().is_file() && !name.to_string_lossy().ends_with("-shm")
                {
                    fs::copy(entry.path(), dir.0.join(name)).unwrap();
                }
            }
            drop(open);
            assert!(fs::metadata(dir.0.join("read-model.db-wal")).unwrap().len() > 0);
            convert_until(&dir.0, Some(&dir.db()), steps).unwrap();
            convert_single_to_multi(&dir.0, Some(&dir.db())).unwrap();
            for moved in ["read-model.p0.db", "read-model.p0.terminal-archive.db"] {
                assert_eq!(rows_in(&dir.0.join(moved), "late"), 1, "{moved} {steps}");
            }
        }
    }

    /// The files of `dir`, with their contents.
    fn files(dir: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        let entries = fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
        entries
            .filter(|p| p.is_file())
            .map(|p| (p.clone(), fs::read(p).unwrap()))
            .collect()
    }

    /// The conversion does not read a journal with another name, so it would lose it.
    #[test]
    fn a_journal_with_another_name_is_refused() {
        let dir = Dir::new("custom");
        let custom = dir.0.join("journal.custom.jsonl");
        let mut journal = Journal::open(&custom).unwrap();
        let process = ProcessBuilder::new("demo")
            .start_event("start")
            .end_event("end")
            .connect("start", "end")
            .build()
            .unwrap();
        journal
            .apply_synced(Command::DeployProcess(process))
            .unwrap();
        drop(journal);
        read_model(&dir);
        let before = files(&dir.0);
        let e = check_source(&custom, Some(&dir.db()), 1).unwrap_err();
        assert!(e.to_string().contains("rename it to"), "{e}");
        assert_eq!(files(&dir.0), before);

        // What the message says to do keeps the data.
        let events = Journal::read_events(&custom).unwrap().len() as u64;
        assert!(events > 0);
        fs::rename(&custom, dir.0.join(seglog::ACTIVE_NAME)).unwrap();
        check_source(&custom, Some(&dir.db()), 1).unwrap();
        convert_single_to_multi(&dir.0, Some(&dir.db())).unwrap();
        let (_writer, recovery) =
            SharedWriter::open_segmented_log_deployed(&dir.0, &[0], 1, None, &[0]).unwrap();
        assert_eq!(
            recovery.shared.per_partition_total[0].load(std::sync::atomic::Ordering::Acquire),
            events
        );
    }

    #[test]
    fn another_partition_count_is_refused_before_and_after_a_conversion() {
        for steps in 0..STEPS {
            let dir = Dir::new(&format!("one-partition-{steps}"));
            single_node(&dir);
            convert_until(&dir.0, Some(&dir.db()), steps).unwrap();
            let journal = dir.0.join(seglog::ACTIVE_NAME);
            check_source(&journal, Some(&dir.db()), 1).unwrap();
            for other in [2, 3] {
                let e = check_source(&journal, Some(&dir.db()), other).unwrap_err();
                assert!(e.to_string().contains("NANOBPMN_PARTITIONS=1 "), "{e}");
            }
        }
    }

    /// Each trace of the second partition is enough alone: its events (tagged, or by
    /// their keys), the saved counts, and its read model.
    #[test]
    fn every_trace_of_a_second_partition_refuses_one() {
        let tagged = "1\t{\"ProcessInstanceCompleted\":{\"instance_key\":1}}\n";
        let key = nanobpmn_engine_core::compose_key(1, 1);
        let by_key = format!("{{\"ProcessInstanceCompleted\":{{\"instance_key\":{key}}}}}\n");
        let sealed = seglog::pp_meta_name(4);
        let segment = sealed.strip_suffix(seglog::PP_META_SUFFIX).unwrap();
        for (name, content, exact) in [
            (seglog::ACTIVE_NAME, tagged, false),
            (seglog::ACTIVE_NAME, &by_key, false),
            (segment, tagged, false),
            (seglog::PPHEAD_NAME, "3,1", true),
            ("read-model.p1.db", "", true),
        ] {
            let dir = Dir::new("two-partitions");
            fs::write(dir.0.join(name), content).unwrap();
            let check = |n| check_source(&dir.0.join("journal.jsonl"), Some(&dir.db()), n);
            let e = check(1).unwrap_err();
            assert!(e.to_string().contains("NANOBPMN_PARTITIONS=2 "), "{e}");
            check(2).unwrap();
            // A third one may have had no events yet.
            assert_eq!(check(3).is_err(), exact, "{name}");
        }
        let dir = Dir::new("saved-counts");
        fs::write(dir.0.join(segment), tagged).unwrap();
        fs::write(dir.0.join(&sealed), "3,1,0").unwrap();
        assert!(check_source(&dir.0.join("journal.jsonl"), None, 2).is_err());
        check_source(&dir.0.join("journal.jsonl"), None, 3).unwrap();
    }

    /// Without the conversion the clustered start refuses the directory, so a
    /// missed conversion cannot rewind it.
    #[test]
    fn an_unconverted_directory_is_refused() {
        let dir = Dir::new("unconverted");
        single_node(&dir);
        assert!(SharedWriter::open_segmented_log_deployed(&dir.0, &[0], 1, None, &[0]).is_err());
    }
}
