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
use crate::readstore::{ReadStore, shard_db_path};
use crate::seglog;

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
    let single_db = db.filter(|p| p.exists());
    if snapshots.is_empty() && single_db.is_none() {
        return Ok(false);
    }
    let shard_db = shard_db_path(db, 0, false);
    if let (Some(from), Some(to)) = (single_db, &shard_db)
        && to.try_exists()?
    {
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
    if let (Some(from), Some(to)) = (single_db, &shard_db) {
        move_read_model(from, to)?;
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
    Ok(true)
}

/// Renames a closed read model. Its write-ahead log would not follow the rename,
/// so it must be empty first: closing the last connection copies it back.
fn move_read_model(from: &Path, to: &Path) -> io::Result<()> {
    drop(ReadStore::open(Some(from)).map_err(io::Error::other)?);
    let wal = PathBuf::from(format!("{}-wal", from.display()));
    if fs::metadata(&wal).is_ok_and(|m| m.len() > 0) {
        return Err(io::Error::other(format!(
            "{} still has unmerged changes; is another process using the read model?",
            from.display()
        )));
    }
    fs::rename(from, to)?;
    match to.parent().filter(|p| !p.as_os_str().is_empty()) {
        Some(parent) => sync_dir(parent),
        None => sync_dir(Path::new(".")),
    }
}

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::{Command, ProcessBuilder};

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
        ReadStore::open(Some(&dir.db()))
            .unwrap()
            .cover_raft_index(7)
            .unwrap();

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
        for steps in 0..8 {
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

    /// Without the conversion the clustered start refuses the directory, so a
    /// missed conversion cannot rewind it.
    #[test]
    fn an_unconverted_directory_is_refused() {
        let dir = Dir::new("unconverted");
        single_node(&dir);
        assert!(SharedWriter::open_segmented_log_deployed(&dir.0, &[0], 1, None, &[0]).is_err());
    }
}
