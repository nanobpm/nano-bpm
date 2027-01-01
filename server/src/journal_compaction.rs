//! Snapshots and compaction of the journal by the periodic snapshot loops
//! (#4694, #4520).
//!
//! The engine drops a completed instance once the read model has it, so a
//! snapshot lacks it. If the read model's file is lost, only its terminal
//! archive can bring the instance back, and the archive gets it later than the
//! read model. [`write_snapshot`] is the loops' only way to publish a snapshot:
//! it waits for the archive first, and when that fails it writes nothing.
//!
//! The read model commits without a sync, so a power loss can rewind it.
//! [`compact`] and [`compact_multi`] are the loops' only way to compact: they
//! make its position durable first, and when that fails they keep the whole
//! journal. These three do blocking file I/O: call them on the blocking pool.

use std::io;
use std::sync::Arc;

use crate::readstore::ReadModel;
use crate::seglog::{self, SegShared};

/// Waits until the terminal archives have every completed instance the read
/// model has now.
fn archive_completed(store: &ReadModel) -> io::Result<()> {
    store.archive_pending_captures().map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("archiving the completed instances it leaves out failed: {e}"),
        )
    })
}

/// Does most of [`write_snapshot`]'s wait before the snapshot is captured: what
/// is left to archive under the checkpoint permit is then small. Runs on the
/// blocking pool. An error is the reason to skip this snapshot.
pub(crate) async fn archive_before_capture(store: &Arc<ReadModel>) -> Result<(), String> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || archive_completed(&store))
        .await
        .unwrap_or_else(|e| Err(io::Error::other(e)))
        .map_err(|e| format!("journal snapshot skipped: {e}"))
}

/// Runs `write`, which publishes a snapshot captured before this call, once the
/// archives have the instances it may lack.
pub(crate) fn write_snapshot(
    store: &ReadModel,
    write: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    archive_completed(store)?;
    write()
}

/// Compacts a single-partition journal up to `bound`, but never past what the
/// read model has durably projected. Returns the number of segments removed.
pub(crate) fn compact(shared: &SegShared, store: &ReadModel, bound: u64) -> usize {
    when_synced(store, 1, |exported| {
        let exported = exported.first().copied().unwrap_or(0);
        seglog::compact(shared, bound.min(exported))
    })
}

/// Compacts a multi-partition journal. A sealed segment may go only once every
/// partition's snapshot covers it (`covered`), every partition has durably
/// projected it AND, in lean mode, its variables are durable in the var store
/// (`var_position`). Hence the per-partition min of the last two. All slices
/// are indexed by global partition id. Returns the number of segments removed.
pub(crate) fn compact_multi(
    shared: &SegShared,
    store: &ReadModel,
    covered: &[u64],
    var_position: &[u64],
) -> usize {
    when_synced(store, var_position.len(), |exported| {
        let gate: Vec<u64> = exported
            .iter()
            .zip(var_position)
            .map(|(e, v)| (*e).min(*v))
            .collect();
        seglog::compact_multi(shared, covered, &gate)
    })
}

/// Runs `compact` with the per-partition positions that the read model keeps
/// through a power loss, or not at all when they could not be made durable.
fn when_synced(
    store: &ReadModel,
    partitions: usize,
    compact: impl FnOnce(&[u64]) -> usize,
) -> usize {
    match store.sync_compaction_watermarks(partitions) {
        Ok(exported) => compact(&exported),
        Err(e) => {
            tracing::warn!(
                "journal compaction skipped: syncing the read model's exported position failed: {e}"
            );
            0
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::readstore::ReadStore;

    /// #4520: a snapshot is written only once the archive has every exported
    /// completion, and not at all while the archive cannot take them. So the
    /// history survives the loss of the read model's file.
    #[tokio::test]
    async fn a_snapshot_waits_for_the_archive() {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p0.sqlite");
        let shard = Arc::new(ReadStore::open(Some(&path)).unwrap());
        // Its first step waits for a quiet projection, so captures stay queued.
        shard.set_projection_behind(true);
        let _worker = shard.start_capture_worker(Box::new(|_| {})).unwrap();
        let mut engine = Engine::new();
        let process = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        let mut events = engine
            .apply_command(Command::DeployProcess(process))
            .unwrap();
        let run = engine.apply_command(Command::create_instance("p")).unwrap();
        let key = run.iter().find_map(|e| e.instance_key()).unwrap();
        events.extend(run);
        shard.export(&events.iter().collect::<Vec<_>>()).unwrap();
        let store = Arc::new(ReadModel::from_shards(vec![(0, Arc::clone(&shard))]));

        let archive = path.with_extension("terminal-archive.sqlite");
        assert!(archive.is_file());
        let aside = dir.path().join("aside");
        std::fs::rename(&archive, &aside).unwrap();
        std::fs::create_dir(&archive).unwrap();
        let refused = write_snapshot(&store, || panic!("written without the archive"));
        assert!(refused.is_err());
        let skipped = archive_before_capture(&store).await.unwrap_err();
        assert!(
            skipped.starts_with("journal snapshot skipped: "),
            "{skipped}"
        );
        std::fs::remove_dir(&archive).unwrap();
        std::fs::rename(&aside, &archive).unwrap();

        archive_before_capture(&store).await.unwrap();
        write_snapshot(&store, || Ok(())).unwrap();

        // The engine dropped the instance, and the journal is compacted.
        assert!(engine.evict_instance(key));
        drop((_worker, store, shard));
        for suffix in ["", "-wal", "-shm"] {
            let mut file = path.clone().into_os_string();
            file.push(suffix);
            let _ = std::fs::remove_file(file);
        }
        let rebuilt = ReadStore::open(Some(&path)).unwrap();
        let end = events.len() as u64;
        let route = seglog::TailRoute::Local;
        seglog::catch_up_shard(&rebuilt, end, &[], Some(engine.state()), route).unwrap();
        assert!(rebuilt.process_instance(key).is_some(), "history lost");
    }

    /// One shard that cannot be synced keeps the journal for every partition.
    #[test]
    fn nothing_is_compacted_when_a_shard_fails_to_sync() {
        let dir = tempfile::tempdir().unwrap();
        let path = |p: u64| dir.path().join(format!("p{p}.sqlite"));
        let shards = (0..2).map(|p| {
            let shard = ReadStore::open(Some(&path(p))).unwrap();
            shard.advance_exported(5 + p as usize).unwrap();
            (p, Arc::new(shard))
        });
        let store = ReadModel::from_shards(shards.collect());
        let removed = when_synced(&store, 2, |exported| {
            assert_eq!(exported, [5, 6]);
            3
        });
        assert_eq!(removed, 3);

        let mut wal = path(1).into_os_string();
        wal.push("-wal");
        std::fs::remove_file(wal).unwrap();
        let removed = when_synced(&store, 2, |_| panic!("compacted after a failed sync"));
        assert_eq!(removed, 0);
    }
}
