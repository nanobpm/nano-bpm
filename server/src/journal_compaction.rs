//! Snapshots and compaction of the journal by the periodic snapshot loops
//! (#4694, #4520).
//!
//! The engine drops a completed instance once the read model has it, so a
//! snapshot lacks it. If the read model's file is lost, only its terminal
//! archive can bring the instance back, and the archive gets it later than the
//! read model. [`write_snapshot`] is the loops' only way to publish a snapshot:
//! it waits for the archive first, and when that fails it writes nothing. The
//! archive can be replaced while it writes, so it checks again before the new
//! snapshot replaces the previous one.
//!
//! The read model commits without a sync, so a power loss can rewind it.
//! [`compact`] and [`compact_multi`] are the loops' only way to compact: they
//! make its position durable first, and when that fails they keep the whole
//! journal. Both do blocking file I/O, and delete what may be the last copy of
//! an instance: run them in [`compact_archived`].

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nano_server_storage::snapstream::Admit;

use crate::readstore::ReadModel;
use crate::seglog::{self, SegShared};
use crate::varstore::VarStore;

/// How long [`archive_before_capture`] may take. What it archived stays when the
/// time is up, so the next tick goes on from there.
const BEFORE_CAPTURE: Duration = Duration::from_secs(300);

/// How long each wait for the archive in [`write_snapshot`] and
/// [`compact_archived`] may take. Their caller holds the checkpoint permit, which
/// a Raft snapshot adoption needs.
const UNDER_PERMIT: Duration = Duration::from_secs(10);

/// Waits until the terminal archives have every completed instance the read
/// model has now, at most `within`. That includes the time the work is queued on
/// the blocking pool: it never starts late. The wait is over by then even if the
/// work is stuck behind a busy store: it goes on alone until its next step, which
/// finds that the time is up. Until it has ended, later waits for the same read
/// model start no work of their own: a store that stays busy keeps one thread
/// waiting, not one more per round.
async fn archive_completed(store: &Arc<ReadModel>, within: Duration) -> io::Result<()> {
    let store = Arc::clone(store);
    let started = Instant::now();
    let late = || {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "the terminal archive is still behind when the time is up",
        )
    };
    let archived = match tokio::time::timeout(within, store.archive_turn()).await {
        Ok(turn) => {
            let mut archiving = tokio::task::spawn_blocking(move || {
                // Kept until the work ends, not only until no one waits for it.
                let _turn = turn;
                store.archive_pending_captures(Some(within.saturating_sub(started.elapsed())))
            });
            let left = within.saturating_sub(started.elapsed());
            match tokio::time::timeout(left, &mut archiving).await {
                Ok(done) => done.unwrap_or_else(|e| Err(io::Error::other(e))),
                Err(_) => {
                    // Still queued, it never runs. Once it runs, this does nothing.
                    archiving.abort();
                    Err(late())
                }
            }
        }
        Err(_) => Err(late()),
    };
    archived.map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("archiving the completed instances it leaves out failed: {e}"),
        )
    })
}

/// Does most of [`write_snapshot`]'s wait before the snapshot is captured: what
/// is left to archive under the checkpoint permit is then small. An error is the
/// reason to skip this snapshot.
pub(crate) async fn archive_before_capture(store: &Arc<ReadModel>) -> Result<(), String> {
    archive_completed(store, BEFORE_CAPTURE)
        .await
        .map_err(|e| format!("journal snapshot skipped: {e}"))
}

/// Runs `write`, which publishes a snapshot captured before this call, on the
/// blocking pool once the archives have the instances it may lack. `write` must
/// pass the [`Admit`] it gets to the snapshot writer, which calls it when the
/// snapshot is staged: it is the same check, as an archive can be replaced while
/// the snapshot is written (#4520). If the archives do not have them within
/// [`UNDER_PERMIT`], either time, it is an error, and the previous snapshot stays
/// the one to recover from.
pub(crate) async fn write_snapshot(
    store: &Arc<ReadModel>,
    write: impl FnOnce(Admit<'_>) -> io::Result<()> + Send + 'static,
) -> io::Result<()> {
    write_snapshot_within(store, UNDER_PERMIT, write).await
}

async fn write_snapshot_within(
    store: &Arc<ReadModel>,
    within: Duration,
    write: impl FnOnce(Admit<'_>) -> io::Result<()> + Send + 'static,
) -> io::Result<()> {
    archive_completed(store, within).await?;
    let store = Arc::clone(store);
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        write(&mut || runtime.block_on(archive_completed(&store, within)))
    })
    .await
    .unwrap_or_else(|e| Err(io::Error::other(format!("snapshot writer panicked: {e}"))))
}

/// Runs `compact`, which deletes the journal a published snapshot covers, on the
/// blocking pool. An archive can be replaced after the snapshot was admitted, and
/// until the journal is deleted it can still make up for that: so the archives
/// are compared once more first (#4520). If they are behind for longer than
/// [`UNDER_PERMIT`], nothing is deleted until a later round. `compact` returns
/// how many segments and cold files it removed. An error is the reason why the
/// journal was not compacted: it grows, so the caller must report it.
pub(crate) async fn compact_archived(
    store: &Arc<ReadModel>,
    compact: impl FnOnce(&ReadModel) -> io::Result<(usize, usize)> + Send + 'static,
) -> Result<(usize, usize), String> {
    let compacted = match archive_completed(store, UNDER_PERMIT).await {
        Ok(()) => {
            let store = Arc::clone(store);
            tokio::task::spawn_blocking(move || compact(&store))
                .await
                .unwrap_or_else(|e| Err(io::Error::other(format!("it panicked: {e}"))))
        }
        Err(e) => Err(e),
    };
    compacted.map_err(|e| format!("journal compaction failed: {e}"))
}

/// Truncates the variable store's WAL `every` so often, for ever. SQLite's
/// auto-checkpoint never shrinks the file, and spills write to it all the time,
/// so this is a task of its own: a snapshot that fails or waits must not stop
/// it (#4520). An error, such as `SQLITE_BUSY` from a concurrent reader, is
/// harmless: the next round tries again.
pub(crate) async fn truncate_variable_wal(vars: Arc<VarStore>, every: Duration) {
    let mut ticker = tokio::time::interval(every);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate first tick.
    ticker.tick().await;
    loop {
        ticker.tick().await;
        let vars = Arc::clone(&vars);
        let truncated = tokio::task::spawn_blocking(move || vars.checkpoint_wal()).await;
        match truncated {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::debug!("var-store WAL checkpoint(TRUNCATE) skipped: {e}"),
            Err(e) => tracing::error!("var-store WAL checkpoint task panicked: {e}"),
        }
    }
}

/// Compacts a single-partition journal up to `bound`, but never past what the
/// read model has durably projected. Returns the number of segments removed, or
/// why it kept the whole journal.
pub(crate) fn compact(shared: &SegShared, store: &ReadModel, bound: u64) -> io::Result<usize> {
    when_synced(store, 1, |exported| {
        let exported = exported.first().copied().unwrap_or(0);
        seglog::compact(shared, bound.min(exported))
    })
}

/// Compacts a multi-partition journal. A sealed segment may go only once every
/// partition's snapshot covers it (`covered`), every partition has durably
/// projected it AND, in lean mode, its variables are durable in the var store
/// (`var_position`). Hence the per-partition min of the last two. All slices
/// are indexed by global partition id. Returns the number of segments removed,
/// or why it kept the whole journal.
pub(crate) fn compact_multi(
    shared: &SegShared,
    store: &ReadModel,
    covered: &[u64],
    var_position: &[u64],
) -> io::Result<usize> {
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
) -> io::Result<usize> {
    match store.sync_compaction_watermarks(partitions) {
        Ok(exported) => Ok(compact(&exported)),
        Err(e) => Err(io::Error::new(
            e.kind(),
            format!("syncing the read model's exported position failed: {e}"),
        )),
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
        // Both would succeed if they ran.
        let refused = write_snapshot(&store, |_| Ok(())).await.unwrap_err();
        assert!(refused.to_string().contains("archiving"), "{refused}");
        let kept = compact_archived(&store, |_| Ok((1, 2))).await.unwrap_err();
        assert!(
            kept.starts_with("journal compaction failed: archiving"),
            "{kept}"
        );
        let skipped = archive_before_capture(&store).await.unwrap_err();
        assert!(
            skipped.starts_with("journal snapshot skipped: "),
            "{skipped}"
        );
        std::fs::remove_dir(&archive).unwrap();
        std::fs::rename(&aside, &archive).unwrap();

        // Nor when the archive takes too long: the permit is given back.
        let late = write_snapshot_within(&store, Duration::ZERO, |_| Ok(()));
        let late = late.await;
        assert!(late.unwrap_err().to_string().contains("time is up"));

        archive_before_capture(&store).await.unwrap();
        write_snapshot(&store, |admit| admit()).await.unwrap();
        let compacted = compact_archived(&store, |_| Ok((1, 2))).await;
        assert_eq!(compacted, Ok((1, 2)));
        let failed = compact_archived(&store, |_| Err(io::Error::other("no sync"))).await;
        assert_eq!(failed.unwrap_err(), "journal compaction failed: no sync");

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

    /// #4520: a store that stays busy does not keep the checkpoint permit past
    /// the limit, and the snapshot is not written once the store is free.
    #[tokio::test]
    async fn a_busy_store_does_not_prolong_the_wait() {
        let dir = tempfile::tempdir().unwrap();
        let shard = Arc::new(ReadStore::open(Some(&dir.path().join("p0.sqlite"))).unwrap());
        let store = Arc::new(ReadModel::from_shards(vec![(0, Arc::clone(&shard))]));
        let (held, is_held) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _busy = shard.hold_write_lock();
            held.send(()).unwrap();
            released.recv().unwrap();
        });
        is_held.await.unwrap();
        let within = Duration::from_millis(50);
        let waiting = write_snapshot_within(&store, within, |_| Ok(()));
        let late = tokio::time::timeout(Duration::from_secs(30), waiting).await;
        // Later rounds do not each add a thread that waits for the store. Each
        // of those holds on to the read model.
        for _ in 0..3 {
            assert!(archive_completed(&store, within).await.is_err());
        }
        let stuck = Arc::strong_count(&store) - 1;
        release.send(()).unwrap();
        holder.join().unwrap();
        let error = late.expect("still waiting").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(stuck, 1, "threads that wait for the store");
        let free = archive_completed(&store, Duration::from_secs(30)).await;
        free.unwrap();
    }

    /// #4520: a wait behind a full blocking pool ends when the time is up.
    #[test]
    fn the_time_in_the_queue_counts() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("p0.sqlite");
            let shard = Arc::new(ReadStore::open(Some(&path)).unwrap());
            let store = Arc::new(ReadModel::from_shards(vec![(0, shard)]));
            let (release, released) = std::sync::mpsc::channel::<()>();
            let full = tokio::task::spawn_blocking(move || released.recv());
            let late = archive_completed(&store, Duration::from_millis(20)).await;
            assert_eq!(late.unwrap_err().kind(), io::ErrorKind::TimedOut);
            release.send(()).unwrap();
            full.await.unwrap().unwrap();
            archive_completed(&store, Duration::from_secs(30))
                .await
                .unwrap();
        });
    }

    /// #4520: an archive replaced by an older one while the snapshot is written.
    /// If the check before publication fails, the previous snapshot stays the
    /// recovery base, so a restart without the read model's file still gets the
    /// instance from the journal, although that was compacted before.
    #[tokio::test]
    async fn a_snapshot_refused_when_staged_loses_no_history() {
        use nano_server_storage::standby_tail::{append_records, open_durable};
        use nanobpmn_engine_core::{Command, Engine, Event, ProcessBuilder, Record};

        use crate::seglog::ActiveSegment;

        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("journal");
        std::fs::create_dir(&journal).unwrap();
        let path = dir.path().join("p0.sqlite");
        let archive = path.with_extension("terminal-archive.sqlite");
        let (mut engine, recovery) = seglog::recover(&journal).unwrap();
        let shared = Arc::clone(&recovery.shared);
        let mut seg = open_durable(Arc::clone(&shared)).unwrap();
        let shard = Arc::new(ReadStore::open(Some(&path)).unwrap());
        let store = Arc::new(ReadModel::from_shards(vec![(0, Arc::clone(&shard))]));
        let record = |seg: &mut ActiveSegment, events: &[Event]| {
            let records: Vec<Record> = events
                .iter()
                .cloned()
                .map(|event| Record {
                    event,
                    operation_reference: None,
                })
                .collect();
            append_records(seg, &records).unwrap();
            shard.export(&events.iter().collect::<Vec<_>>()).unwrap();
            events.len() as u64
        };
        let process = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        let run = |engine: &mut Engine, command| engine.apply_command(command).unwrap();
        let deployed = run(&mut engine, Command::DeployProcess(process));
        let first = run(&mut engine, Command::create_instance("p"));
        let mut end = record(&mut seg, &deployed) + record(&mut seg, &first);
        engine.evict_completed();
        seg.seal().unwrap();
        let (to, snap, at) = (journal.clone(), engine.snapshot(), end);
        write_snapshot(&store, move |admit| {
            seglog::write_snapshot_admitted(&to, snap, at, admit)
        })
        .await
        .unwrap();
        assert!(compact(&shared, &store, end).unwrap() > 0);

        // Nothing else uses the archive now, so its files can be copied.
        let backup = dir.path().join("backup");
        std::fs::create_dir(&backup).unwrap();
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            if name.to_string_lossy().contains("terminal-archive") {
                std::fs::copy(entry.path(), backup.join(name)).unwrap();
            }
        }
        let second = run(&mut engine, Command::create_instance("p"));
        let key = second.iter().find_map(|e| e.instance_key()).unwrap();
        end += record(&mut seg, &second);
        engine.evict_completed();
        seg.seal().unwrap();
        let (to, snap, at) = (journal.clone(), engine.snapshot(), end);
        let broken = archive.clone();
        let refused = write_snapshot(&store, move |admit| {
            std::fs::remove_file(&broken)?;
            std::fs::create_dir(&broken)?;
            seglog::write_snapshot_admitted(&to, snap, at, admit)
        });
        assert!(refused.await.is_err());

        // The older archive takes its place, and the read model's file is lost.
        drop((store, shard, seg, shared, recovery));
        std::fs::remove_dir(&archive).unwrap();
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                std::fs::remove_file(entry.path()).unwrap();
            }
        }
        for entry in std::fs::read_dir(&backup).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), dir.path().join(entry.file_name())).unwrap();
        }
        let (engine, recovery) = seglog::recover(&journal).unwrap();
        assert!(recovery.first_index > 0, "compacted before");
        let rebuilt = ReadStore::open(Some(&path)).unwrap();
        let tail: Vec<&Event> = recovery.events.iter().collect();
        let route = seglog::TailRoute::Local;
        seglog::catch_up_shard(
            &rebuilt,
            recovery.first_index,
            &tail,
            Some(engine.state()),
            route,
        )
        .unwrap();
        assert!(rebuilt.process_instance(key).is_some(), "history lost");
    }

    /// #4520: the variable store's WAL is truncated with no snapshot loop
    /// running at all, so a loop that waits or fails cannot let it grow.
    #[tokio::test]
    async fn the_variable_wal_is_truncated_without_a_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vars.sqlite");
        let vars = Arc::new(VarStore::open(Some(&path)).unwrap());
        let wal = || std::fs::metadata(dir.path().join("vars.sqlite-wal")).map_or(0, |m| m.len());
        let values = std::collections::BTreeMap::new();
        vars.put_current(0, 1, &values).unwrap();
        assert!(wal() > 0);
        let task = tokio::spawn(truncate_variable_wal(
            Arc::clone(&vars),
            Duration::from_millis(5),
        ));
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while wal() > 0 {
            assert!(std::time::Instant::now() < deadline, "never truncated");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        task.abort();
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
        assert_eq!(removed.unwrap(), 3);

        let mut wal = path(1).into_os_string();
        wal.push("-wal");
        std::fs::remove_file(wal).unwrap();
        assert!(when_synced(&store, 2, |_| 3).is_err());
    }
}
