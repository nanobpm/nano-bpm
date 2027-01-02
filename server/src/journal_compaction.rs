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
    archive_completed_after(store, within, |_| ()).await
}

/// [`archive_completed`], with the result of `first`, which runs in the same work
/// before anything is archived.
async fn archive_completed_after<T: Send + 'static>(
    store: &Arc<ReadModel>,
    within: Duration,
    first: impl FnOnce(&ReadModel) -> T + Send + 'static,
) -> io::Result<T> {
    let store = Arc::clone(store);
    let started = Instant::now();
    let archived = match tokio::time::timeout(within, store.archive_turn()).await {
        Ok(turn) => {
            let mut archiving = tokio::task::spawn_blocking(move || {
                // Kept until the work ends, not only until no one waits for it.
                let _turn = turn;
                archive_until(&store, started + within, first)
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

fn late() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "the terminal archive is still behind when the time is up",
    )
}

/// The work of [`archive_completed_after`]. `first` can wait for a busy store, so
/// it does not run once the time is up.
fn archive_until<T>(
    store: &ReadModel,
    deadline: Instant,
    first: impl FnOnce(&ReadModel) -> T,
) -> io::Result<T> {
    if Instant::now() >= deadline {
        return Err(late());
    }
    let first = first(store);
    let left = deadline.saturating_duration_since(Instant::now());
    store.archive_pending_captures(Some(left)).map(|()| first)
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
/// [`UNDER_PERMIT`], nothing is deleted until a later round.
///
/// `compact` gets how far each of the `partitions` was projected before that
/// comparison, and must pass it on to [`compact`] or [`compact_multi`]: what is
/// projected later may not have reached the archive. It returns how many
/// segments and cold files it removed. An error is the reason why the journal
/// was not compacted: it grows, so the caller must report it.
pub(crate) async fn compact_archived(
    store: &Arc<ReadModel>,
    partitions: usize,
    compact: impl FnOnce(&ReadModel, &[u64]) -> io::Result<(usize, usize)> + Send + 'static,
) -> Result<(usize, usize), String> {
    let positions = move |store: &ReadModel| store.projected_positions(partitions);
    let compacted = match archive_completed_after(store, UNDER_PERMIT, positions).await {
        Ok(archived) => {
            let store = Arc::clone(store);
            tokio::task::spawn_blocking(move || compact(&store, &archived))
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
async fn truncate_variable_wal(vars: Arc<VarStore>, every: Duration) {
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

/// Starts [`truncate_variable_wal`] if there is a variable store and the interval
/// is not switched off. It does not depend on the snapshot loop.
pub(crate) fn spawn_variable_wal_truncation(
    vars: Option<&Arc<VarStore>>,
    every: Option<Duration>,
) -> Option<tokio::task::JoinHandle<()>> {
    let (vars, every) = vars.zip(every)?;
    Some(tokio::spawn(truncate_variable_wal(Arc::clone(vars), every)))
}

/// Compacts a single-partition journal up to `bound`, but never past what the
/// read model has durably projected, nor past `archived`, which
/// [`compact_archived`] supplies. Returns the number of segments removed, or why
/// it kept the whole journal.
pub(crate) fn compact(
    shared: &SegShared,
    store: &ReadModel,
    archived: &[u64],
    bound: u64,
) -> io::Result<usize> {
    when_synced(store, archived, |exported| {
        let exported = exported.first().copied().unwrap_or(0);
        seglog::compact(shared, bound.min(exported))
    })
}

/// Compacts a multi-partition journal. A sealed segment may go only once every
/// partition's snapshot covers it (`covered`), every partition has durably
/// projected it AND, in lean mode, its variables are durable in the var store
/// (`var_position`), and never past `archived`, which [`compact_archived`]
/// supplies. Hence the per-partition min of the last three. All slices
/// are indexed by global partition id. Returns the number of segments removed,
/// or why it kept the whole journal.
pub(crate) fn compact_multi(
    shared: &SegShared,
    store: &ReadModel,
    archived: &[u64],
    covered: &[u64],
    var_position: &[u64],
) -> io::Result<usize> {
    when_synced(store, archived, |exported| {
        let gate: Vec<u64> = exported
            .iter()
            .zip(var_position)
            .map(|(e, v)| (*e).min(*v))
            .collect();
        seglog::compact_multi(shared, covered, &gate)
    })
}

/// Runs `compact` with the per-partition positions that the read model keeps
/// through a power loss, each at most the one in `archived`, or not at all when
/// they could not be made durable.
fn when_synced(
    store: &ReadModel,
    archived: &[u64],
    compact: impl FnOnce(&[u64]) -> usize,
) -> io::Result<usize> {
    match store.sync_compaction_watermarks(archived.len()) {
        Ok(mut exported) => {
            for (position, archived) in exported.iter_mut().zip(archived) {
                *position = (*position).min(*archived);
            }
            Ok(compact(&exported))
        }
        Err(e) => Err(io::Error::new(
            e.kind(),
            format!("syncing the read model's exported position failed: {e}"),
        )),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use nanobpmn_engine_core::{Command, ProcessBuilder};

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
        let kept = compact_archived(&store, 1, |_, _| Ok((1, 2)))
            .await
            .unwrap_err();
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
        let compacted = compact_archived(&store, 1, |_, _| Ok((1, 2))).await;
        assert_eq!(compacted, Ok((1, 2)));
        let failed = compact_archived(&store, 1, |_, _| Err(io::Error::other("no sync"))).await;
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

    /// #4520 review: what the read model projects after the archive was compared
    /// may not be in the archive, so the journal keeps it. Otherwise the loss of
    /// the read model's file would undo such a deletion.
    #[test]
    fn compaction_keeps_what_was_projected_after_the_archive_check() {
        use crate::journal::{Journal, SharedWriter};

        // The journal blocks its thread, so it stays outside the runtime.
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (exporter, _exported) = std::sync::mpsc::channel();
        for multi in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let journal = dir.path().join("journal");
            let mut writer = None;
            let (mut journal, shared) = if multi {
                let (shared_writer, recovery) =
                    SharedWriter::open_segmented(&journal, &[0], 1, None).unwrap();
                let (_, engine) = recovery.engines.into_iter().next().unwrap();
                let mut journal = Journal::from_engine_shared(0, engine, true, &shared_writer);
                // The shared writer needs an exporter; the test exports itself.
                journal.set_exporter(exporter.clone(), Arc::default());
                writer = Some(shared_writer);
                (journal, recovery.shared)
            } else {
                let (journal, recovery) = Journal::open_segmented(&journal).unwrap();
                (journal, recovery.shared)
            };
            let path = dir.path().join("p0.sqlite");
            let shard = Arc::new(ReadStore::open(Some(&path)).unwrap());
            let store = Arc::new(ReadModel::from_shards(vec![(0, Arc::clone(&shard))]));
            // A sealed segment for each of two deployments.
            let mut deploy = |id: &str| {
                let process = ProcessBuilder::new(id)
                    .start_event("s")
                    .end_event("e")
                    .connect("s", "e")
                    .build()
                    .unwrap();
                let events = journal
                    .apply_synced(Command::DeployProcess(process))
                    .unwrap();
                (events, journal.snapshot_and_rotate().unwrap().1)
            };
            let (first, _) = deploy("first");
            let (second, end) = deploy("second");
            shard.export(&first.iter().collect::<Vec<_>>()).unwrap();
            let compacted = compact_archived(&store, 1, move |store, archived| {
                shard.export(&second.iter().collect::<Vec<_>>()).unwrap();
                let removed = match multi {
                    true => compact_multi(&shared, store, archived, &[end], &[u64::MAX]),
                    false => compact(&shared, store, archived, end),
                }?;
                Ok((removed, 0))
            });
            let compacted = runtime.block_on(compacted);
            assert_eq!(compacted, Ok((1, 0)), "multi={multi}");
            drop((journal, writer));
        }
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
        let busy = Arc::clone(&shard);
        let holder = std::thread::spawn(move || {
            let _busy = busy.hold_write_lock();
            held.send(()).unwrap();
            released.recv().unwrap();
        });
        is_held.await.unwrap();
        let within = Duration::from_millis(50);
        // Until the blocking pool has started the work: a round whose work was
        // still queued leaves no thread behind. The work itself waits for the
        // store's lock, so it cannot find that the time is up and end first.
        let started = Arc::new(AtomicBool::new(false));
        let deadline = Instant::now() + Duration::from_secs(30);
        while !started.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the work never started");
            let started = Arc::clone(&started);
            let shard = Arc::clone(&shard);
            let first = move |_: &ReadModel| {
                started.store(true, Ordering::SeqCst);
                drop(shard.hold_write_lock());
            };
            let late = archive_completed_after(&store, within, first).await;
            assert_eq!(late.unwrap_err().kind(), io::ErrorKind::TimedOut);
        }
        let waiting = write_snapshot_within(&store, within, |_| Ok(()));
        let late = tokio::time::timeout(Duration::from_secs(30), waiting).await;
        // Later rounds do not each add a thread that waits for the store. Each
        // of those holds on to the read model.
        for _ in 0..3 {
            assert!(archive_completed(&store, within).await.is_err());
        }
        let stuck = || Arc::strong_count(&store) - 1;
        // Work that was cancelled in the queue lets go of it a moment later.
        while stuck() > 1 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let stuck = stuck();
        release.send(()).unwrap();
        holder.join().unwrap();
        let error = late.expect("still waiting").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(stuck, 1, "threads that wait for the store");
        let free = archive_completed(&store, Duration::from_secs(30)).await;
        free.unwrap();
    }

    /// #4520 review: work that starts when the time is up does not wait for a busy
    /// store, as its caller may not have cancelled it yet.
    #[test]
    fn work_that_starts_late_does_nothing() {
        let store = ReadModel::from_shards(vec![(0, Arc::new(ReadStore::open(None).unwrap()))]);
        let mut ran = false;
        let late = archive_until(&store, Instant::now(), |_| ran = true);
        assert_eq!(late.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(!ran);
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
        assert!(compact(&shared, &store, &[end], end).unwrap() > 0);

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
        assert!(spawn_variable_wal_truncation(Some(&vars), None).is_none());
        let every = Some(Duration::from_millis(5));
        let task = spawn_variable_wal_truncation(Some(&vars), every).unwrap();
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
        let removed = when_synced(&store, &[9, 5], |exported| {
            assert_eq!(exported, [5, 5]);
            3
        });
        assert_eq!(removed.unwrap(), 3);

        let mut wal = path(1).into_os_string();
        wal.push("-wal");
        std::fs::remove_file(wal).unwrap();
        assert!(when_synced(&store, &[9, 9], |_| 3).is_err());
    }
}
