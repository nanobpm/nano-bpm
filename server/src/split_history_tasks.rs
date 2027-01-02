//! Background work of a read model with separate history files (ADR 0075,
//! <https://github.com/nanobpm/nano-bpm/issues/4593>): one thread per shard
//! that moves completed instances and applies retention, and one task that
//! exchanges remote correlations and deletions between partitions.

use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use nano_server_storage::history_archive::{
    BoundedArchive, DEFAULT_SEGMENT_BYTES, DirArchive, ExporterArchive, GenerationSource,
    OwnerCheck,
};
use nano_server_storage::metrics;
use nano_server_storage::readstore::{ReadModel, ReadStore};
use nano_server_storage::split_history::{self, ENV_MAX_AGE, ENV_SPLIT, LogRange};
use nanobpmn_read_model::history::exchange::PeerUpdate;
use nanobpmn_read_model::history::split::{RetentionLimits, RetentionMode};
use nanobpmn_read_model::history::{ArchiveTo, HistoryError, RetentionSummary};

use crate::{
    ArchiveTarget, ReadExporterCfg, ServerImpl, archive_epoch_path,
    exporter_deletion_coverage_sink, falcon, history_archive_max_body, history_archive_timeout,
    raft_enabled, raft_leads, unix_now_ms,
};

/// How often each task looks for work.
const WAKE: Duration = Duration::from_millis(200);
/// How often the ownership record is mirrored while nothing moves. The journal
/// is compacted only up to the last mirrored position.
const MIRROR: Duration = Duration::from_secs(5);
/// The longest pause after failures.
const MAX_PAUSE: Duration = Duration::from_secs(30);
/// Correlations and deletions per exchange.
const EXCHANGE_LIMIT: usize = 500;
/// The size of an exchange as JSON. Half of the smallest frame a peer may be
/// configured to accept, which leaves room for the frame around it.
const EXCHANGE_BYTES: usize = nano_server_raft::raft_net::MIN_CLUSTER_WS_MESSAGE_BYTES / 2;

/// An `Err` when the settings ask for separate history files and turn off the
/// read model they belong to. It only reads settings, so a start can ask before
/// it changes any data.
pub(crate) fn check_exporter() -> Result<(), String> {
    if split_history::enabled()
        && matches!(ReadExporterCfg::from_env(), ReadExporterCfg::Remote { .. })
    {
        return Err(format!(
            "{ENV_SPLIT} needs the local read model, but NANOBPMN_READ_EXPORTER=remote turns it off"
        ));
    }
    Ok(())
}

/// Which of partition `p`'s events the shared journal still has.
pub(crate) fn log_range(recovery: &crate::seglog::MultiSegRecovery, p: u64) -> LogRange {
    let floor = recovery.pp_base.get(p as usize).copied().unwrap_or(0);
    let kept = recovery.tagged.iter().filter(|(tag, _)| *tag == p).count();
    LogRange {
        floor,
        end: floor + kept as u64,
    }
}

/// What `shards` take on disk, as [`crate::HistoryDiskInputs`] counts it: the
/// bytes retention can reuse, and those it never reclaims (#2274).
///
/// With separate history files (#4593) one budget covers the hot store and the
/// files, so both are credited. The free pages of the hot store are not: only
/// the hot store can fill them, not the history. The incomplete records are the
/// old terminal archive; retention removes them only when it `drops`.
pub(crate) fn history_footprint<'a>(
    shards: impl Iterator<Item = &'a ReadStore>,
    drops: bool,
) -> (u64, u64) {
    let (mut reusable, mut kept) = (0u64, 0u64);
    for shard in shards {
        let (file, live) = shard.db_page_stats();
        kept = kept.saturating_add(shard.terminal_archive_bytes());
        if !shard.is_split() {
            reusable = reusable.saturating_add(file);
            continue;
        }
        reusable = reusable
            .saturating_add(live)
            .saturating_add(shard.split_history_bytes());
        let incomplete = shard.incomplete_records().map_or_else(
            |e| {
                tracing::warn!("the incomplete records are missing from the budget: {e}");
                0
            },
            |(_, bytes)| bytes,
        );
        let side = if drops { &mut reusable } else { &mut kept };
        *side = side.saturating_add(incomplete);
    }
    (reusable, kept)
}

/// Opens the archive of one shard's history. Without one nothing may be deleted.
/// Opening a directory on a hung mount can take forever, so no handle of the
/// store is held meanwhile.
pub(crate) fn open_history_archive(
    store: &Weak<ReadStore>,
    partition: u64,
    target: &ArchiveTarget,
    owner_check: OwnerCheck,
) -> std::io::Result<BoundedArchive> {
    match target {
        ArchiveTarget::Dir(dir) => DirArchive::open(dir, partition, DEFAULT_SEGMENT_BYTES)
            .and_then(|a| BoundedArchive::new(a, history_archive_timeout(), unix_now_ms)),
        ArchiveTarget::S3(cfg) => nano_server_storage::history_archive_s3::S3Archive::new(
            cfg.clone(),
            partition,
            history_archive_timeout(),
        )
        .and_then(|a| BoundedArchive::s3(a, history_archive_timeout(), unix_now_ms)),
        ArchiveTarget::Exporter(endpoint) => store
            .upgrade()
            .ok_or_else(|| std::io::Error::other("the read model is closed"))
            .and_then(|s| archive_epoch_path(s.path()))
            .and_then(|p| GenerationSource::open(&p))
            .and_then(|generations| {
                ExporterArchive::new(
                    endpoint.clone(),
                    ReadExporterCfg::transport_secret(
                        endpoint,
                        "history archive",
                        "NANOBPMN_HISTORY_ARCHIVE_ENDPOINT",
                    ),
                    partition,
                    history_archive_timeout(),
                    generations,
                )
            })
            .map(|a| {
                a.with_max_body(history_archive_max_body())
                    .with_owner_check(owner_check)
                    .with_boundary_sink(exporter_deletion_coverage_sink(store.clone(), partition))
            })
            .and_then(|a| BoundedArchive::exporter(a, history_archive_timeout(), unix_now_ms)),
    }
}

/// Opens the archive for the caller that does not try again. `None`, logged,
/// when it is not available.
pub(crate) fn open_or_log(
    store: &Arc<ReadStore>,
    partition: u64,
    target: &ArchiveTarget,
    owner_check: OwnerCheck,
) -> Option<BoundedArchive> {
    open_history_archive(&Arc::downgrade(store), partition, target, owner_check)
        .inspect_err(|e| {
            tracing::error!(
                partition,
                target = %target,
                "history archive unavailable ({e}); retention disabled for this shard — \
                 nothing will be deleted"
            );
        })
        .ok()
}

/// Whether this node may write the archive of partition `p`: it leads it, or
/// there is no Raft. The threads that ask end with their shard, which the
/// members keep through their engines: so this does not keep the members.
pub(crate) fn leadership_check(
    server: &ServerImpl,
    p: u64,
) -> impl Fn() -> bool + Send + Sync + use<> {
    let raft = Arc::downgrade(&server.raft);
    let me = server.engine.topology().node_id as u64;
    move || !raft_enabled() || raft.upgrade().is_some_and(|r| raft_leads(&r, me, p))
}

/// Opens the archive of a shard; called again when it failed.
pub(crate) type ArchiveOpener = Box<dyn FnMut() -> std::io::Result<BoundedArchive> + Send>;

/// The [`ArchiveOpener`] of `target`, for the node that `leads` the shard.
pub(crate) fn archive_opener(
    store: &Arc<ReadStore>,
    partition: u64,
    target: ArchiveTarget,
    leads: Arc<dyn Fn() -> bool + Send + Sync>,
) -> ArchiveOpener {
    let store = Arc::downgrade(store);
    Box::new(move || {
        let leads = Arc::clone(&leads);
        open_history_archive(&store, partition, &target, Box::new(move || leads()))
            .map_err(|e| std::io::Error::new(e.kind(), format!("{target}: {e}")))
    })
}

/// Opens the archive on a thread of its own, as that can hang, and tries again
/// until it works. The thread ends when the archive is open or the receiver of
/// it is gone; `retry` is the first pause.
fn open_in_background(
    partition: u64,
    mut open: ArchiveOpener,
    retry: Duration,
) -> std::io::Result<PendingArchive> {
    let (found, archive) = mpsc::sync_channel(1);
    let (alive, closed) = mpsc::channel::<()>();
    std::thread::Builder::new()
        .name("nanobpmn-archive-open".into())
        .spawn(move || {
            let mut pause = retry;
            let mut failing = false;
            loop {
                match open() {
                    Ok(a) => {
                        if failing {
                            tracing::info!(partition, "the history archive is available again");
                        }
                        // Fails when the worker ended: that closes the archive.
                        let _ = found.send(a);
                        return;
                    }
                    Err(e) => {
                        if !std::mem::replace(&mut failing, true) {
                            tracing::error!(
                                partition,
                                "history archive unavailable, retrying: {e}; until it opens, \
                                 nothing is deleted from this shard's history"
                            );
                        }
                    }
                }
                // Nothing is ever sent: this waits, or the worker is gone.
                if closed.recv_timeout(pause) != Err(RecvTimeoutError::Timeout) {
                    return;
                }
                pause = pause.saturating_mul(2).min(MAX_PAUSE);
            }
        })?;
    Ok(PendingArchive {
        archive,
        _alive: alive,
    })
}

/// An archive that [`open_in_background`] opens.
struct PendingArchive {
    archive: mpsc::Receiver<BoundedArchive>,
    /// Ends the thread when it goes.
    _alive: mpsc::Sender<()>,
}

/// The limits of one shard's history for the resolved retention policy.
pub(crate) fn limits(
    retention: crate::ShardRetention,
    archive: bool,
    max_age_ms: Option<u64>,
) -> RetentionLimits {
    use crate::ShardRetention as R;
    let (mode, max_bytes, max_instances) = match retention {
        R::Off => (RetentionMode::Off, 0, 0),
        R::Fixed(cap) => (RetentionMode::Off, 0, cap as u64),
        R::Adaptive { high_bytes } if archive => (RetentionMode::Archive, high_bytes, 0),
        R::Adaptive { high_bytes } => (RetentionMode::Drop, high_bytes, 0),
    };
    RetentionLimits {
        mode,
        max_bytes,
        max_instances,
        max_age_ms: max_age_ms.unwrap_or(0),
    }
}

/// Says at startup what the age limit, if there is one, does under `retention`.
pub(crate) fn report_age_limit(
    retention: &crate::ShardRetention,
    archive: bool,
    max_age_ms: Option<u64>,
) {
    let Some(max_age_ms) = max_age_ms else {
        return;
    };
    let hours = max_age_ms as f64 / 3_600_000.0;
    match retention {
        crate::ShardRetention::Off => tracing::warn!(
            "{ENV_MAX_AGE} is set ({hours:.2} h) but has NO EFFECT: history retention is off, so \
             history is never removed. Set an archive target, or NANOBPMN_HISTORY_RETENTION=drop \
             to delete old history without an archive"
        ),
        _ if archive => tracing::info!(
            "history age limit: {hours:.2} h after an instance ended its history is removed, \
             once it is archived"
        ),
        _ => tracing::warn!(
            "history age limit: {hours:.2} h after an instance ended its history is DELETED \
             without an archive"
        ),
    }
}

/// How long one pass moves before retention, the mirror, checkpoints and the
/// shutdown check get their turn.
const MOVE_BUDGET: Duration = Duration::from_secs(1);

/// Moves batches until nothing is left or `budget` is spent, but at least one.
/// Whether a backlog may be left.
fn move_backlog(store: &ReadStore, budget: Duration) -> Result<bool, HistoryError> {
    let started = Instant::now();
    loop {
        if store.move_completed_sharing()?.moved == 0 {
            return Ok(false);
        }
        if started.elapsed() >= budget {
            return Ok(true);
        }
    }
}

/// One pass over a shard. Whether a backlog may be left to move.
fn pass(
    store: &ReadStore,
    partition: u64,
    archive: Option<&mut BoundedArchive>,
) -> Result<bool, HistoryError> {
    let moved = move_backlog(store, MOVE_BUDGET);
    // Retention also runs when moving failed: it is what makes room again.
    let archived = archive.is_some();
    let mut summary = RetentionSummary::default();
    let retained = match archive {
        None => store.enforce_retention_into(None, &mut summary),
        Some(a) => {
            if matches!(a.stalled(), Ok(true)) {
                metrics::set_history_archive_stalled(partition, true);
                return moved;
            }
            // As the pruner does: no capture while a tombstone sweep holds the
            // archive.
            match a.begin_capture() {
                Err(_) => return moved,
                Ok(_capture) => {
                    let mut progress = std::mem::take(a.progress_mut());
                    let to = ArchiveTo {
                        sink: &mut |lines| a.append(lines),
                        progress: &mut progress,
                    };
                    let done = store.enforce_retention_into(Some(to), &mut summary);
                    *a.progress_mut() = progress;
                    done
                }
            }
        }
    };
    // An error later in the pass does not undo what was done before it.
    if summary.archived > 0 {
        metrics::set_history_archive_stalled(partition, false);
        metrics::record_history_archive_success(unix_now_ms() / 1000);
    }
    if summary.aged_instances > 0 {
        metrics::record_history_age_eviction(archived, summary.aged_instances);
    }
    if summary.segments > 0 {
        metrics::record_history_eviction(archived, summary.instances);
        if archived {
            tracing::info!(
                partition,
                files = summary.segments,
                instances = summary.instances,
                files_past_age_limit = summary.aged_segments,
                "history retention: dropped archived history files"
            );
        } else {
            tracing::warn!(
                partition,
                files = summary.segments,
                instances = summary.instances,
                files_past_age_limit = summary.aged_segments,
                "history retention: DELETED history files without an archive"
            );
        }
    }
    retained?;
    moved
}

/// Publishes how many completed instances `store` still has to move.
fn report_backlog(store: &ReadStore, partition: u64) {
    match store.split_backlog() {
        Ok(Some(waiting)) => metrics::set_history_waiting_instances(partition, waiting),
        Ok(None) => {}
        Err(e) => tracing::warn!(partition, "the history backlog is unknown: {e}"),
    }
}

/// Starts the thread that moves and expires the history of one shard. It ends
/// when the store is dropped. With an archive, nothing is deleted before `open`
/// worked and the archive acknowledged it.
pub(crate) fn spawn_worker(
    store: Arc<ReadStore>,
    partition: u64,
    open: Option<ArchiveOpener>,
) -> std::io::Result<()> {
    let mut pending = match open {
        Some(open) => Some(open_in_background(partition, open, WAKE)?),
        None => None,
    };
    let mut archive = None;
    std::thread::Builder::new()
        .name("nanobpmn-history".into())
        .spawn(move || {
            // For checkpoints only: moving frees pages through the WAL.
            let conn = store.prune_connection().ok().flatten();
            let mut pause = WAKE;
            let mut failing = false;
            let mut mirrored = Instant::now();
            loop {
                std::thread::sleep(pause);
                if Arc::strong_count(&store) <= 1 {
                    return;
                }
                if let Some(opened) = pending.as_ref().and_then(|p| p.archive.try_recv().ok()) {
                    archive = Some(opened);
                    pending = None;
                }
                let mut result = pass(&store, partition, archive.as_mut());
                // Also after a failure: that is when it grows.
                report_backlog(&store, partition);
                if let Ok(backlog) = result
                    && mirrored.elapsed() >= MIRROR
                {
                    mirrored = Instant::now();
                    result = store.refresh_split_log_bound().map(|()| backlog);
                }
                match result {
                    Ok(backlog) => {
                        pause = if backlog { Duration::ZERO } else { WAKE };
                        if std::mem::take(&mut failing) {
                            tracing::info!(partition, "moving history works again");
                        }
                    }
                    Err(e) => {
                        // Nothing is lost: what did not move stays searchable
                        // in the read model, and the journal is kept for it.
                        if !std::mem::replace(&mut failing, true) {
                            tracing::error!(partition, "moving history failed, retrying: {e}");
                        }
                        pause = pause.max(WAKE).saturating_mul(2).min(MAX_PAUSE);
                    }
                }
                if let Some(conn) = &conn {
                    store.maybe_checkpoint_wal(conn);
                }
            }
        })
        .map(drop)
}

/// Takes in what another partition sent `partition`.
pub(crate) async fn receive(
    model: Arc<ReadModel>,
    partition: u64,
    update: serde_json::Value,
) -> Result<(), (u16, String)> {
    let update: PeerUpdate =
        serde_json::from_value(update).map_err(|e| (400, format!("malformed update: {e}")))?;
    let Some(shard) = model
        .shard_for_partition(partition)
        .filter(|s| s.is_split())
    else {
        return Err((
            503,
            format!("partition {partition} has no separate history files here"),
        ));
    };
    tokio::task::spawn_blocking(move || shard.split_receive(&update))
        .await
        .map_err(|e| (500, e.to_string()))?
        .map_err(|e| (503, e.to_string()))
}

/// Sends every other partition what this node's shards have for it. An update
/// is sent again until its receiver has it durably.
async fn exchange_once(server: &ServerImpl) -> Result<bool, String> {
    let topology = server.engine.topology();
    let mut sent = false;
    let mut failed = None;
    for (from, shard) in server.store.shards() {
        if !shard.is_split() {
            continue;
        }
        for to in (0..topology.num_partitions).filter(|p| *p != from) {
            let reader = Arc::clone(&shard);
            let update = tokio::task::spawn_blocking(move || {
                reader.split_update_for(to, EXCHANGE_LIMIT, EXCHANGE_BYTES)
            })
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
            let Some(update) = update else { continue };
            let json = serde_json::to_value(&update).map_err(|e| e.to_string())?;
            let delivered = if topology.is_local(to) {
                receive(server.store.clone(), to, json)
                    .await
                    .map_err(|(_, e)| e)
            } else {
                send(server, topology.owner_of(to), to, from, json).await
            };
            if let Err(e) = delivered {
                failed = Some(format!("partition {to}: {e}"));
                continue;
            }
            sent = true;
            let writer = Arc::clone(&shard);
            tokio::task::spawn_blocking(move || writer.split_acknowledged(to, &update))
                .await
                .map_err(|e| e.to_string())?
                .map_err(|e| e.to_string())?;
        }
    }
    failed.map_or(Ok(sent), Err)
}

async fn send(
    server: &ServerImpl,
    node: u32,
    to: u64,
    from: u64,
    update: serde_json::Value,
) -> Result<(), String> {
    let link = server.peers.link(node).await.map_err(|e| e.to_string())?;
    if !link.supports(falcon::cluster_join::FEATURE_HISTORY_EXCHANGE) {
        return Err("its node runs an older version".to_string());
    }
    match link.history_exchange(to, from, update).await {
        Ok(r) if r.status == 204 => Ok(()),
        Ok(r) => Err(format!("status {}", r.status)),
        Err(e) => Err(e.to_string()),
    }
}

/// Starts the exchange. Only needed with more than one partition.
pub(crate) fn spawn_exchange(server: ServerImpl) {
    if server.engine.topology().num_partitions < 2 {
        return;
    }
    tokio::spawn(async move {
        let mut pause = WAKE;
        let mut failing = false;
        loop {
            tokio::time::sleep(pause).await;
            match exchange_once(&server).await {
                Ok(true) => pause = Duration::ZERO,
                Ok(false) => {
                    pause = WAKE;
                    failing = false;
                }
                Err(e) => {
                    if !std::mem::replace(&mut failing, true) {
                        tracing::warn!("history exchange between partitions waits: {e}");
                    }
                    pause = pause.max(WAKE).saturating_mul(2).min(MAX_PAUSE);
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use nano_server_storage::history_archive::read_segment;
    use nano_server_storage::split_history::SplitConfig;
    use nanobpmn_engine_core::Event;
    use nanobpmn_read_model::history::Scope;

    use super::*;

    /// A split store in a directory of its own with three completed instances,
    /// none of them moved.
    fn completed(name: &str) -> (std::path::PathBuf, ReadStore) {
        completed_with(name, SplitConfig::default())
    }

    fn completed_with(name: &str, config: SplitConfig) -> (std::path::PathBuf, ReadStore) {
        completed_count(name, config, 3)
    }

    fn completed_count(
        name: &str,
        config: SplitConfig,
        count: u64,
    ) -> (std::path::PathBuf, ReadStore) {
        let dir = std::env::temp_dir().join(format!("{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let events: Vec<Event> = (1..=count)
            .flat_map(|key| {
                [
                    Event::ProcessInstanceCreated {
                        instance_key: key,
                        process_id: "p".to_string(),
                        variables: Default::default(),
                        created_at: 5,
                        tags: Vec::new(),
                        business_id: None,
                        process_definition_key: 42,
                        version: 1,
                        parent_process_instance_key: None,
                        parent_element_instance_key: None,
                    },
                    Event::ProcessInstanceCompleted { instance_key: key },
                ]
            })
            .collect();
        let store = ReadStore::open_split(
            &dir.join("read-model.sqlite"),
            SplitConfig {
                batch_units: 1,
                ..config
            },
            LogRange { floor: 0, end: 0 },
            0,
            Box::new(|| None),
        )
        .unwrap();
        if store.split_rebuilding().unwrap() {
            store.finish_split_rebuild().unwrap();
        }
        store.export(&events.iter().collect::<Vec<_>>()).unwrap();
        (dir, store)
    }

    /// A restart on a full disk credits the history it already has: the budget
    /// is not smaller than what is there, and nothing is dropped for it.
    #[test]
    fn the_budget_credits_the_history_files() {
        const GB: u64 = 1_000_000_000;
        let (dir, store) = completed("split-budget-credit");
        while move_backlog(&store, Duration::ZERO).unwrap() {}
        let history = store.split_history_bytes();
        assert!(history > 0);
        let (reusable, kept) = history_footprint([&store].into_iter(), true);
        assert_eq!((reusable, kept), (store.db_page_stats().1 + history, 0));

        // Free space is at the reserve: what is there is all there may be.
        let budget = crate::history_budget_bytes(100 * GB, 10 * GB, reusable, kept, 10 * GB);
        store.set_split_limits(limits(
            crate::ShardRetention::Adaptive { high_bytes: budget },
            false,
            None,
        ));
        assert_eq!(store.enforce_retention(None).unwrap().segments, 0);

        // The incomplete records count as reusable only where they may go.
        let conn = rusqlite::Connection::open(dir.join("read-model.incomplete.sqlite")).unwrap();
        conn.execute_batch("CREATE TABLE process_instances (key INTEGER)")
            .unwrap();
        drop(conn);
        let (_, records) = store.incomplete_records().unwrap();
        assert!(records > 0);
        let shards = || [&store].into_iter();
        assert_eq!(history_footprint(shards(), true), (reusable + records, 0));
        assert_eq!(history_footprint(shards(), false), (reusable, records));
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A backlog larger than the budget leaves the pass, so retention, the
    /// mirror and the shutdown check get their turn under sustained load.
    #[test]
    fn a_backlog_does_not_keep_a_pass_from_ending() {
        let (dir, store) = completed("split-move-budget");
        // Each call moves one batch of one instance.
        for backlog in [true, true, true, false] {
            assert_eq!(move_backlog(&store, Duration::ZERO).unwrap(), backlog);
        }
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An operator sees what waits to be moved, also when moving fails, and that
    /// it is gone when it has moved.
    #[test]
    fn the_worker_reports_the_backlog() {
        const PARTITION: u64 = 4_975;
        let (dir, store) = completed("split-backlog-metric");
        let store = Arc::new(store);
        let waiting = || {
            let name = format!("nanobpm_history_waiting_instances{{partition=\"{PARTITION}\"}} ");
            let metrics = metrics::gather();
            let line = metrics.lines().find_map(|l| l.strip_prefix(&name));
            line.map(|v| v.parse::<u64>().unwrap())
        };
        assert_eq!(waiting(), None);
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let failing = Arc::clone(&fail);
        store.on_split_step(Box::new(move |_| {
            if failing.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(HistoryError::Blocked("for the test".to_string()));
            }
            Ok(())
        }));
        spawn_worker(Arc::clone(&store), PARTITION, None).unwrap();
        wait_until("the backlog is reported", || waiting() == Some(3));
        fail.store(false, std::sync::atomic::Ordering::SeqCst);
        wait_until("the backlog has moved", || waiting() == Some(0));
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn archive_at(dir: &std::path::Path) -> BoundedArchive {
        let archive = DirArchive::open(dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        BoundedArchive::new(archive, Duration::from_secs(60), unix_now_ms).unwrap()
    }

    /// `archive` mode with today's targets: a file goes only after the target
    /// acknowledged every instance in it, and a target that fails keeps it.
    #[test]
    fn a_pass_deletes_only_files_the_archive_acknowledged() {
        let (dir, store) = completed("split-pass-archive");
        store.set_split_limits(limits(
            crate::ShardRetention::Adaptive { high_bytes: 0 },
            true,
            None,
        ));
        let shown = || {
            let view = store.split_view(Scope::All).unwrap();
            view.instances().unwrap().len()
        };
        // The target takes a batch and does not acknowledge it.
        let taken = Arc::new(std::sync::Mutex::new(Vec::new()));
        let lines = Arc::clone(&taken);
        let mut failing = BoundedArchive::spawn(
            Box::new(move |batch: &[String]| {
                lines.lock().unwrap().extend_from_slice(batch);
                Err(std::io::Error::other("no acknowledgement"))
            }),
            Duration::from_secs(60),
        )
        .unwrap();
        for _ in 0..2 {
            assert!(pass(&store, 0, Some(&mut failing)).is_err());
            assert_eq!(shown(), 3);
        }
        assert!(!taken.lock().unwrap().is_empty());

        let target = dir.join("archive");
        // One archive for all passes, as in production: the directory has one
        // writer at a time.
        let mut archive = archive_at(&target);
        while pass(&store, 0, Some(&mut archive)).unwrap() || shown() > 0 {}
        assert_eq!(store.split_history_bytes(), 0);
        let mut archived = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(&target).unwrap() {
            let path = entry.unwrap().path();
            if path.to_string_lossy().ends_with(".ndjson.gz") {
                let report = read_segment(&path, 1 << 20, |record| {
                    archived.insert(record.instance_key);
                });
                assert_eq!(report.unwrap().corrupt, 0);
            }
        }
        assert_eq!(archived.into_iter().collect::<Vec<_>>(), [1, 2, 3]);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An archive that fails in the middle of a file goes on there in the next
    /// pass. One that is opened later, in place of it, is sent the whole file.
    #[test]
    fn what_an_archive_took_counts_while_it_is_open() {
        const COUNT: u64 = 150;
        let (dir, store) = completed_count("split-archive-progress", SplitConfig::default(), COUNT);
        while move_backlog(&store, Duration::ZERO).unwrap() {}
        store.set_split_limits(limits(
            crate::ShardRetention::Adaptive { high_bytes: 0 },
            true,
            None,
        ));
        // Fails at its second call only.
        let open = || {
            let taken = Arc::new(std::sync::Mutex::new((0, Vec::new())));
            let seen = Arc::clone(&taken);
            let archive = BoundedArchive::spawn(
                Box::new(move |batch: &[String]| {
                    let mut seen = seen.lock().unwrap();
                    seen.0 += 1;
                    if seen.0 == 2 {
                        return Err(std::io::Error::other("no acknowledgement"));
                    }
                    seen.1.extend_from_slice(batch);
                    Ok(())
                }),
                Duration::from_secs(60),
            );
            (archive.unwrap(), taken)
        };
        let (mut first, _) = open();
        assert!(pass(&store, 0, Some(&mut first)).is_err());
        drop(first);
        let (mut second, taken) = open();
        assert!(pass(&store, 0, Some(&mut second)).is_err());
        pass(&store, 0, Some(&mut second)).unwrap();
        assert_eq!(store.split_history_bytes(), 0);
        let taken = &taken.lock().unwrap().1;
        let different: std::collections::BTreeSet<_> = taken.iter().collect();
        assert_eq!((taken.len(), different.len()), (150, 150));
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
        let started = Instant::now();
        while !done() {
            assert!(started.elapsed() < Duration::from_secs(60), "{what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// An archive that is away at the start is used once it is back. Until then
    /// instances move and nothing is deleted, also while opening it hangs.
    #[test]
    fn an_archive_that_opens_late_is_used_from_then_on() {
        let (dir, store) = completed("split-archive-late");
        store.set_split_limits(limits(
            crate::ShardRetention::Adaptive { high_bytes: 0 },
            true,
            None,
        ));
        let store = Arc::new(store);
        let target = dir.join("archive");
        // No directory can be made where a file is.
        std::fs::write(&target, "in the way").unwrap();
        let (resume, hang) = mpsc::channel::<()>();
        let tries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = Arc::clone(&tries);
        let to = ArchiveTarget::Dir(target.clone());
        let mut real = archive_opener(&store, 0, to, Arc::new(|| true));
        let open: ArchiveOpener = Box::new(move || {
            if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 2 {
                let _ = hang.recv();
            }
            real()
        });
        spawn_worker(Arc::clone(&store), 0, Some(open)).unwrap();
        let instances = || {
            let view = store.split_view(Scope::All).unwrap();
            view.instances().unwrap().len()
        };
        let unmoved = || {
            let conn = rusqlite::Connection::open(dir.join("read-model.sqlite")).unwrap();
            conn.query_row("SELECT COUNT(*) FROM process_instances", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
        };
        let tried = |n| tries.load(std::sync::atomic::Ordering::SeqCst) >= n;
        wait_until("it is tried again", || tried(3));
        wait_until("instances move while it hangs", || unmoved() == 0);
        assert_eq!(instances(), 3);
        std::fs::remove_file(&target).unwrap();
        resume.send(()).unwrap();
        wait_until("the archive takes the history", || instances() == 0);
        assert!(std::fs::read_dir(&target).unwrap().count() > 0);

        // The worker ends with the store.
        let weak = Arc::downgrade(&store);
        drop(store);
        wait_until("the store is released", || weak.strong_count() == 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The thread does not wait out its pause once nobody wants the archive.
    #[test]
    fn opening_an_archive_ends_with_the_worker() {
        let held = Arc::new(());
        let mark = Arc::clone(&held);
        let open: ArchiveOpener = Box::new(move || {
            let _ = &mark;
            Err(std::io::Error::other("away"))
        });
        let pending = open_in_background(0, open, Duration::from_secs(3_600)).unwrap();
        drop(pending);
        wait_until("the thread ends", || Arc::strong_count(&held) == 1);
    }

    /// A file that is gone is counted although the archive fails at a later
    /// one: no later pass sees it.
    #[test]
    fn a_pass_that_fails_counts_what_it_removed_before() {
        let (dir, store) = completed_with(
            "split-pass-partial",
            SplitConfig {
                segment_instances: 1,
                ..SplitConfig::default()
            },
        );
        while move_backlog(&store, Duration::ZERO).unwrap() {}
        let limit = |ms| {
            let high_bytes = u64::MAX;
            let retention = crate::ShardRetention::Adaptive { high_bytes };
            store.set_split_limits(limits(retention, true, Some(ms)));
        };
        let mut taken = 0;
        let mut archive = BoundedArchive::spawn(
            Box::new(move |_: &[String]| {
                taken += 1;
                if taken > 1 {
                    return Err(std::io::Error::other("no acknowledgement"));
                }
                Ok(())
            }),
            Duration::from_secs(60),
        )
        .unwrap();
        // The first pass starts the clock.
        limit(3_600_000);
        pass(&store, 0, Some(&mut archive)).unwrap();
        // Then all three get past the limit.
        limit(1);
        std::thread::sleep(Duration::from_millis(50));
        let counted = || -> u64 {
            let name = "nanobpm_history_age_evicted_instances_total{mode=\"archive\"} ";
            let metrics = metrics::gather();
            let line = metrics.lines().find_map(|l| l.strip_prefix(name));
            line.map_or(0, |v| v.parse().unwrap())
        };
        let before = counted();
        assert!(pass(&store, 0, Some(&mut archive)).is_err());
        let view = store.split_view(Scope::All).unwrap();
        assert_eq!(view.instances().unwrap().len(), 2);
        assert_eq!(counted() - before, 1);
        drop((view, store));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[derive(Clone, Default)]
    struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The incomplete records go before any file of the history, and the log
    /// says how many.
    #[test]
    fn a_pass_logs_the_incomplete_records_it_deletes_first() {
        for retention in [
            crate::ShardRetention::Adaptive { high_bytes: 0 },
            crate::ShardRetention::Fixed(1),
        ] {
            let (dir, store) = completed("split-pass-incomplete");
            while move_backlog(&store, Duration::ZERO).unwrap() {}
            let file = dir.join("read-model.incomplete.sqlite");
            let conn = rusqlite::Connection::open(&file).unwrap();
            conn.execute_batch(
                "CREATE TABLE process_instances (key INTEGER); \
                 INSERT INTO process_instances VALUES (8), (9);",
            )
            .unwrap();
            drop(conn);
            store.set_split_limits(limits(retention, false, None));
            let log = Log::default();
            let writer = log.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            tracing::subscriber::with_default(subscriber, || pass(&store, 0, None)).unwrap();
            let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
            let incomplete = log
                .find("retention deletes the incomplete records")
                .unwrap();
            let line = log[incomplete..].lines().next().unwrap();
            assert!(line.contains("records=2"), "{log}");
            if let Some(files) = log.find("DELETED history files") {
                assert!(incomplete < files, "{log}");
            }
            assert!(!file.exists());
            drop(store);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
