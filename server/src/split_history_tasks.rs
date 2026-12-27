//! Background work of a read model with separate history files (ADR 0075,
//! <https://github.com/nanobpm/nano-bpm/issues/4593>): one thread per shard
//! that moves completed instances and applies retention, and one task that
//! exchanges remote correlations and deletions between partitions.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nano_server_storage::history_archive::BoundedArchive;
use nano_server_storage::metrics;
use nano_server_storage::readstore::{ReadModel, ReadStore};
use nanobpmn_read_model::history::HistoryError;
use nanobpmn_read_model::history::exchange::PeerUpdate;
use nanobpmn_read_model::history::split::{RetentionLimits, RetentionMode};

use crate::{ServerImpl, falcon, unix_now_ms};

/// How often each task looks for work.
const WAKE: Duration = Duration::from_millis(200);
/// How often the ownership record is mirrored while nothing moves. The journal
/// is compacted only up to the last mirrored position.
const MIRROR: Duration = Duration::from_secs(5);
/// The longest pause after failures.
const MAX_PAUSE: Duration = Duration::from_secs(30);
/// Correlations and deletions per exchange.
const EXCHANGE_LIMIT: usize = 500;

/// The limits of one shard's history for the resolved retention policy.
pub(crate) fn limits(retention: crate::ShardRetention, archive: bool) -> RetentionLimits {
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
    }
}

/// One pass over a shard. Whether anything was done.
fn pass(
    store: &ReadStore,
    partition: u64,
    archive: Option<&mut BoundedArchive>,
) -> Result<bool, HistoryError> {
    let mut busy = false;
    let moved = loop {
        match store.move_completed() {
            Ok(m) if m.moved == 0 => {
                busy |= m.refused;
                break Ok(());
            }
            Ok(_) => busy = true,
            Err(e) => break Err(e),
        }
    };
    // Retention also runs when moving failed: it is what makes room again.
    let retained = match archive {
        None => store.enforce_retention(None).map(|s| (s, false)),
        Some(a) => {
            if matches!(a.stalled(), Ok(true)) {
                metrics::set_history_archive_stalled(partition, true);
                return moved.map(|()| busy);
            }
            // As the pruner does: no capture while a tombstone sweep holds the
            // archive.
            match a.begin_capture() {
                Err(_) => return moved.map(|()| busy),
                Ok(_capture) => store
                    .enforce_retention(Some(&mut |lines| a.append(lines)))
                    .map(|s| (s, true)),
            }
        }
    };
    let (summary, archived) = retained?;
    if summary.archived > 0 {
        metrics::set_history_archive_stalled(partition, false);
        metrics::record_history_archive_success(unix_now_ms() / 1000);
    }
    if summary.segments > 0 {
        busy = true;
        metrics::record_history_eviction(archived, summary.instances);
        if archived {
            tracing::info!(
                partition,
                files = summary.segments,
                instances = summary.instances,
                "history retention: dropped archived history files"
            );
        } else {
            tracing::warn!(
                partition,
                files = summary.segments,
                instances = summary.instances,
                "history retention: DELETED history files without an archive"
            );
        }
    }
    moved.map(|()| busy)
}

/// Starts the thread that moves and expires the history of one shard. It ends
/// when the store is dropped.
pub(crate) fn spawn_worker(
    store: Arc<ReadStore>,
    partition: u64,
    mut archive: Option<BoundedArchive>,
) -> std::io::Result<()> {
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
                let mut result = pass(&store, partition, archive.as_mut());
                if result.is_ok() && mirrored.elapsed() >= MIRROR {
                    mirrored = Instant::now();
                    result = store.refresh_split_log_bound().map(|()| false);
                }
                match result {
                    Ok(_) => {
                        pause = WAKE;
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
                        pause = (pause * 2).min(MAX_PAUSE);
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
            let update =
                tokio::task::spawn_blocking(move || reader.split_update_for(to, EXCHANGE_LIMIT))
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
