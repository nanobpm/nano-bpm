//! Background read-model maintenance threads, started once the server is
//! built: the archived-correlation orphan GC (#2291) and the cold-job
//! archiver (#3979).

use crate::readstore::ReadModel;

/// Starts every maintenance thread. Each holds only a weak reference to the
/// read model and exits once it is dropped.
pub(crate) fn spawn(store: std::sync::Weak<ReadModel>) {
    spawn_cold_job_archiver(store.clone());
    spawn_correlation_orphan_gc(store);
}

/// Cold-job batches moved per shard per archiver pass (#3979): a pass moves
/// at most `COLD_JOB_BATCH * COLD_JOB_MAX_BATCHES` jobs per shard, so a large
/// backlog (a first pass after the upgrade) drains over several passes and
/// never holds a shard's write lock for longer than one batch.
const COLD_JOB_MAX_BATCHES: usize = 100;

/// How often the cold-job archiver runs (#3979):
/// `NANOBPMN_COLD_JOB_INTERVAL_SECS` (default 60 s; `0` disables it).
fn cold_job_interval() -> Option<std::time::Duration> {
    interval_from(
        std::env::var("NANOBPMN_COLD_JOB_INTERVAL_SECS")
            .ok()
            .as_deref(),
        60,
    )
}

/// How long a completed / canceled job stays in the hot table after it
/// ended (#3979): `NANOBPMN_COLD_JOB_RETENTION_SECS`, default
/// [`nanobpmn_read_model::COLD_JOB_RETENTION_MS`].
fn cold_job_retention_ms() -> u64 {
    std::env::var("NANOBPMN_COLD_JOB_RETENTION_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map_or(nanobpmn_read_model::COLD_JOB_RETENTION_MS, |s| {
            s.saturating_mul(1000)
        })
}

/// A positive interval in seconds from `raw`, else `default_secs`; `0`
/// disables the task.
fn interval_from(raw: Option<&str>, default_secs: u64) -> Option<std::time::Duration> {
    let secs = raw
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default_secs);
    (secs > 0).then(|| std::time::Duration::from_secs(secs))
}

/// Spawns the cold-job archiver (#3979): every interval, each shard moves its
/// completed / canceled jobs that ended more than the retention window ago
/// out of the hot jobs table ([`ReadModel::archive_cold_jobs`]), in bounded
/// batches.
fn spawn_cold_job_archiver(store: std::sync::Weak<ReadModel>) {
    let Some(interval) = cold_job_interval() else {
        tracing::info!("cold-job archiver: disabled");
        return;
    };
    let retention_ms = cold_job_retention_ms();
    let spawned = std::thread::Builder::new()
        .name("nanobpmn-cold-jobs".into())
        .spawn(move || {
            loop {
                std::thread::sleep(interval);
                let Some(store) = store.upgrade() else { break };
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
                let moved = store.archive_cold_jobs(
                    now_ms.saturating_sub(retention_ms),
                    nanobpmn_read_model::COLD_JOB_BATCH,
                    COLD_JOB_MAX_BATCHES,
                );
                if moved > 0 {
                    tracing::debug!(moved, "cold-job archiver moved ended jobs (#3979)");
                }
            }
        });
    if let Err(e) = spawned {
        tracing::warn!("cold-job archiver not started: {e}");
    }
}

/// Archived instances examined per shard per GC page (#2291).
const CORRELATION_GC_BATCH: usize = 512;

/// Pages read per shard per GC pass (#2291 review): a pass stops early once
/// the shard's sweep wraps, and otherwise keeps pace with archive growth of up
/// to `CORRELATION_GC_BATCH * CORRELATION_GC_MAX_PAGES` instances per interval.
const CORRELATION_GC_MAX_PAGES: usize = 64;

/// How often the archived-correlation orphan GC runs (#2291):
/// `NANOBPMN_CORRELATION_GC_INTERVAL_SECS` (default 300 s; `0` disables it).
fn correlation_gc_interval() -> Option<std::time::Duration> {
    interval_from(
        std::env::var("NANOBPMN_CORRELATION_GC_INTERVAL_SECS")
            .ok()
            .as_deref(),
        300,
    )
}

/// Spawns the bounded archived-correlation orphan GC (#2291): every interval,
/// up to [`CORRELATION_GC_MAX_PAGES`] pages of at most [`CORRELATION_GC_BATCH`]
/// archived instances per shard are checked against its owning shard and provably orphaned rows are deleted
/// ([`ReadModel::gc_orphaned_archived_correlations`]). The thread holds only a
/// weak reference and exits once the read model is dropped.
fn spawn_correlation_orphan_gc(store: std::sync::Weak<ReadModel>) {
    let Some(interval) = correlation_gc_interval() else {
        tracing::info!("archived-correlation orphan GC: disabled");
        return;
    };
    // #2291: every boot path catches the read model up with the journal
    // before `build_server`, so the GC floor fixed here covers any pre-upgrade
    // correlation that catch-up archived.
    if let Some(s) = store.upgrade() {
        s.establish_correlation_gc_floors();
    }
    let spawned = std::thread::Builder::new()
        .name("nanobpmn-corr-gc".into())
        .spawn(move || {
            let mut cursors = Vec::new();
            loop {
                std::thread::sleep(interval);
                let Some(store) = store.upgrade() else { break };
                let deleted = store.gc_orphaned_archived_correlations(
                    &mut cursors,
                    CORRELATION_GC_BATCH,
                    CORRELATION_GC_MAX_PAGES,
                );
                if deleted > 0 {
                    tracing::info!(
                        deleted,
                        "archived-correlation orphan GC removed orphaned history rows (#2291)"
                    );
                }
            }
        });
    if let Err(e) = spawned {
        tracing::warn!("archived-correlation orphan GC not started: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::interval_from;

    #[test]
    fn interval_defaults_parses_and_disables() {
        assert_eq!(
            interval_from(None, 60),
            Some(std::time::Duration::from_secs(60))
        );
        assert_eq!(
            interval_from(Some(" 5 "), 60),
            Some(std::time::Duration::from_secs(5))
        );
        assert_eq!(
            interval_from(Some("x"), 60),
            Some(std::time::Duration::from_secs(60))
        );
        assert_eq!(interval_from(Some("0"), 60), None);
    }
}
