//! Background read-model maintenance threads, started once the server is
//! built: the archived-correlation orphan GC (#2291) and the cold-job
//! archiver (#3979).

use std::sync::{Arc, Condvar, Mutex};

use crate::readstore::ReadModel;

/// Held by the server. When its last clone is dropped, every [`Pause`] ends at
/// once: a thread that slept out its interval would outlive the server by
/// minutes (#5177).
#[derive(Clone, Default)]
pub(crate) struct Running(Arc<Ends>);

#[derive(Default)]
struct Ends(Arc<(Mutex<bool>, Condvar)>);

impl Drop for Ends {
    fn drop(&mut self) {
        *self.0.0.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.0.1.notify_all();
    }
}

impl Running {
    /// How a thread of this server waits between its passes.
    pub(crate) fn pause(&self) -> Pause {
        Pause(Arc::clone(&self.0.0))
    }

    /// Dead once the server and every thread that got a [`Pause`] ended.
    #[cfg(test)]
    pub(crate) fn threads(&self) -> std::sync::Weak<impl Sized + use<>> {
        Arc::downgrade(&self.0.0)
    }
}

/// See [`Running::pause`].
pub(crate) struct Pause(Arc<(Mutex<bool>, Condvar)>);

impl Pause {
    /// Waits for `interval`. `false`, at once, when the server is gone.
    pub(crate) fn wait(&self, interval: std::time::Duration) -> bool {
        let ended = self.0.0.lock().unwrap_or_else(|e| e.into_inner());
        let (ended, _) = (self.0.1)
            .wait_timeout_while(ended, interval, |ended| !*ended)
            .unwrap_or_else(|e| e.into_inner());
        !*ended
    }
}

/// Starts every maintenance thread. Each holds only a weak reference to the
/// read model and exits once the server is dropped.
pub(crate) fn spawn(store: &Arc<ReadModel>, running: &Running) {
    spawn_cold_job_archiver(Arc::downgrade(store), running.pause());
    spawn_correlation_orphan_gc(Arc::downgrade(store), running.pause());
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
fn spawn_cold_job_archiver(store: std::sync::Weak<ReadModel>, pause: Pause) {
    let Some(interval) = cold_job_interval() else {
        tracing::info!("cold-job archiver: disabled");
        return;
    };
    let retention_ms = cold_job_retention_ms();
    let spawned = std::thread::Builder::new()
        .name("nanobpmn-cold-jobs".into())
        .spawn(move || {
            let mut drain = BacklogDrain::default();
            while pause.wait(interval) {
                let Some(store) = store.upgrade() else { break };
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
                let pass = store.archive_cold_jobs_paced(
                    now_ms.saturating_sub(retention_ms),
                    nanobpmn_read_model::COLD_JOB_BATCH,
                    COLD_JOB_MAX_BATCHES,
                    std::thread::sleep,
                );
                let moved = pass.moved;
                match drain.observe(pass.moved, pass.backlog, pass.failed) {
                    Some(BacklogEvent::Started) => tracing::info!(
                        moved,
                        "cold-job archiver: moving a backlog of ended jobs to jobs_cold (#4322); \
                         reads may be slower until it ends \
                         (NANOBPMN_COLD_JOB_INTERVAL_SECS=0 pauses it)"
                    ),
                    Some(BacklogEvent::Ended { total }) => tracing::info!(
                        moved = total,
                        "cold-job archiver: backlog move finished (#4322)"
                    ),
                    None => {}
                }
                if moved > 0 {
                    tracing::debug!(moved, "cold-job archiver moved ended jobs (#3979)");
                }
            }
        });
    if let Err(e) = spawned {
        tracing::warn!("cold-job archiver not started: {e}");
    }
}

/// A backlog-move boundary the archiver logs (#4322).
#[derive(Debug, PartialEq, Eq)]
enum BacklogEvent {
    Started,
    Ended { total: usize },
}

/// Tracks a multi-pass cold-job backlog move (#4322): it starts at the first
/// pass that hit the batch cap and ends at the first pass that confirmed
/// exhaustion: neither hit the cap nor failed on a shard. A failed pass keeps
/// the drain (and its row count) open, since it proves nothing is left.
#[derive(Debug, Default)]
struct BacklogDrain {
    total: Option<usize>,
}

impl BacklogDrain {
    fn observe(&mut self, moved: usize, backlog: bool, failed: bool) -> Option<BacklogEvent> {
        if failed && !backlog {
            if let Some(t) = self.total {
                self.total = Some(t.saturating_add(moved));
            }
            return None;
        }
        match (self.total, backlog) {
            (None, true) => {
                self.total = Some(moved);
                Some(BacklogEvent::Started)
            }
            (Some(t), true) => {
                self.total = Some(t.saturating_add(moved));
                None
            }
            (Some(t), false) => {
                self.total = None;
                Some(BacklogEvent::Ended {
                    total: t.saturating_add(moved),
                })
            }
            (None, false) => None,
        }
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
/// weak reference and exits once the server is dropped.
fn spawn_correlation_orphan_gc(store: std::sync::Weak<ReadModel>, pause: Pause) {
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
            while pause.wait(interval) {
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
    use super::{BacklogDrain, BacklogEvent, Running, interval_from};

    /// #5177: a pause lasts its interval while a clone of the server is left,
    /// and ends at once with the last one, also when it starts after that.
    #[test]
    fn a_pause_ends_with_the_last_server() {
        let server = Running::default();
        let clone = server.clone();
        let pause = server.pause();
        drop(server);
        assert!(pause.wait(std::time::Duration::from_millis(1)));
        let hour = std::time::Duration::from_secs(3600);
        let started = std::time::Instant::now();
        let waiting = std::thread::spawn(move || (pause.wait(hour), pause.wait(hour)));
        drop(clone);
        assert_eq!(waiting.join().unwrap(), (false, false));
        assert!(started.elapsed() < hour);
    }

    /// #4322: one line when a backlog move starts and one, with the row
    /// count, when it ends; ordinary passes log nothing.
    #[test]
    fn backlog_drain_logs_start_and_end_once() {
        let mut d = BacklogDrain::default();
        assert_eq!(d.observe(5, false, false), None);
        assert_eq!(d.observe(100, true, false), Some(BacklogEvent::Started));
        assert_eq!(d.observe(100, true, false), None);
        assert_eq!(
            d.observe(7, false, false),
            Some(BacklogEvent::Ended { total: 207 })
        );
        assert_eq!(d.observe(3, false, false), None);
    }

    /// #4322: a pass that failed on a shard does not confirm the backlog is
    /// exhausted, so it neither ends the drain nor drops its row count, and
    /// a failed pass with no drain running does not start one.
    #[test]
    fn backlog_drain_survives_failed_passes() {
        let mut d = BacklogDrain::default();
        assert_eq!(d.observe(4, false, true), None);
        assert_eq!(d.observe(100, true, false), Some(BacklogEvent::Started));
        assert_eq!(d.observe(10, false, true), None);
        assert_eq!(d.observe(0, false, true), None);
        assert_eq!(d.observe(100, true, true), None);
        assert_eq!(
            d.observe(5, false, false),
            Some(BacklogEvent::Ended { total: 215 })
        );
    }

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
