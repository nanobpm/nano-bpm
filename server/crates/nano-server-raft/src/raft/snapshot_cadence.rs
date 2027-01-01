//! App-side snapshot cadence (vendored-openraft P4, re-implemented for
//! openraft 0.10 — #3403).
//!
//! The vendored openraft 0.9 carried a patch (P4) that scaled every
//! `SnapshotPolicy::LogsSinceLast` threshold by a process-global multiplier, so
//! a returning owner or failover incumbent could stretch its snapshot cadence
//! while its state machines were large (Fix C). crates.io openraft 0.10 has no
//! such hook, so the partition config now uses `SnapshotPolicy::Never` and this
//! module owns the cadence: a per-partition driver watches the Raft metrics and
//! calls `Raft::trigger().snapshot()` once the applied log has advanced past the
//! (scaled) threshold since the last snapshot.

use std::sync::atomic::{AtomicU64, Ordering};

use openraft::async_runtime::WatchReceiver;

use super::level_purge::{self, LevelPurge, Targets, purge_upto};

/// Multiplier floor (permille): 1.0x. The multiplier only ever stretches the
/// cadence, never snapshots more often than the configured threshold.
pub const SNAPSHOT_LOGS_MULTIPLIER_FLOOR: u64 = 1000;

/// Process-global multiplier (in permille; 1000 = 1.0x) applied to every
/// partition's snapshot threshold at evaluation time. The host raises it while
/// the node is in the recovery window and resets it to 1000 afterwards.
static SNAPSHOT_LOGS_MULTIPLIER_PERMILLE: AtomicU64 =
    AtomicU64::new(SNAPSHOT_LOGS_MULTIPLIER_FLOOR);

/// Serialises tests that mutate the process-global multiplier, so parallel
/// `cargo test` threads never observe each other's setting.
#[cfg(test)]
pub(super) static MULTIPLIER_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Sets the process-global snapshot-logs multiplier. Values below 1000 are
/// clamped up to 1000.
pub fn set_snapshot_logs_multiplier_permille(permille: u64) {
    SNAPSHOT_LOGS_MULTIPLIER_PERMILLE.store(
        permille.max(SNAPSHOT_LOGS_MULTIPLIER_FLOOR),
        Ordering::Relaxed,
    );
}

/// The current process-global snapshot-logs multiplier (permille, >= 1000).
pub fn snapshot_logs_multiplier_permille() -> u64 {
    SNAPSHOT_LOGS_MULTIPLIER_PERMILLE
        .load(Ordering::Relaxed)
        .max(SNAPSHOT_LOGS_MULTIPLIER_FLOOR)
}

/// The threshold scaled by `permille` (floored at 1.0x), saturating.
pub(super) fn scaled_threshold(threshold: u64, permille: u64) -> u64 {
    let mult = permille.max(SNAPSHOT_LOGS_MULTIPLIER_FLOOR);
    threshold
        .checked_mul(mult)
        .map_or(u64::MAX, |v| v / SNAPSHOT_LOGS_MULTIPLIER_FLOOR)
}

/// Pure decision kernel: whether a snapshot is due. `applied_next` and
/// `snapshot_next` are the next log indexes after the last applied entry and
/// after the last snapshot (0 when there is none) — the same comparison the
/// vendored `LogsSinceLast` made, with the threshold scaled by `permille`.
pub(super) fn snapshot_due(
    applied_next: u64,
    snapshot_next: u64,
    threshold: u64,
    permille: u64,
) -> bool {
    applied_next >= snapshot_next.saturating_add(scaled_threshold(threshold, permille))
}

/// Pure re-trigger guard: after a trigger at `(trigger_snapshot_next,
/// trigger_applied_next)`, do not trigger again until the snapshot has advanced
/// (the requested build landed) or another full threshold has been applied (the
/// build was dropped or failed, so retry rather than stall).
pub(super) fn retrigger_allowed(
    last_trigger: Option<(u64, u64)>,
    applied_next: u64,
    snapshot_next: u64,
    threshold: u64,
) -> bool {
    match last_trigger {
        None => true,
        Some((trig_snap, trig_applied)) => {
            snapshot_next > trig_snap
                || applied_next >= trig_applied.saturating_add(threshold.max(1))
        }
    }
}

/// Owner of a spawned cadence driver: dropping it aborts the task.
///
/// The driver holds a strong `Raft` clone, and openraft stops the core only
/// once every clone (its control-channel sender) is gone. Waiting for the
/// metrics channel to close would therefore deadlock on a plain
/// `drop(RaftPartition)`: the driver keeps the core alive and the core keeps
/// the driver alive. The partition owns this guard instead, so dropping the
/// partition — or an error during its construction — releases the clone.
#[must_use = "dropping the guard stops the snapshot cadence driver"]
pub(super) struct SnapshotCadenceGuard(tokio::task::AbortHandle);

impl Drop for SnapshotCadenceGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Spawns the per-partition cadence driver. After each new snapshot it also
/// purges the log down to `level` (see [`super::level_purge`]). It runs until the returned guard
/// is dropped (or the Raft instance shuts down).
pub(super) fn spawn_snapshot_cadence(
    raft: &crate::oraft::Raft,
    threshold: u64,
    level: Option<LevelPurge>,
) -> SnapshotCadenceGuard {
    let raft = raft.clone();
    let threshold = threshold.max(1);
    let task = tokio::spawn(async move {
        let mut metrics = raft.metrics();
        let mut last_trigger: Option<(u64, u64)> = None;
        // The snapshot the purge below was last decided for.
        let mut purge_decided_at = 0;
        loop {
            let (applied_next, snapshot_next, purged_next, targets) = {
                let m = metrics.borrow_watched();
                (
                    m.last_applied
                        .as_ref()
                        .map_or(0, |l| l.index.saturating_add(1)),
                    m.snapshot.as_ref().map_or(0, |l| l.index.saturating_add(1)),
                    m.purged.as_ref().map_or(0, |l| l.index.saturating_add(1)),
                    level_purge::targets(&m),
                )
            };
            if let Some((trig_snap, _)) = last_trigger
                && snapshot_next > trig_snap
            {
                last_trigger = None;
            }
            let permille = snapshot_logs_multiplier_permille();
            if snapshot_due(applied_next, snapshot_next, threshold, permille)
                && retrigger_allowed(last_trigger, applied_next, snapshot_next, threshold)
            {
                if raft.trigger().snapshot().await.is_err() {
                    break; // Raft is shutting down.
                }
                last_trigger = Some((snapshot_next, applied_next));
            }
            if let Some(level) = level
                && snapshot_next > purge_decided_at
                && targets != Targets::Unknown
            {
                // Decided once per snapshot, as openraft does. Metrics may be
                // stale: openraft ignores an index it already purged and never
                // purges past its snapshot.
                purge_decided_at = snapshot_next;
                if let Some(upto) = purge_upto(snapshot_next, purged_next, targets, level)
                    && raft.trigger().purge_log(upto).await.is_err()
                {
                    break; // Raft is shutting down.
                }
            }
            if metrics.changed().await.is_err() {
                break; // Raft dropped: the driver's job is done.
            }
        }
    });
    SnapshotCadenceGuard(task.abort_handle())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Ported from the vendored openraft P4 test
    /// (`test_snapshot_logs_multiplier_clamps_to_floor`).
    #[test]
    fn snapshot_logs_multiplier_clamps_to_floor() {
        let _lock = MULTIPLIER_TEST_LOCK.blocking_lock();
        set_snapshot_logs_multiplier_permille(500);
        assert_eq!(1000, snapshot_logs_multiplier_permille());
        set_snapshot_logs_multiplier_permille(4000);
        assert_eq!(4000, snapshot_logs_multiplier_permille());
        set_snapshot_logs_multiplier_permille(1000);
        assert_eq!(1000, snapshot_logs_multiplier_permille());
    }

    #[test]
    fn multiplier_stretches_the_threshold() {
        // 1.0x: due exactly at snapshot + threshold.
        assert!(!snapshot_due(1099, 100, 1000, 1000));
        assert!(snapshot_due(1100, 100, 1000, 1000));
        // 4.0x: the same progress is no longer due.
        assert!(!snapshot_due(1100, 100, 1000, 4000));
        assert!(snapshot_due(4100, 100, 1000, 4000));
        // Below the floor never tightens the cadence.
        assert!(!snapshot_due(599, 100, 1000, 500));
        // Saturates instead of overflowing.
        assert!(!snapshot_due(u64::MAX - 1, 0, u64::MAX, u64::MAX));
    }

    /// Dropping the guard must release everything the driver task owns (the
    /// strong `Raft` clone in production), so a dropped partition's core stops.
    #[tokio::test]
    async fn dropping_the_guard_releases_the_task_state() {
        let held = std::sync::Arc::new(());
        let in_task = held.clone();
        let task = tokio::spawn(async move {
            let _keep = in_task;
            std::future::pending::<()>().await;
        });
        let guard = SnapshotCadenceGuard(task.abort_handle());
        tokio::task::yield_now().await;
        assert_eq!(2, std::sync::Arc::strong_count(&held));
        drop(guard);
        assert!(task.await.is_err_and(|e| e.is_cancelled()));
        assert_eq!(1, std::sync::Arc::strong_count(&held));
    }

    #[test]
    fn retrigger_waits_for_the_snapshot_or_another_threshold() {
        assert!(retrigger_allowed(None, 10, 0, 5));
        assert!(!retrigger_allowed(Some((0, 10)), 12, 0, 5));
        assert!(retrigger_allowed(Some((0, 10)), 12, 11, 5));
        assert!(retrigger_allowed(Some((0, 10)), 15, 0, 5));
    }
}
