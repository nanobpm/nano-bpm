//! Disk-pressure degradation (#1781).
//!
//! When free space on the data volume falls below the history **reserve** (the
//! floor kept for the journal, snapshots, the WAL and the OS), the node stops
//! starting new process instances — creates are rejected with a retryable
//! "resource exhausted" error — while in-flight work keeps completing. That is
//! a visible, recoverable outage (add disk, configure a history archive, or
//! opt in to dropping history) instead of an ENOSPC abort or silent history
//! loss.
//!
//! The storage-usage sampler feeds [`DiskPressure::observe`]; the create
//! admission gate reads [`DiskPressure::degraded`] (one relaxed load).

use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// The pure decision: degraded iff the rail is armed (`reserve > 0`) and the
/// free bytes are known and below the reserve. Unknown free space never
/// degrades (fail-open: the rail must not block a node it cannot measure).
pub fn is_degraded(free_bytes: Option<u64>, reserve_bytes: u64) -> bool {
    match free_bytes {
        Some(free) => reserve_bytes > 0 && free < reserve_bytes,
        None => false,
    }
}

/// Shared disk-pressure state.
pub struct DiskPressure {
    degraded: AtomicBool,
    reserve: AtomicU64,
    free: AtomicU64,
    /// Consecutive samples in which no protected volume could be measured.
    unmeasurable_streak: AtomicU64,
}

/// While unmeasurable, warn on the first sample and then once per this many
/// samples (rate limit: ~5 min at the 5 s sampler cadence).
pub const UNMEASURABLE_WARN_EVERY: u64 = 60;

impl DiskPressure {
    /// An unarmed tracker (reserve 0: never degraded).
    pub const fn new() -> Self {
        Self {
            degraded: AtomicBool::new(false),
            reserve: AtomicU64::new(0),
            free: AtomicU64::new(0),
            unmeasurable_streak: AtomicU64::new(0),
        }
    }

    /// Arms the rail with `reserve_bytes` (0 disarms it).
    pub fn set_reserve(&self, reserve_bytes: u64) {
        self.reserve.store(reserve_bytes, Ordering::Relaxed);
        crate::metrics::set_history_storage_bytes("reserve", reserve_bytes);
    }

    /// The configured reserve in bytes.
    pub fn reserve(&self) -> u64 {
        self.reserve.load(Ordering::Relaxed)
    }

    /// The last observed free bytes (0 before the first observation).
    pub fn free(&self) -> u64 {
        self.free.load(Ordering::Relaxed)
    }

    /// Whether creates are currently rejected for disk pressure.
    pub fn degraded(&self) -> bool {
        self.degraded.load(Ordering::Relaxed)
    }

    /// Whether the last sample could measure no protected volume (the rail
    /// then fails open and cannot protect the node).
    pub fn unmeasurable(&self) -> bool {
        self.unmeasurable_streak.load(Ordering::Relaxed) > 0
    }

    /// Records whether the last sample was measurable, updates the
    /// `nanobpm_disk_pressure_unmeasurable` gauge, and returns `true` when an
    /// operator warning is due (first unmeasurable sample, then every
    /// [`UNMEASURABLE_WARN_EVERY`] samples).
    pub fn note_measurability(&self, free_bytes: Option<u64>) -> bool {
        let streak = if free_bytes.is_some() {
            self.unmeasurable_streak.store(0, Ordering::Relaxed);
            0
        } else {
            self.unmeasurable_streak
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1)
        };
        crate::metrics::set_disk_pressure_unmeasurable(streak > 0);
        streak > 0 && (streak - 1) % UNMEASURABLE_WARN_EVERY == 0
    }

    /// Feeds one free-space sample. Returns `Some(true)` on entering
    /// degradation, `Some(false)` on leaving it, `None` when unchanged, so the
    /// caller logs each transition exactly once.
    pub fn observe(&self, free_bytes: Option<u64>) -> Option<bool> {
        if let Some(free) = free_bytes {
            self.free.store(free, Ordering::Relaxed);
            crate::metrics::set_history_storage_bytes("disk_free", free);
        }
        let now = is_degraded(free_bytes, self.reserve());
        let was = self.degraded.swap(now, Ordering::Relaxed);
        crate::metrics::set_disk_pressure_degraded(now);
        (was != now).then_some(now)
    }
}

impl Default for DiskPressure {
    fn default() -> Self {
        Self::new()
    }
}

static GLOBAL: LazyLock<DiskPressure> = LazyLock::new(DiskPressure::new);

/// The process-wide disk-pressure tracker.
pub fn global() -> &'static DiskPressure {
    &GLOBAL
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decision_table() {
        assert!(!is_degraded(None, 100));
        assert!(!is_degraded(Some(50), 0), "unarmed never degrades");
        assert!(is_degraded(Some(99), 100));
        assert!(!is_degraded(Some(100), 100));
    }

    #[test]
    fn observe_reports_each_transition_once() {
        let p = DiskPressure::new();
        p.set_reserve(1000);
        assert_eq!(p.observe(Some(5000)), None);
        assert_eq!(p.observe(Some(900)), Some(true));
        assert!(p.degraded());
        assert_eq!(p.observe(Some(800)), None);
        assert_eq!(p.observe(None), Some(false), "unknown free fails open");
        assert_eq!(p.observe(Some(1000)), None);
        assert!(!p.degraded());
        assert_eq!(p.free(), 1000);
    }

    #[test]
    fn unmeasurable_warns_rate_limited_and_clears() {
        let p = DiskPressure::new();
        assert!(!p.unmeasurable());
        assert!(!p.note_measurability(Some(1)));
        assert!(
            p.note_measurability(None),
            "first unmeasurable sample warns"
        );
        assert!(p.unmeasurable());
        for _ in 1..UNMEASURABLE_WARN_EVERY {
            assert!(!p.note_measurability(None), "rate limited");
        }
        assert!(p.note_measurability(None), "warns again after the window");
        assert!(!p.note_measurability(Some(1)));
        assert!(!p.unmeasurable());
        assert!(p.note_measurability(None), "a new outage warns at once");
    }
}
