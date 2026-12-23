//! Operator-visible progress for migration-by-replay (#3394).
//!
//! When a snapshot no longer loads under this build, recovery rebuilds the
//! engine by replaying the whole journal (cold archive + surviving tail). On a
//! large data dir that takes a long time; without these lines an operator
//! cannot tell a long migration from a hang. The reporter only OBSERVES the
//! replay — the loop calls [`MigrationProgress::observe`] once per replayed
//! event — so it never changes what is replayed.
//!
//! Lines (all INFO): one start line (why, event count, partition), a
//! time-based progress line every [`PROGRESS_INTERVAL`] (replayed / total,
//! percent, events/s, ETA), and one finish line (duration, events replayed,
//! whether the new snapshot was written).

use std::time::{Duration, Instant};

/// How often a progress line is logged while a replay runs. Time-based, not
/// per-event, so the log volume is bounded regardless of journal size.
pub const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

/// What became of the post-migration snapshot, reported on the finish line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotOutcome {
    /// A fresh new-format snapshot was written.
    Written,
    /// The write failed (the next boot migrates again); logged at WARN separately.
    WriteFailed,
    /// Deliberately not written this boot (lean var-store deployments leave it
    /// to the maintenance loop).
    Deferred,
}

impl SnapshotOutcome {
    fn label(self) -> &'static str {
        match self {
            SnapshotOutcome::Written => "written",
            SnapshotOutcome::WriteFailed => "write failed",
            SnapshotOutcome::Deferred => "deferred to maintenance",
        }
    }
}

/// A small progress reporter the replay loop calls with counts.
pub struct MigrationProgress {
    kind: &'static str,
    partition: Option<u64>,
    total: u64,
    replayed: u64,
    started: Instant,
    last_tick: Instant,
    interval: Duration,
}

impl MigrationProgress {
    /// Logs the start line and returns the reporter. `kind` names the path
    /// (`"snapshot-format migration"` / `"cold-archive reconstruction"`),
    /// `reason` says why (the `SnapshotLoadError`, or the missing snapshot).
    pub fn start(kind: &'static str, reason: &str, partition: Option<u64>, total: u64) -> Self {
        Self::start_with_interval(kind, reason, partition, total, progress_interval())
    }

    fn start_with_interval(
        kind: &'static str,
        reason: &str,
        partition: Option<u64>,
        total: u64,
        interval: Duration,
    ) -> Self {
        let now = Instant::now();
        let p = Self {
            kind,
            partition,
            total,
            replayed: 0,
            started: now,
            last_tick: now,
            interval,
        };
        emit(format!(
            "{kind}{} starting: {reason}; replaying {total} events to rebuild the engine \
             (this build's snapshot format v{})",
            p.part(),
            nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION
        ));
        p
    }

    fn part(&self) -> String {
        match self.partition {
            Some(p) => format!(" (partition {p})"),
            None => String::new(),
        }
    }

    /// Records one replayed event; logs a progress line once per interval.
    pub fn observe(&mut self) {
        self.replayed = self.replayed.saturating_add(1);
        let now = Instant::now();
        if now.duration_since(self.last_tick) < self.interval {
            return;
        }
        self.last_tick = now;
        let elapsed = now.duration_since(self.started).as_secs_f64();
        let rate = if elapsed > 0.0 {
            self.replayed as f64 / elapsed
        } else {
            0.0
        };
        let pct = if self.total > 0 {
            self.replayed as f64 * 100.0 / self.total as f64
        } else {
            100.0
        };
        let remaining = self.total.saturating_sub(self.replayed);
        let eta = if rate > 0.0 {
            format!("{:.0}s", remaining as f64 / rate)
        } else {
            "unknown".to_owned()
        };
        emit(format!(
            "{}{} progress: {}/{} events ({pct:.1}%), {rate:.0} events/s, ETA {eta}",
            self.kind,
            self.part(),
            self.replayed,
            self.total
        ));
    }

    /// Logs the finish line.
    pub fn finish(self, snapshot: SnapshotOutcome) {
        emit(format!(
            "{}{} finished in {:.1}s: {} events replayed, new snapshot {}",
            self.kind,
            self.part(),
            self.started.elapsed().as_secs_f64(),
            self.replayed,
            snapshot.label()
        ));
    }
}

/// Logs that a migration is being prepared (reading and verifying the cold
/// archive) before the per-partition replay reporters start, so a long
/// preparation phase is never silent.
pub fn announce_preparation(kind: &'static str, reason: &str) {
    emit(format!(
        "{kind} preparing: {reason}; reading the cold archive before replay \
         (this build's snapshot format v{})",
        nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION
    ));
}

fn emit(line: String) {
    tracing::info!("{line}");
    #[cfg(test)]
    test_capture::push(line);
}

#[cfg(not(test))]
fn progress_interval() -> Duration {
    PROGRESS_INTERVAL
}

#[cfg(test)]
fn progress_interval() -> Duration {
    test_capture::interval().unwrap_or(PROGRESS_INTERVAL)
}

/// Test-only capture of the emitted lines (thread-local, so parallel tests
/// do not see each other's lines) and an interval override.
#[cfg(test)]
pub(crate) mod test_capture {
    use std::cell::RefCell;
    use std::time::Duration;

    thread_local! {
        static LINES: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
        static INTERVAL: RefCell<Option<Duration>> = const { RefCell::new(None) };
    }

    pub(super) fn push(line: String) {
        LINES.with(|l| {
            if let Some(v) = l.borrow_mut().as_mut() {
                v.push(line);
            }
        });
    }

    pub(super) fn interval() -> Option<Duration> {
        INTERVAL.with(|i| *i.borrow())
    }

    /// Runs `f` capturing every emitted line, with the progress interval set
    /// to `interval`.
    pub(crate) fn capture<R>(interval: Duration, f: impl FnOnce() -> R) -> (R, Vec<String>) {
        LINES.with(|l| *l.borrow_mut() = Some(Vec::new()));
        INTERVAL.with(|i| *i.borrow_mut() = Some(interval));
        let r = f();
        INTERVAL.with(|i| *i.borrow_mut() = None);
        let lines = LINES.with(|l| l.borrow_mut().take()).unwrap_or_default();
        (r, lines)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_interval_ticks_every_event_with_fields() {
        let ((), lines) = test_capture::capture(Duration::ZERO, || {
            let mut p = MigrationProgress::start("snapshot-format migration", "why", Some(2), 4);
            for _ in 0..4 {
                p.observe();
            }
            p.finish(SnapshotOutcome::Written);
        });
        assert_eq!(lines.len(), 6, "{lines:#?}");
        assert!(lines[0].contains("(partition 2) starting: why; replaying 4 events"));
        assert!(lines[2].contains("progress: 2/4 events (50.0%)"));
        assert!(lines[2].contains("events/s, ETA"));
        assert!(lines[5].contains("finished in"));
        assert!(lines[5].contains("4 events replayed, new snapshot written"));
    }

    #[test]
    fn announce_preparation_emits_one_line() {
        let ((), lines) = test_capture::capture(Duration::ZERO, || {
            announce_preparation("cold-archive reconstruction", "why");
        });
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert!(lines[0].contains("cold-archive reconstruction preparing: why"));
    }

    #[test]
    fn default_interval_does_not_log_per_event() {
        let ((), lines) = test_capture::capture(PROGRESS_INTERVAL, || {
            let mut p = MigrationProgress::start("x", "why", None, 1000);
            for _ in 0..1000 {
                p.observe();
            }
            p.finish(SnapshotOutcome::Deferred);
        });
        assert_eq!(lines.len(), 2, "{lines:#?}");
    }
}
