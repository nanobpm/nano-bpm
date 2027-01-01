//! Notices a raft log whose I/O hangs (#4711).
//!
//! Appends and range reads run detached from the raft core, so the core of a
//! leader whose disk hangs stays responsive and would send heartbeats for ever:
//! it keeps a leadership under which nothing can commit. The leader's network
//! asks [`LogIoWatch::hung_for`] and sends no AppendEntries past a limit, so
//! that a member that can still write takes over.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// How long log I/O may make no progress before its leader falls silent, in
/// units of the maximum election timeout. Merely slow I/O keeps the leadership.
const HUNG_AFTER_ELECTION_TIMEOUTS: u32 = 20;

/// See [`HUNG_AFTER_ELECTION_TIMEOUTS`].
pub(crate) fn hung_after(election_timeout_max_ms: u64) -> Duration {
    Duration::from_millis(election_timeout_max_ms).saturating_mul(HUNG_AFTER_ELECTION_TIMEOUTS)
}

#[derive(Default)]
struct Pending {
    count: usize,
    /// When `count` left zero, or when an I/O last finished if that was later.
    progress_at: Option<Instant>,
}

/// The unfinished appends and range reads of one log. Clones share it.
#[derive(Clone, Default)]
pub(crate) struct LogIoWatch(Arc<Mutex<Pending>>);

impl LogIoWatch {
    fn pending(&self) -> MutexGuard<'_, Pending> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Counts one I/O as unfinished until the returned value drops.
    pub(crate) fn begin(&self) -> PendingIo {
        let mut pending = self.pending();
        if pending.count == 0 {
            pending.progress_at = Some(Instant::now());
        }
        pending.count = pending.count.saturating_add(1);
        PendingIo(self.clone())
    }

    /// How long unfinished I/O has made no progress. Zero while none is.
    pub(crate) fn hung_for(&self) -> Duration {
        let pending = self.pending();
        match pending.progress_at {
            Some(at) if pending.count > 0 => at.elapsed(),
            _ => Duration::ZERO,
        }
    }
}

/// One unfinished log I/O.
pub(crate) struct PendingIo(LogIoWatch);

impl Drop for PendingIo {
    fn drop(&mut self) {
        let mut pending = self.0.pending();
        pending.count = pending.count.saturating_sub(1);
        pending.progress_at = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STEP: Duration = Duration::from_millis(30);

    #[test]
    fn only_unfinished_io_without_progress_counts_as_hung() {
        let watch = LogIoWatch::default();
        std::thread::sleep(STEP);
        assert_eq!(watch.hung_for(), Duration::ZERO, "no I/O yet");

        let first = watch.begin();
        let second = watch.begin();
        std::thread::sleep(STEP);
        let before = watch.hung_for();
        assert!(before >= STEP);

        // Progress: the queue moves, however long it is.
        let finished = Instant::now();
        drop(first);
        assert!(watch.hung_for() <= finished.elapsed());
        std::thread::sleep(STEP);
        assert!(watch.hung_for() >= STEP, "the second is still unfinished");

        drop(second);
        std::thread::sleep(STEP);
        assert_eq!(watch.hung_for(), Duration::ZERO, "all finished");
        let _third = watch.begin();
        assert!(
            watch.hung_for() < before + STEP * 3,
            "idle time is not a hang"
        );
    }
}
