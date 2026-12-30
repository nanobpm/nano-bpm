//! Frees an applied entry's events off the async workers (#4789).
//!
//! An oversized command can emit hundreds of megabytes of events. Freeing them
//! takes long enough to hold up every Raft group of the process when it happens
//! on an async worker, and that is where each holder of a proposal's result
//! drops it. Keeping one more reference until the holders are done means the
//! last one, which does the freeing, is always dropped on a blocking thread.

use std::sync::Arc;
use std::time::Duration;

use nanobpmn_engine_core::Event;

/// Serialized size from which an entry's events are freed off the workers.
/// Below it, freeing them is cheaper than handing them over.
pub(super) const OFF_WORKER_BYTES: u64 = 256 * 1024;

/// How often to look whether the other holders are done.
const POLL: Duration = Duration::from_millis(20);

/// Holds `events` until nobody else does, then frees them on the blocking pool.
/// It never prolongs their life beyond the last holder by more than [`POLL`]
/// and the pool's queue.
pub(super) fn free_off_worker(events: Vec<Arc<Vec<Event>>>) {
    tokio::spawn(async move {
        // No `Weak` is ever made, so a count of one cannot rise again.
        while events.iter().any(|e| Arc::strong_count(e) > 1) {
            tokio::time::sleep(POLL).await;
        }
        tokio::task::spawn_blocking(move || drop(events));
    });
}
