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

/// Holds each of `events` until nobody else does, then frees it on the blocking
/// pool. It never prolongs a buffer's life beyond that buffer's last holder by
/// more than [`POLL`] and the pool's queue, whoever still holds the others.
pub fn free_off_worker(mut events: Vec<Arc<Vec<Event>>>) {
    tokio::spawn(async move {
        loop {
            // No `Weak` is ever upgraded, so a count of one cannot rise again.
            let (held, done): (Vec<_>, Vec<_>) = std::mem::take(&mut events)
                .into_iter()
                .partition(|e| Arc::strong_count(e) > 1);
            if !done.is_empty() {
                tokio::task::spawn_blocking(move || drop(done));
            }
            if held.is_empty() {
                break;
            }
            events = held;
            tokio::time::sleep(POLL).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A caller that keeps one result of a batch must not keep the memory of
    /// the batch's other results.
    #[tokio::test]
    async fn a_held_result_does_not_delay_freeing_the_others() {
        let held = Arc::new(Vec::new());
        let done = Arc::new(Vec::new());
        let freed = Arc::downgrade(&done);
        free_off_worker(vec![Arc::clone(&held), done]);
        let wait = async {
            while freed.strong_count() > 0 {
                tokio::time::sleep(POLL).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .expect("freed while another result is held");
        assert_eq!(Arc::strong_count(&held), 2, "the held one is still kept");
    }
}
