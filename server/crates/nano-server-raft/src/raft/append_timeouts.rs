//! Counts the AppendEntries requests of this process that got no answer by
//! their deadline.
//!
//! Counted where the request is sent, because a log line can be dropped and
//! openraft reports a late heartbeat in no other way.

use std::sync::atomic::{AtomicU64, Ordering};

static WITHOUT_ENTRIES: AtomicU64 = AtomicU64::new(0);
static WITH_ENTRIES: AtomicU64 = AtomicU64::new(0);

/// Counts one request that got no answer by its deadline.
pub(crate) fn record(has_entries: bool) {
    let kind = if has_entries {
        &WITH_ENTRIES
    } else {
        &WITHOUT_ENTRIES
    };
    kind.fetch_add(1, Ordering::Relaxed);
}

/// The requests counted so far, of all Raft groups of this process: those
/// without entries (heartbeats) and those with entries.
pub(crate) fn counts() -> (u64, u64) {
    (
        WITHOUT_ENTRIES.load(Ordering::Relaxed),
        WITH_ENTRIES.load(Ordering::Relaxed),
    )
}
