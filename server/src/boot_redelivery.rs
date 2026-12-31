//! Re-ships the journal tail a remote read model had not acknowledged at boot
//! (#2634).

use nano_server_storage::readstore::{ExportOutcome, ProjectionSink};
use nanobpmn_engine_core::Event;

use crate::retry_until_ok;

/// Ships partition `pid`'s boot-staged unacknowledged tail (#2634) through its
/// projection `sink`. Called by the exporter thread before it consumes its
/// first live batch, so the tail precedes every new batch in log order. Like a
/// live batch, the tail is never dropped: a failing export (e.g. the remote
/// sink unavailable) is retried with capped backoff. Returns the export's
/// outcome; the caller applies its in-flight delta and retires its terminal
/// keys exactly as for a live batch.
///
/// Must run on a plain OS thread (the exporter thread): the HTTP transport
/// hands batches over with `blocking_send`, which panics in an async context.
pub(crate) fn redeliver_boot_tail(
    pid: u64,
    base: Option<u64>,
    tail: Vec<Event>,
    sink: &dyn ProjectionSink,
) -> ExportOutcome {
    redeliver_boot_tail_windowed(pid, base, tail, sink, BOOT_TAIL_WINDOW)
}

/// Upper bound on events handed to one `sink.export` call during boot-tail
/// redelivery (#2634 review): the remote sink serializes a whole export call
/// before sending its first chunk, so exporting an arbitrarily large tail at
/// once would hold a second, serialized copy of the entire backlog in memory.
/// Windows keep that copy bounded and let consumed events be freed as
/// delivery progresses.
const BOOT_TAIL_WINDOW: usize = 1024;

/// `base` is the journal position before the tail's first event, when known
/// (#3611); each window is exported at its own position.
///
/// A window never ends inside a Raft entry: the record that closes the entry
/// carries the instant that dates its events (#4603), so a window grows to the
/// end of its last entry.
pub(crate) fn redeliver_boot_tail_windowed(
    pid: u64,
    mut base: Option<u64>,
    tail: Vec<Event>,
    sink: &dyn ProjectionSink,
    window: usize,
) -> ExportOutcome {
    let mut total = ExportOutcome {
        terminal_keys: Vec::new(),
        inflight_delta: 0,
    };
    if tail.is_empty() {
        return total;
    }
    let window = window.max(1);
    // A VecDeque drains its front in O(window) without relocating the
    // untouched suffix (a Vec front-drain would make redelivery quadratic).
    // `From<Vec>` reuses the allocation, so the conversion is O(1).
    let mut tail: std::collections::VecDeque<Event> = tail.into();
    tracing::info!(
        partition = pid,
        events = tail.len(),
        window,
        "read-model exporter: re-shipping the unacknowledged journal tail through the remote sink"
    );
    let mut entries_left = true;
    while !tail.is_empty() {
        let mut n = window.min(tail.len());
        if entries_left {
            let end = tail
                .iter()
                .skip(n - 1)
                .position(|e| matches!(e, Event::RaftEntryApplied { .. }));
            match end {
                Some(more) => n += more,
                // Not looked for again: a tail without entries stays linear.
                None => entries_left = false,
            }
        }
        // Take the next window in log order and release it from the tail.
        let batch: Vec<Event> = tail.drain(..n).collect();
        if let Some(target) = boot_tail_shrink_target(tail.len(), tail.capacity()) {
            tail.shrink_to(target);
        }
        let refs: Vec<&Event> = batch.iter().collect();
        let window_base = base;
        base = base.map(|b| b.saturating_add(n as u64));
        let outcome = retry_until_ok(
            || sink.export_at(window_base, &refs),
            |attempt, e| {
                crate::metrics::record_read_model_export_retry();
                if attempt == 1 || attempt.is_multiple_of(64) {
                    tracing::warn!(
                        partition = pid,
                        attempt,
                        "read-model boot-tail redelivery failed ({e}); retrying \
                         (the tail is never dropped)"
                    );
                }
            },
            std::thread::sleep,
        );
        total.inflight_delta = total.inflight_delta.saturating_add(outcome.inflight_delta);
        total.terminal_keys.extend(outcome.terminal_keys);
    }
    total
}

/// Shrink policy for the draining boot tail (#2756). Shrinking to `2 * len`
/// on every window reallocated and copied the whole remaining suffix each
/// time (capacity `2 * old_len` always exceeds `2 * new_len`), making
/// redelivery of a large tail quadratic in copies. Instead shrink only once
/// the live length falls to a quarter of the capacity, halving it: each
/// shrink copies at most a quarter of the previous buffer, so the total copy
/// work over the whole drain is bounded by the tail length while freed
/// memory is still returned geometrically.
pub(crate) fn boot_tail_shrink_target(len: usize, capacity: usize) -> Option<usize> {
    if len <= capacity / 4 {
        let target = len.saturating_mul(2);
        (target < capacity).then_some(target)
    } else {
        None
    }
}
