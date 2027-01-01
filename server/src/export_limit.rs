//! How much the exporter projects at once (#4974).
//!
//! One projected batch is one hold of the read model's write lock. A batch
//! that took everything queued would keep the other writers waiting the longer
//! the further behind the projection is: the history mover with the history
//! split on, and the capture worker with it off (#5095). So every batch is
//! limited, in both modes. Sustained runs at 300 instances/s with the split off
//! kept up with flat latency with the limit and without it; batches there
//! averaged about 80 events, so they show the limit costs nothing at that rate,
//! not how it behaves when the projection is far behind or with the split on.

use std::collections::VecDeque;

use nano_server_storage::journal::ExportBatch;
use nanobpmn_engine_core::Event;

use crate::exporting_gate::events_bytes;

/// How much one projected batch takes. A trade-off: larger batches project a
/// backlog faster, but leave the history mover fewer turns at the write lock.
/// `read-model/examples/history_drain.rs` measures both.
/// [`Limit::EXPORT`] is the one in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limit {
    pub(crate) events: usize,
    /// Encoded bytes before compression, for events with large payloads.
    pub(crate) bytes: u64,
}

impl Limit {
    /// The limit of every export, whatever the sink.
    pub(crate) const EXPORT: Self = Self {
        events: 4_000,
        bytes: 4 * 1024 * 1024,
    };

    /// Cuts `events`, read back from the journal, into batches: the length of
    /// each, in order. A Raft entry is never cut, because its last record dates
    /// its events (#4603); behind the last entry, a cut may fall anywhere.
    /// Looks at each event once, so call it once per chunk.
    pub(crate) fn cut(self, events: &[Event]) -> VecDeque<usize> {
        let ends_entry = |event: &Event| matches!(event, Event::RaftEntryApplied { .. });
        let in_entries = events.iter().rposition(ends_entry).map_or(0, |i| i + 1);
        let mut batches = VecDeque::new();
        let mut fill = Fill::new(self);
        // What must stay together and is not in a batch yet.
        let mut unit = Size::default();
        for (i, event) in events.iter().enumerate() {
            unit = unit.plus(Size {
                events: 1,
                bytes: events_bytes(std::slice::from_ref(event)),
            });
            if i < in_entries && !ends_entry(event) {
                continue;
            }
            let whole = std::mem::take(&mut unit);
            if !fill.take_size(whole) {
                batches.push_back(fill.size.events);
                fill = Fill::new(self);
                // An empty batch takes anything.
                fill.take_size(whole);
            }
        }
        if fill.size.events > 0 {
            batches.push_back(fill.size.events);
        }
        batches
    }

    fn reached_by(self, size: Size) -> bool {
        size.events >= self.events || size.bytes >= self.bytes
    }
}

/// How much something adds to a batch.
#[derive(Debug, Clone, Copy, Default)]
struct Size {
    events: usize,
    bytes: u64,
}

impl Size {
    /// The size of `batch` before any compression: its queue charge
    /// ([`ExportBatch::bytes`]) may be compressed, or missing.
    fn of(batch: &ExportBatch) -> Self {
        Self {
            events: batch.events.len(),
            bytes: batch
                .encoded_bytes
                .unwrap_or_else(|| events_bytes(&batch.events)),
        }
    }

    fn plus(self, other: Self) -> Self {
        Self {
            events: self.events.saturating_add(other.events),
            bytes: self.bytes.saturating_add(other.bytes),
        }
    }
}

/// What a batch that is being put together contains so far.
#[derive(Debug)]
pub(crate) struct Fill {
    limit: Limit,
    size: Size,
}

impl Fill {
    /// An empty batch within `limit`.
    pub(crate) fn new(limit: Limit) -> Self {
        Self {
            limit,
            size: Size::default(),
        }
    }

    /// Counts `next` if this batch takes it, and says whether it does. The
    /// events of one command stay together, so the last command may exceed the
    /// limit; one that reaches the limit alone is a batch of its own. A batch
    /// without events takes anything.
    pub(crate) fn take(&mut self, next: &ExportBatch) -> bool {
        self.take_size(Size::of(next))
    }

    fn take_size(&mut self, next: Size) -> bool {
        let takes = self.size.events == 0 || !(self.is_full() || self.limit.reached_by(next));
        if takes {
            self.size = self.size.plus(next);
        }
        takes
    }

    /// Whether the batch takes no more events.
    pub(crate) fn is_full(&self) -> bool {
        self.limit.reached_by(self.size)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn event(text: usize) -> Event {
        Event::ProcessInstanceCreated {
            instance_key: 1,
            process_id: "p".repeat(text),
            variables: Default::default(),
            created_at: 5,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 42,
            version: 1,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    const LIMIT: Limit = Limit {
        events: 100,
        bytes: 10_000,
    };

    #[test]
    fn a_batch_is_full_at_either_limit() {
        for (events, bytes, full) in [
            (0, 0, false),
            (LIMIT.events - 1, LIMIT.bytes - 1, false),
            (LIMIT.events, 0, true),
            (1, LIMIT.bytes, true),
            (usize::MAX, u64::MAX, true),
        ] {
            let mut fill = Fill::new(LIMIT);
            assert!(fill.take_size(Size { events, bytes }));
            assert_eq!(fill.is_full(), full, "{events} events, {bytes} bytes");
            let next = Size {
                events: 1,
                bytes: 1,
            };
            assert_eq!(fill.take_size(next), !full);
        }
    }

    /// What reaches a limit alone is a batch of its own.
    #[test]
    fn an_oversized_command_is_not_added_to_a_batch() {
        for (events, bytes, oversized) in [
            (LIMIT.events - 1, LIMIT.bytes - 1, false),
            (LIMIT.events, 1, true),
            (1, LIMIT.bytes, true),
        ] {
            let next = Size { events, bytes };
            let mut fill = Fill::new(LIMIT);
            // An empty marker does not make it a second command.
            assert!(fill.take_size(Size::default()));
            assert!(fill.take_size(next), "a batch without events takes it");
            let mut fill = Fill::new(LIMIT);
            assert!(fill.take_size(Size {
                events: 1,
                bytes: 1,
            }));
            assert_eq!(fill.take_size(next), !oversized);
            let taken = if oversized { 1 } else { 1 + events };
            assert_eq!(fill.size.events, taken, "what is refused is not counted");
        }
    }

    /// The queue charge can be the compressed size, or missing: the limit goes
    /// by the size before compression.
    #[test]
    fn the_queue_charge_does_not_count() {
        let large = Arc::new(vec![event(LIMIT.bytes as usize)]);
        for (charge, encoded, full) in [
            (0, None, true),
            (10, None, true),
            (10, Some(LIMIT.bytes), true),
            (u32::MAX, Some(LIMIT.bytes - 1), false),
        ] {
            let mut batch = ExportBatch::events(Arc::clone(&large), charge);
            batch.encoded_bytes = encoded;
            let mut fill = Fill::new(LIMIT);
            assert!(fill.take(&batch));
            assert_eq!(
                fill.is_full(),
                full,
                "charged {charge}, encoded {encoded:?}"
            );
        }
    }

    #[test]
    fn a_long_run_is_cut_at_either_limit() {
        let wide = Limit {
            bytes: u64::MAX,
            ..LIMIT
        };
        assert!(LIMIT.cut(&[]).is_empty());
        assert_eq!(LIMIT.cut(&vec![event(1); 10]), [10]);
        assert_eq!(wide.cut(&vec![event(1); 100]), [100]);
        assert_eq!(wide.cut(&vec![event(1); 201]), [100, 100, 1]);
        let large = event(LIMIT.bytes as usize);
        assert_eq!(LIMIT.cut(&[event(1), large.clone(), large]), [1, 1, 1]);
    }

    /// #4603: the last record of a Raft entry dates its events, so a run is only
    /// cut behind an entry, however large that makes the batch. What no entry
    /// closes is cut at the limit.
    #[test]
    fn a_run_is_never_cut_inside_a_raft_entry() {
        let end = || Event::RaftEntryApplied {
            index: 1,
            raft_state: String::new(),
            start_dispatch_rr: 0,
            at_ms: 1_000,
        };
        let wide = Limit {
            bytes: u64::MAX,
            ..LIMIT
        };
        let entry = |events| [vec![event(1); events], vec![end()]].concat();
        let run = |sizes: &[usize]| sizes.iter().copied().flat_map(entry).collect::<Vec<_>>();
        assert_eq!(wide.cut(&run(&[60, 60, 60])), [122, 61]);
        assert_eq!(wide.cut(&run(&[99, 60])), [100, 61]);
        // An oversized entry is a batch of its own.
        assert_eq!(wide.cut(&run(&[60, 500, 60])), [61, 501, 61]);
        let open = [run(&[10]), vec![event(1); 300]].concat();
        assert_eq!(wide.cut(&open), [100, 100, 100, 11]);
    }

    /// The byte limit is for large payloads: it must not end a batch of
    /// ordinary events before the event limit does.
    #[test]
    fn ordinary_events_reach_the_event_limit() {
        let run = vec![event(700); Limit::EXPORT.events + 1];
        assert_eq!(Limit::EXPORT.cut(&run), [Limit::EXPORT.events, 1]);
    }
}
