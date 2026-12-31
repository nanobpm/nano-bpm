//! How much the exporter projects at once (#4974).
//!
//! One projected batch is one hold of the read model's write lock. With the
//! history split on, a batch that took everything queued would keep the history
//! mover waiting the longer the further behind the projection is, so there it
//! is limited. Without the split nothing else competes for the lock all the
//! time, and a limit of 4000 or of 16,000 events only made the projection fall
//! further behind under a sustained load, so there it takes all that is queued.

use nano_server_storage::journal::ExportBatch;
use nano_server_storage::readstore::ProjectionSink;
use nanobpmn_engine_core::Event;

use crate::exporting_gate::events_bytes;

/// How much one projected batch takes. A trade-off: larger batches project a
/// backlog faster, but leave the history mover fewer turns at the write lock.
/// `read-model/examples/history_drain.rs` measures both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limit {
    pub(crate) events: usize,
    /// Encoded bytes, for events with large payloads.
    pub(crate) bytes: u64,
}

impl Limit {
    /// The limit beside a history mover.
    const SPLIT: Self = Self {
        events: 4_000,
        bytes: 4 * 1024 * 1024,
    };

    /// The limit for exports into `sink`; `None` when there is none.
    pub(crate) fn of(sink: &dyn ProjectionSink) -> Option<Self> {
        sink.splits_history().then_some(Self::SPLIT)
    }

    /// How many of the leading `events` make one full batch: all of them when
    /// they stay below the limit, and at least one if there are any. A Raft
    /// entry is never cut, because its last record dates its events (#4603).
    pub(crate) fn full_batch_len<'a>(self, events: impl IntoIterator<Item = &'a Event>) -> usize {
        let ends_entry = |event: &Event| matches!(event, Event::RaftEntryApplied { .. });
        let mut fill = Fill::new(Some(self));
        let mut events = events.into_iter();
        for event in events.by_ref() {
            fill.add_sized(1, events_bytes(std::slice::from_ref(event)));
            if fill.is_full() {
                if ends_entry(event) {
                    return fill.events;
                }
                break;
            }
        }
        // Up to the end of the entry the limit fell into, if there is one.
        let rest = events.position(ends_entry).map_or(0, |i| i + 1);
        fill.events.saturating_add(rest)
    }
}

/// What a batch that is being put together contains so far.
#[derive(Debug)]
pub(crate) struct Fill {
    limit: Option<Limit>,
    events: usize,
    bytes: u64,
}

impl Fill {
    /// An empty batch; without a `limit` it is never full.
    pub(crate) fn new(limit: Option<Limit>) -> Self {
        Self {
            limit,
            events: 0,
            bytes: 0,
        }
    }

    /// Counts `batch`. Not every producer charges its bytes to the exporter
    /// queue; what is not charged is measured, unless there is no limit.
    pub(crate) fn add(&mut self, batch: &ExportBatch) {
        if self.limit.is_none() {
            return;
        }
        let bytes = match batch.bytes {
            0 => events_bytes(&batch.events),
            charged => u64::from(charged),
        };
        self.add_sized(batch.events.len(), bytes);
    }

    fn add_sized(&mut self, events: usize, bytes: u64) {
        self.events = self.events.saturating_add(events);
        self.bytes = self.bytes.saturating_add(bytes);
    }

    /// Whether the batch takes no more. The events of one command stay
    /// together, so the last command may exceed the limit.
    pub(crate) fn is_full(&self) -> bool {
        self.limit
            .is_some_and(|l| self.events >= l.events || self.bytes >= l.bytes)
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
            let mut fill = Fill::new(Some(LIMIT));
            fill.add_sized(events, bytes);
            fill.add_sized(0, 0);
            assert_eq!(fill.is_full(), full, "{events} events, {bytes} bytes");

            let mut unlimited = Fill::new(None);
            unlimited.add_sized(events, bytes);
            assert!(!unlimited.is_full(), "{events} events, {bytes} bytes");
        }
    }

    /// A batch without a queue charge is measured, a charged one is not.
    #[test]
    fn uncharged_bytes_are_measured() {
        let large = Arc::new(vec![event(LIMIT.bytes as usize)]);
        for (batch, full) in [
            (ExportBatch::events(Arc::clone(&large), 0), true),
            (ExportBatch::events(large, 10), false),
        ] {
            let mut fill = Fill::new(Some(LIMIT));
            fill.add(&batch);
            assert_eq!(fill.is_full(), full);
        }
    }

    #[test]
    fn a_long_run_is_cut_at_either_limit() {
        let wide = Limit {
            bytes: u64::MAX,
            ..LIMIT
        };
        assert_eq!(LIMIT.full_batch_len(&[]), 0);
        assert_eq!(LIMIT.full_batch_len(&vec![event(1); 10]), 10);
        assert_eq!(wide.full_batch_len(&vec![event(1); 101]), 100);
        let large = vec![event(LIMIT.bytes as usize); 2];
        assert_eq!(LIMIT.full_batch_len(&large), 1);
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
        assert_eq!(wide.full_batch_len(&run(&[60, 60, 60])), 122);
        assert_eq!(wide.full_batch_len(&run(&[99, 60])), 100);
        assert_eq!(wide.full_batch_len(&run(&[500, 60])), 501);
        let open = [run(&[10]), vec![event(1); 300]].concat();
        assert_eq!(wide.full_batch_len(&open), 100);
    }

    /// The byte limit is for large payloads: it must not end a batch of
    /// ordinary events before the event limit does.
    #[test]
    fn ordinary_events_reach_the_event_limit() {
        let run = vec![event(700); Limit::SPLIT.events + 1];
        assert_eq!(Limit::SPLIT.full_batch_len(&run), Limit::SPLIT.events);
    }
}
