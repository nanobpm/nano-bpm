//! How much the exporter projects at once (#4974).
//!
//! One projected batch is one hold of the read model's write lock. Without a
//! limit the exporter would take everything queued, so the hold would grow with
//! the backlog, and everybody else who needs the lock (the history mover, the
//! pruner) would wait the longer the further behind the projection is.

use nano_server_storage::journal::ExportBatch;
use nanobpmn_engine_core::Event;

use crate::exporting_gate::events_bytes;

/// Events per projected batch. A trade-off: larger batches project a backlog
/// faster, but hold the write lock longer and leave the history mover fewer
/// turns. `read-model/examples/history_drain.rs` measures both.
pub(crate) const MAX_EVENTS: usize = 4_000;

/// Encoded bytes per projected batch, for events with large payloads.
pub(crate) const MAX_BYTES: u64 = 4 * 1024 * 1024;

/// What a batch that is being put together contains so far.
#[derive(Debug, Default)]
pub(crate) struct Fill {
    events: usize,
    bytes: u64,
}

impl Fill {
    /// Counts `batch`. Not every producer charges its bytes to the exporter
    /// queue; what is not charged is measured.
    pub(crate) fn add(&mut self, batch: &ExportBatch) {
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
        self.events >= MAX_EVENTS || self.bytes >= MAX_BYTES
    }
}

/// How many of the leading `events` make one full batch: all of them when they
/// stay below the limit, and at least one if there are any.
pub(crate) fn full_batch_len<'a>(events: impl IntoIterator<Item = &'a Event>) -> usize {
    let mut fill = Fill::default();
    for event in events {
        fill.add_sized(1, events_bytes(std::slice::from_ref(event)));
        if fill.is_full() {
            break;
        }
    }
    fill.events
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

    #[test]
    fn a_batch_is_full_at_either_limit() {
        for (events, bytes, full) in [
            (0, 0, false),
            (MAX_EVENTS - 1, MAX_BYTES - 1, false),
            (MAX_EVENTS, 0, true),
            (1, MAX_BYTES, true),
            (usize::MAX, u64::MAX, true),
        ] {
            let mut fill = Fill::default();
            fill.add_sized(events, bytes);
            fill.add_sized(0, 0);
            assert_eq!(fill.is_full(), full, "{events} events, {bytes} bytes");
        }
    }

    /// A batch without a queue charge is measured, a charged one is not.
    #[test]
    fn uncharged_bytes_are_measured() {
        let large = Arc::new(vec![event(MAX_BYTES as usize)]);
        for (batch, full) in [
            (ExportBatch::events(Arc::clone(&large), 0), true),
            (ExportBatch::events(large, 10), false),
        ] {
            let mut fill = Fill::default();
            fill.add(&batch);
            assert_eq!(fill.is_full(), full);
        }
    }

    #[test]
    fn a_long_run_is_cut_at_either_limit() {
        assert_eq!(full_batch_len(&[]), 0);
        assert_eq!(full_batch_len(&vec![event(1); 10]), 10);
        assert_eq!(full_batch_len(&vec![event(1); MAX_EVENTS + 1]), MAX_EVENTS);
        assert_eq!(full_batch_len(&vec![event(MAX_BYTES as usize); 2]), 1);
    }
}
