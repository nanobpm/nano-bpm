//! The exporter's exporting-phase gate (#3276).
//!
//! `POST /v2/exporting/pause` commits a `SetExportingPhase { Paused }` on every
//! partition's replicated log; `resume` commits `{ Exporting }`. Each partition's
//! exporter sees those events **in log order** on its channel, and this gate
//! turns them into exporter behaviour:
//!
//! - **Hard pause** — every batch after the pause event (events, projection
//!   fences, reseed markers alike) is *held*, in order, never projected and
//!   never dropped, until the resume event arrives on the same channel; then
//!   the held batches are released ahead of everything after them.
//! - **Soft pause** — batches keep flowing; only the compaction hold differs.
//!
//! On every phase event the gate records the phase in the sink
//! ([`ProjectionSink::record_exporting_phase`]), which sets or lifts the
//! compaction hold at the sink's acknowledged position. The compaction gates
//! cap their watermark by that hold, so neither a hard nor a soft pause lets
//! the journal compact past what was acknowledged when the pause took effect.
//! The hold is recorded on intake, before batches queued ahead of the pause are
//! exported, so it can only be lower (more conservative) than the pause point.
//!
//! The held suffix is **journal-backed** where the journal can be re-read
//! (#3624): a plain event batch stamped with its journal position
//! ([`ExportBatch::position`], set by the segmented journals) is dropped on intake and only its position range is kept, so a
//! pause that lasts while timer work keeps committing holds bounded control
//! metadata, not the events. On resume the range is re-read from the journal
//! one segment at a time ([`ChunkReader`]) and exported in its original
//! order. The compaction hold recorded on the pause keeps that range on disk.
//!
//! Everything else stays in memory: control markers (projection fences,
//! snapshot-adoption reseeds), batches without a position (the in-memory and
//! legacy single-file journals, whose exporter has nothing to re-read), the
//! boot tail, and — after a snapshot adoption marker inside the pause, whose
//! reseed re-bases the shard — every later batch of that pause. Those bytes
//! are published as `nanobpm_exporting_paused_held_bytes` and logged each
//! time they double past [`HELD_LOG_FLOOR`]. See `docs/exporting-pause.md`.
//!
//! The boot tail (events above the watermark at startup) passes through the same
//! rules: [`ExportingGate::boot`] splits it at phase events, returns the part
//! that may be redelivered now and keeps the rest held for release on resume.

use std::collections::VecDeque;
use std::sync::Arc;

use nano_server_storage::journal::ExportBatch;
use nano_server_storage::readstore::{ExportSignals, ProjectionSink};
use nanobpmn_engine_core::{Event, ExportingPhase};
use nanobpmn_read_model::{EvictionSummary, RetentionSweep};

use crate::export_limit::{Fill, Limit};

/// How often an idle exporter looks whether the archiving a retention sweep
/// waits for is finished (#4495).
const CAPTURE_POLL: std::time::Duration = std::time::Duration::from_millis(250);

/// The last exporting-phase change carried by `events`, if any, with the
/// request revision that set it (#3971).
pub(crate) fn phase_change(events: &[Event]) -> Option<(ExportingPhase, u64)> {
    events.iter().rev().find_map(|e| match e {
        Event::ExportingPhaseSet { phase, revision } => Some((*phase, *revision)),
        _ => None,
    })
}

/// The revision of the last hard pause carried by `events`, if any (#3448).
fn pause_revision(events: &[Event]) -> Option<u64> {
    events.iter().rev().find_map(|e| match e {
        Event::ExportingPhaseSet {
            phase: ExportingPhase::Paused,
            revision,
        } => Some(*revision),
        _ => None,
    })
}

/// The exporting-phase change `batch` carries, if any (#3430): the last
/// phase event in its events or, for a snapshot-adoption marker (which carries
/// no events), the phase in the adopted engine state. A follower that adopts a
/// leader's snapshot skips the log entries that set the phase, so the adopted
/// state is the only place it can learn of a pause or resume; missing it would
/// hold a paused shard forever, or keep exporting past a pause.
pub(crate) fn batch_phase_change(batch: &ExportBatch) -> Option<(ExportingPhase, u64)> {
    phase_change(&batch.events).or_else(|| {
        batch
            .adopted_state
            .as_ref()
            .map(|s| (s.exporting_phase, s.exporting_revision))
    })
}

/// Encoded (JSON) size of `events`, measured without allocating.
///
/// Held bytes are measured from the payload itself, never from
/// [`ExportBatch::bytes`]: that is a queue-accounting charge, which some
/// producers (`Journal::persist`, the non-shared Raft path) leave at zero, and
/// boot-tail events carry no charge at all.
pub(crate) fn events_bytes(events: &[Event]) -> u64 {
    struct Count(u64);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len() as u64);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut total = 0u64;
    for event in events {
        let mut c = Count(0);
        // An event that fails to encode still costs something; count it as 1.
        let n = match serde_json::to_writer(&mut c, event) {
            Ok(()) => c.0,
            Err(_) => 1,
        };
        total = total.saturating_add(n);
    }
    total
}

/// Held bytes at which the gate first warns; it warns again at each doubling.
pub(crate) const HELD_LOG_FLOOR: u64 = 16 * 1024 * 1024;

/// Re-reads `[from, to)` of this shard's partition from the journal (#3624):
/// the next non-empty chunk starting at `from`, or an error to retry
/// (`nano_server_storage::seglog::read_partition_chunk`).
pub(crate) type ChunkReader = Arc<dyn Fn(u64, u64) -> std::io::Result<Vec<Event>> + Send + Sync>;

/// A journal-backed run of the held suffix (#3624): the partition's events at
/// positions `[from, to)`, plus the exporter-queue bytes their dropped batches
/// were charged (released once the re-read events are exported).
#[derive(Debug)]
struct JournalRun {
    from: u64,
    to: u64,
    bytes: u64,
    /// The exports the run is handed out in (#4974), in order and covering it
    /// whole. Put together on intake, from whole batches: the events read back
    /// do not say where a command ends. One entry per export, not per command,
    /// so a long pause still holds little.
    exports: VecDeque<PlannedExport>,
}

/// One export of a [`JournalRun`].
#[derive(Debug)]
struct PlannedExport {
    fill: Fill,
    /// The position behind its last event.
    to: u64,
}

impl JournalRun {
    /// An empty run at position `at`.
    fn new(at: u64) -> Self {
        Self {
            from: at,
            to: at,
            bytes: 0,
            exports: VecDeque::new(),
        }
    }

    /// Adds `batch`, whose events start where the run ends.
    fn push(&mut self, batch: &ExportBatch, position: u64) {
        self.to = position;
        self.bytes = self.bytes.saturating_add(u64::from(batch.bytes));
        if let Some(last) = self.exports.back_mut()
            && last.fill.take(batch)
        {
            last.to = position;
            return;
        }
        let mut fill = Fill::new(Limit::EXPORT);
        // An empty one takes anything.
        fill.take(batch);
        self.exports.push_back(PlannedExport { fill, to: position });
    }
}

/// One held entry, in channel order.
enum Held {
    /// A batch kept in memory.
    Batch(ExportBatch),
    /// Consecutive plain event batches dropped in favour of the journal.
    Journal(JournalRun),
}

/// One released entry, in order.
enum Ready {
    Item(GateItem),
    Journal(JournalRun),
}

/// Whether `batch` is a plain event batch with nothing but events to carry
/// (#3624): only those may be dropped and re-read from the journal.
fn plain_events(batch: &ExportBatch) -> bool {
    batch.fence.is_none()
        && batch.adopted_state.is_none()
        && !batch.skipped_entries
        && batch.reseed_pending.is_none()
        && !batch.events.is_empty()
}

/// What the gate hands the exporter loop next.
pub(crate) enum GateItem {
    /// A held boot-tail segment released by a resume: redeliver it exactly
    /// like the boot tail.
    Boot(Vec<Event>),
    /// A live batch to export.
    Batch(ExportBatch),
    /// Nothing to export, but the instances the last retention sweep kept
    /// because they were not archived yet now are (#4495): sweep again.
    Sweep,
}

pub(crate) struct ExportingGate {
    paused: bool,
    /// Boot-tail events held by a hard pause (released first on resume).
    held_boot: Vec<Event>,
    /// Live batches held by a hard pause, in channel order.
    held: VecDeque<Held>,
    /// Re-reads the journal for journal-backed runs (#3624); `None` keeps
    /// every held batch in memory.
    reader: Option<ChunkReader>,
    /// What is left of the last chunk read for the run at the front of
    /// `ready`: a chunk can be larger than one export may be (#4974).
    chunk: VecDeque<Event>,
    /// Whether the current pause may still drop batches in favour of the
    /// journal: cleared by a snapshot adoption marker held in the pause.
    journal_backed: bool,
    /// Encoded bytes of `held_boot` and `held` (published to the held-bytes
    /// gauge), measured by [`events_bytes`].
    held_bytes: u64,
    /// The held-bytes level at which the next warning is logged.
    next_held_log: u64,
    /// Items released for export, in order.
    ready: VecDeque<Ready>,
    /// Items ever pushed to / popped from `ready` (#3448): the items a resume
    /// released are delivered once `popped` reaches `release_mark`.
    pushed: u64,
    popped: u64,
    release_mark: u64,
    /// Revision of the hard pause currently in effect (#3448), acknowledged
    /// through `signals` once every export admitted before it finished.
    pause_revision: u64,
    /// The shard's held-suffix-pending signal and pause acknowledgement
    /// (#3448), owned (written) by this gate.
    signals: Arc<ExportSignals>,
    /// The last retention sweep kept instances the sink was still archiving.
    sweep_again: bool,
    /// [`ProjectionSink::captures_finished`] when the running retention sweep
    /// started, which may span many [`Self::pace_prune`] calls.
    sweep_captures_before: Option<u64>,
}

impl ExportingGate {
    /// A gate starting in the phase the sink last recorded.
    ///
    /// The read is retried until it succeeds, like [`Self::record`]: the gate
    /// keeps its phase for the exporter's lifetime and only a phase event
    /// changes it, so a guessed phase would stick. Guessing `Exporting` would
    /// unpause a paused shard; guessing `Paused` would hold an exporting shard
    /// forever, since a resume against an already-exporting engine commits no
    /// phase event to lift it. Blocking here exports nothing, which is the
    /// safe side of both.
    #[cfg(test)]
    pub(crate) fn new(sink: &dyn ProjectionSink) -> Self {
        Self::with_signals(sink, Arc::new(ExportSignals::default()))
    }

    /// [`Self::new`] publishing to the shard's `signals` (#3448).
    pub(crate) fn with_signals(sink: &dyn ProjectionSink, signals: Arc<ExportSignals>) -> Self {
        let mut attempt = 0u64;
        let phase = loop {
            match sink.exporting_state() {
                Ok((phase, _)) => break phase,
                Err(e) => {
                    attempt += 1;
                    if attempt == 1 || attempt.is_multiple_of(64) {
                        tracing::warn!(
                            attempt,
                            "reading the exporting phase failed ({e}); retrying"
                        );
                    }
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
            }
        };
        let paused = phase == ExportingPhase::Paused;
        if paused {
            signals.set_held_suffix_pending(true);
        }
        Self {
            paused,
            held_boot: Vec::new(),
            held: VecDeque::new(),
            reader: None,
            chunk: VecDeque::new(),
            journal_backed: true,
            held_bytes: 0,
            next_held_log: HELD_LOG_FLOOR,
            ready: VecDeque::new(),
            pushed: 0,
            popped: 0,
            release_mark: 0,
            pause_revision: 0,
            signals,
            sweep_again: false,
            sweep_captures_before: None,
        }
    }

    /// Re-reads the held suffix from the journal through `reader` (#3624)
    /// instead of keeping its plain event batches in memory.
    pub(crate) fn with_reader(mut self, reader: Option<ChunkReader>) -> Self {
        self.reader = reader;
        self
    }

    /// Whether the shard has a held suffix pending (#3448): a hard pause is
    /// in effect, something is held, or released held items have not all
    /// been delivered yet.
    pub(crate) fn held_suffix_pending(&self) -> bool {
        self.paused
            || !self.held.is_empty()
            || !self.held_boot.is_empty()
            || self.popped < self.release_mark
    }

    /// Seeds the revision of the hard pause the shard is in at startup
    /// (#3448), acknowledged once the boot tail ahead of it was delivered.
    /// Call it AFTER the boot tail was applied: a staged boot phase or a
    /// historical pause event may enter or re-enter the pause, and the
    /// recovered revision must survive both (#3448 review).
    pub(crate) fn seed_pause_revision(&mut self, revision: u64) {
        if self.paused {
            self.pause_revision = self.pause_revision.max(revision);
        }
    }

    /// Whether a boot-tail segment is still held (#3448): the boot guard
    /// (`ProjectionSink::boot_redelivered`) must wait until it is delivered.
    pub(crate) fn holds_boot(&self) -> bool {
        !self.held_boot.is_empty()
    }

    /// Publishes the held-suffix signal and, when the hard pause in effect
    /// left nothing to export, its acknowledgement (#3448). Called by the
    /// exporter thread only between exports, so every item popped earlier
    /// was handed to the sink; an asynchronous sink must also report it
    /// drained (#3448 review). Returns whether a pause is still waiting on
    /// that drain, so the caller polls instead of blocking.
    fn publish(&self, sink: &dyn ProjectionSink) -> bool {
        self.signals
            .set_held_suffix_pending(self.held_suffix_pending());
        if self.paused && self.ready.is_empty() {
            if !sink.export_drained() {
                return true;
            }
            self.signals.ack_paused(self.pause_revision);
        }
        false
    }

    fn push_ready(&mut self, item: GateItem) {
        self.push_ready_entry(Ready::Item(item));
    }

    fn push_ready_entry(&mut self, entry: Ready) {
        self.ready.push_back(entry);
        self.pushed = self.pushed.saturating_add(1);
    }

    /// Whether a hard pause is holding batches.
    #[cfg(test)]
    pub(crate) fn is_paused(&self) -> bool {
        self.paused
    }

    fn record(sink: &dyn ProjectionSink, phase: ExportingPhase, revision: u64) {
        // Retried like an export: a lost hold record would let compaction
        // outrun a pause, and a lost lift would keep compaction held. The
        // sink ignores a change older than the one it recorded (#3971), so
        // a replayed resume cannot lift a newer pause's hold.
        let mut attempt = 0u64;
        while let Err(e) = sink.record_exporting_phase(phase, revision) {
            attempt += 1;
            if attempt == 1 || attempt.is_multiple_of(64) {
                tracing::warn!(
                    attempt,
                    "recording exporting phase {phase:?} failed ({e}); retrying"
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }

    /// Applies the boot tail: returns the events to redeliver now (everything
    /// up to the first hard pause still in effect) and holds the rest.
    #[cfg(test)]
    pub(crate) fn boot(&mut self, tail: Vec<Event>, sink: &dyn ProjectionSink) -> Vec<Event> {
        self.boot_with_phases(tail, &[], sink)
    }

    /// [`Self::boot`] with phase changes that no tail event carries (#3430
    /// review): each `(offset, phase)` applies `phase` just before the tail
    /// event at `offset` (at the end when `offset >= tail.len()`), exactly as
    /// an `ExportingPhaseSet` event there would. A pending snapshot adoption
    /// whose fence lies inside a redelivered tail uses this to carry the
    /// adopted phase through the gate at its fence, after the pre-fence phase
    /// events and before every event past it. `phases` is in offset order.
    pub(crate) fn boot_with_phases(
        &mut self,
        tail: Vec<Event>,
        phases: &[(usize, ExportingPhase, u64)],
        sink: &dyn ProjectionSink,
    ) -> Vec<Event> {
        // Fast path: nothing to hold or record, so hand the tail back as is
        // instead of rebuilding it into a second full-size allocation.
        if !self.paused
            && phases.is_empty()
            && !tail
                .iter()
                .any(|e| matches!(e, Event::ExportingPhaseSet { .. }))
        {
            return tail;
        }
        let mut now = Vec::new();
        let mut next = 0usize;
        // As for a live batch, a change takes effect behind the Raft entry
        // that carries it: the entry's last record dates its events (#4603),
        // so the entry is never split between "now" and "held".
        let mut entry_ends: VecDeque<usize> = tail
            .iter()
            .enumerate()
            .filter(|(_, e)| matches!(e, Event::RaftEntryApplied { .. }))
            .map(|(i, _)| i)
            .collect();
        let mut changes: Vec<(ExportingPhase, u64)> = Vec::new();
        for (i, event) in tail.into_iter().enumerate() {
            while let Some(&(at, phase, revision)) = phases.get(next) {
                if at > i {
                    break;
                }
                self.boot_phase(phase, revision, &mut now, sink);
                next += 1;
            }
            if let Event::ExportingPhaseSet { phase, revision } = &event {
                changes.push((*phase, *revision));
            }
            while entry_ends.front().is_some_and(|end| *end < i) {
                entry_ends.pop_front();
            }
            let inside_entry = entry_ends.front().is_some_and(|end| *end > i);
            if self.paused {
                let bytes = events_bytes(std::slice::from_ref(&event));
                self.held_boot.push(event);
                self.account_held(bytes);
                self.signals.set_held_suffix_pending(true);
            } else {
                now.push(event);
            }
            if inside_entry {
                continue;
            }
            for (phase, revision) in changes.drain(..) {
                if phase == ExportingPhase::Paused {
                    self.pause_revision = revision;
                }
                self.boot_phase(phase, revision, &mut now, sink);
            }
        }
        for &(_, phase, revision) in phases.get(next..).unwrap_or(&[]) {
            self.boot_phase(phase, revision, &mut now, sink);
        }
        now
    }

    /// One phase change while applying the boot tail.
    fn boot_phase(
        &mut self,
        phase: ExportingPhase,
        revision: u64,
        now: &mut Vec<Event>,
        sink: &dyn ProjectionSink,
    ) {
        Self::record(sink, phase, revision);
        let paused = phase == ExportingPhase::Paused;
        if self.paused && !paused {
            now.append(&mut self.held_boot);
            self.release_held_bytes();
        }
        self.paused = paused;
    }

    /// Admits one batch from the channel.
    pub(crate) fn intake(&mut self, batch: ExportBatch, sink: &dyn ProjectionSink) {
        let change = batch_phase_change(&batch);
        let revision = pause_revision(&batch.events)
            .or_else(|| batch.adopted_state.as_ref().map(|s| s.exporting_revision));
        if self.paused {
            self.hold(batch);
        } else {
            self.push_ready(GateItem::Batch(batch));
        }
        let Some((phase, phase_revision)) = change else {
            return;
        };
        Self::record(sink, phase, phase_revision);
        let paused = phase == ExportingPhase::Paused;
        if paused {
            self.pause_revision = revision.unwrap_or(self.pause_revision);
            self.signals.set_held_suffix_pending(true);
        }
        if self.paused && !paused {
            if !self.held_boot.is_empty() {
                let boot = std::mem::take(&mut self.held_boot);
                self.push_ready(GateItem::Boot(boot));
            }
            while let Some(h) = self.held.pop_front() {
                self.push_ready_entry(match h {
                    Held::Batch(b) => Ready::Item(GateItem::Batch(b)),
                    Held::Journal(run) => Ready::Journal(run),
                });
            }
            self.journal_backed = true;
            self.release_mark = self.pushed;
            self.release_held_bytes();
        }
        self.paused = paused;
    }

    fn hold(&mut self, batch: ExportBatch) {
        if let Some(position) = batch.position
            && self.reader.is_some()
            && self.journal_backed
            && plain_events(&batch)
        {
            let start = position.saturating_sub(batch.events.len() as u64);
            match self.held.back_mut() {
                Some(Held::Journal(run)) if run.to == start => run.push(&batch, position),
                _ => {
                    let mut run = JournalRun::new(start);
                    run.push(&batch, position);
                    self.held.push_back(Held::Journal(run));
                }
            }
            self.signals.set_held_suffix_pending(true);
            return;
        }
        if batch.adopted_state.is_some() {
            // The reseed re-bases the shard: keep the rest of this pause in
            // memory rather than reason about positions across it.
            self.journal_backed = false;
        }
        let bytes = events_bytes(&batch.events);
        self.held.push_back(Held::Batch(batch));
        self.account_held(bytes);
        self.signals.set_held_suffix_pending(true);
    }

    fn account_held(&mut self, bytes: u64) {
        self.held_bytes = self.held_bytes.saturating_add(bytes);
        crate::metrics::add_exporting_paused_held_bytes(i64::try_from(bytes).unwrap_or(i64::MAX));
        if self.held_bytes >= self.next_held_log {
            tracing::warn!(
                held_bytes = self.held_bytes,
                held_batches = self.held.len(),
                held_boot_events = self.held_boot.len(),
                "exporting is hard-paused: held export batches keep growing in memory until resume"
            );
            while self.next_held_log <= self.held_bytes {
                self.next_held_log = self.next_held_log.saturating_mul(2);
                if self.next_held_log == u64::MAX {
                    break;
                }
            }
        }
    }

    fn release_held_bytes(&mut self) {
        let bytes = std::mem::take(&mut self.held_bytes);
        self.next_held_log = HELD_LOG_FLOOR;
        crate::metrics::add_exporting_paused_held_bytes(-i64::try_from(bytes).unwrap_or(i64::MAX));
    }

    /// Encoded bytes currently held by a hard pause.
    #[cfg(test)]
    pub(crate) fn held_bytes(&self) -> u64 {
        self.held_bytes
    }

    /// The next released item, if one is ready. A journal-backed run is
    /// re-read one chunk at a time and handed out in the exports planned for it;
    /// it is popped once fully delivered. A chunk that ends inside an export
    /// ends that export early: a chunk ends with a journal segment, and a
    /// segment never ends inside a command or a Raft entry.
    pub(crate) fn pop(&mut self) -> Option<GateItem> {
        let run = match self.ready.front_mut()? {
            Ready::Journal(run) => run,
            Ready::Item(_) => {
                let Some(Ready::Item(item)) = self.ready.pop_front() else {
                    return None;
                };
                self.popped = self.popped.saturating_add(1);
                return Some(item);
            }
        };
        if let Some(reader) = self.reader.as_ref()
            && self.chunk.is_empty()
            && run.from < run.to
        {
            self.chunk = read_chunk(reader.as_ref(), run.from, run.to).into();
        }
        let planned = run.exports.front();
        let len = planned
            .and_then(|p| usize::try_from(p.to.saturating_sub(run.from)).ok())
            .map_or(self.chunk.len(), |left| left.min(self.chunk.len()));
        // Known for a whole export only; a part is measured when it is needed.
        let encoded_bytes = planned
            .filter(|p| p.fill.events() == len)
            .map(|p| p.fill.bytes());
        let events: Vec<Event> = self.chunk.drain(..len).collect();
        run.from = if events.is_empty() {
            // Nothing left to read: release the queue charge only.
            run.to
        } else {
            run.from.saturating_add(events.len() as u64)
        };
        if run.exports.front().is_some_and(|p| p.to <= run.from) {
            run.exports.pop_front();
        }
        // The run keeps its queue charge until its final chunk is read, so
        // the queue cannot refill while the rest of the run is still pending.
        let charge = if run.from >= run.to {
            u32::try_from(run.bytes).unwrap_or(u32::MAX)
        } else {
            0
        };
        run.bytes -= u64::from(charge);
        let mut batch = ExportBatch::events(Arc::new(events), charge);
        batch.encoded_bytes = encoded_bytes;
        batch.position = Some(run.from);
        // Its original queue time is gone, and a deliberate pause is not
        // projection lag (#4571).
        batch.queued_at = None;
        if run.from >= run.to && run.bytes == 0 {
            self.ready.pop_front();
            self.popped = self.popped.saturating_add(1);
        }
        Some(GateItem::Batch(batch))
    }

    /// The next released item only when it is a live batch (the exporter
    /// merges consecutive batches; a released boot segment ends the merge).
    /// A journal-backed run also ends it: each re-read chunk is exported on
    /// its own before the next is read, so a long resumed run is never
    /// accumulated in memory (#3624).
    pub(crate) fn pop_batch(&mut self) -> Option<ExportBatch> {
        match self.ready.front() {
            Some(Ready::Item(GateItem::Batch(_))) => match self.pop() {
                Some(GateItem::Batch(b)) => Some(b),
                _ => None,
            },
            _ => None,
        }
    }

    /// Blocks for the next released item, admitting channel batches as they
    /// arrive. `None` once the channel closed and nothing is released.
    pub(crate) fn recv(
        &mut self,
        rx: &std::sync::mpsc::Receiver<ExportBatch>,
        sink: &dyn ProjectionSink,
    ) -> Option<GateItem> {
        loop {
            // Between exports (#3448): everything popped before was delivered.
            let draining = self.publish(sink);
            if let Some(item) = self.pop() {
                return Some(item);
            }
            let batch = match rx.try_recv() {
                Ok(b) => b,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => return None,
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    // #4495: nothing waits, so the sink may archive.
                    sink.set_projection_behind(false);
                    if draining || self.sweep_again {
                        let wait = if draining {
                            std::time::Duration::from_millis(20)
                        } else {
                            CAPTURE_POLL
                        };
                        match rx.recv_timeout(wait) {
                            Ok(b) => b,
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                                if self.sweep_again && !sink.captures_pending() {
                                    self.sweep_again = false;
                                    return Some(GateItem::Sweep);
                                }
                                continue;
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return None,
                        }
                    } else {
                        rx.recv().ok()?
                    }
                }
            };
            self.intake(batch, sink);
        }
    }

    /// Whether more work is released and waiting (#4534), admitting what the
    /// channel already holds until something is. Takes nothing out.
    pub(crate) fn has_waiting(
        &mut self,
        rx: &std::sync::mpsc::Receiver<ExportBatch>,
        sink: &dyn ProjectionSink,
    ) -> bool {
        while self.ready.is_empty() {
            match rx.try_recv() {
                Ok(batch) => self.intake(batch, sink),
                Err(_) => return false,
            }
        }
        true
    }

    /// Runs `sweep` (fixed-count retention) step by step while nothing waits to
    /// be projected (#4618). With work waiting it runs one step and returns;
    /// the sweep continues after that work was projected, so it makes progress
    /// under load and holds back a batch for at most one step. `carried` says
    /// the exporter already holds the next batch. Leaves `None` once the sweep
    /// is over. Returns what was evicted.
    ///
    /// The sweep never archives (#4495). If it kept instances the sink is still
    /// archiving, an idle [`Self::recv`] returns [`GateItem::Sweep`] once they
    /// are archived.
    pub(crate) fn pace_prune(
        &mut self,
        rx: &std::sync::mpsc::Receiver<ExportBatch>,
        sink: &dyn ProjectionSink,
        carried: bool,
        max_keep: usize,
        sweep: &mut Option<RetentionSweep>,
    ) -> EvictionSummary {
        let mut total = EvictionSummary::default();
        while let Some(running) = sweep.as_mut() {
            // Archiving that ends during the sweep may come too late for it,
            // between two calls or within one step. So it is counted from the
            // sweep's start: looking at what is pending now and then can miss it.
            let before = *self
                .sweep_captures_before
                .get_or_insert_with(|| sink.captures_finished());
            let over = match sink.prune_terminal_step(max_keep, running) {
                Ok(Some(evicted)) => {
                    total.merge(evicted);
                    running.is_done()
                }
                Ok(None) => true,
                Err(e) => {
                    tracing::warn!("history retention prune failed: {e}");
                    true
                }
            };
            if over {
                self.sweep_captures_before = None;
                // Pending first: what ends after that look is counted.
                let archiving = sink.captures_pending() || sink.captures_finished() != before;
                self.sweep_again = running.kept_uncaptured() && archiving;
                *sweep = None;
            }
            // Looked at after the step, so a batch that arrived during it is
            // next, as one that waited before it is.
            if carried || self.has_waiting(rx, sink) {
                break;
            }
        }
        total
    }

    /// Non-blocking: the next released live batch, admitting whatever the
    /// channel already holds.
    pub(crate) fn try_recv_batch(
        &mut self,
        rx: &std::sync::mpsc::Receiver<ExportBatch>,
        sink: &dyn ProjectionSink,
    ) -> Option<ExportBatch> {
        loop {
            if !self.ready.is_empty() {
                return self.pop_batch();
            }
            let batch = rx.try_recv().ok()?;
            self.intake(batch, sink);
        }
    }

    /// Non-blocking: `first` and the released live batches after it that are
    /// projected together with it, and the one taken out that starts the next
    /// batch instead: a reseed marker (#2589), or a command that is a batch of
    /// its own.
    ///
    /// Limited (#4974), so that the other writers of the read model do not wait
    /// longer the further behind the projection is.
    pub(crate) fn fill_batch(
        &mut self,
        first: ExportBatch,
        rx: &std::sync::mpsc::Receiver<ExportBatch>,
        sink: &dyn ProjectionSink,
    ) -> (Vec<ExportBatch>, Option<ExportBatch>) {
        let mut fill = Fill::new(Limit::EXPORT);
        // The first is always taken.
        fill.take(&first);
        let mut batch = vec![first];
        while !fill.is_full()
            && let Some(next) = self.try_recv_batch(rx, sink)
        {
            if next.adopted_state.is_some() || !fill.take(&next) {
                return (batch, Some(next));
            }
            batch.push(next);
        }
        (batch, None)
    }
}

/// Re-reads the next chunk of `[from, to)`, retrying until it succeeds: the
/// exporter must never skip events (see `retry_until_ok` in `main.rs`), and
/// the compaction hold keeps the range on disk, so a failure is transient.
fn read_chunk(
    reader: &(dyn Fn(u64, u64) -> std::io::Result<Vec<Event>> + Send + Sync),
    from: u64,
    to: u64,
) -> Vec<Event> {
    let mut backoff = std::time::Duration::from_millis(5);
    let mut attempt = 0u64;
    loop {
        match reader(from, to) {
            Ok(events) if !events.is_empty() => return events,
            Ok(_) => {}
            Err(e) => {
                attempt += 1;
                if attempt == 1 || attempt.is_multiple_of(64) {
                    tracing::warn!(
                        attempt,
                        from,
                        to,
                        "re-reading the paused export suffix from the journal failed ({e}); retrying"
                    );
                }
            }
        }
        std::thread::sleep(backoff);
        backoff = (backoff * 2).min(std::time::Duration::from_secs(1));
    }
}

impl Drop for ExportingGate {
    fn drop(&mut self) {
        self.release_held_bytes();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use nano_server_storage::readstore::ExportOutcome;

    use super::*;

    #[derive(Default)]
    struct Recorder {
        phases: Mutex<Vec<ExportingPhase>>,
    }

    impl ProjectionSink for Recorder {
        fn export_at(
            &self,
            _base: Option<u64>,
            _events: &[&Event],
        ) -> anyhow::Result<ExportOutcome> {
            Ok(ExportOutcome {
                terminal_keys: Vec::new(),
                inflight_delta: 0,
            })
        }
        fn record_exporting_phase(
            &self,
            phase: ExportingPhase,
            _revision: u64,
        ) -> anyhow::Result<()> {
            self.phases
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(phase);
            Ok(())
        }
    }

    fn phase(p: ExportingPhase) -> ExportBatch {
        ExportBatch::events(
            Arc::new(vec![Event::ExportingPhaseSet {
                phase: p,
                revision: 0,
            }]),
            0,
        )
    }

    fn marker(n: u64) -> Event {
        Event::JobLockExpired {
            job_key: n,
            instance_key: 0,
        }
    }

    fn plain(n: u64) -> ExportBatch {
        ExportBatch::events(Arc::new(vec![marker(n)]), 0)
    }

    fn label(item: GateItem) -> String {
        match item {
            GateItem::Boot(events) => format!("boot{}", events.len()),
            GateItem::Batch(b) => match b.events.first() {
                Some(Event::ExportingPhaseSet { phase, .. }) => format!("{phase:?}"),
                Some(Event::JobLockExpired { job_key, .. }) => format!("e{job_key}"),
                _ => "?".into(),
            },
            GateItem::Sweep => "sweep".into(),
        }
    }

    /// A sink with `left` retention steps, sending `arrives` during its first
    /// step and recording what it is told about waiting batches.
    #[derive(Default)]
    struct Stepping {
        left: Mutex<usize>,
        behind: Mutex<Vec<bool>>,
        arrives: Mutex<Option<(std::sync::mpsc::Sender<ExportBatch>, ExportBatch)>>,
    }

    impl Stepping {
        fn step(&self) -> bool {
            if let Some((tx, batch)) = self.arrives.lock().unwrap().take() {
                tx.send(batch).unwrap();
            }
            let mut left = self.left.lock().unwrap();
            *left = left.saturating_sub(1);
            *left > 0
        }
    }

    impl ProjectionSink for Stepping {
        fn export_at(
            &self,
            _base: Option<u64>,
            _events: &[&Event],
        ) -> anyhow::Result<ExportOutcome> {
            Ok(ExportOutcome {
                terminal_keys: Vec::new(),
                inflight_delta: 0,
            })
        }
        fn set_projection_behind(&self, behind: bool) {
            self.behind.lock().unwrap().push(behind);
        }
        fn prune_terminal_step(
            &self,
            _max_keep: usize,
            _sweep: &mut RetentionSweep,
        ) -> anyhow::Result<Option<EvictionSummary>> {
            Ok(self.step().then(EvictionSummary::default))
        }
    }

    /// #4618: a batch waits for at most one retention step, whether it was
    /// there before the step or arrived during it, and the sweep stays open.
    /// With nothing waiting the sweep runs to its end.
    #[test]
    fn a_retention_sweep_yields_after_the_step_a_batch_arrives_in() {
        let sink = Stepping::default();
        *sink.left.lock().unwrap() = 9;
        let mut gate = ExportingGate::new(&sink);
        let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
        let mut sweep = Some(RetentionSweep::new(100));
        gate.pace_prune(&rx, &sink, true, 1, &mut sweep);
        assert_eq!(*sink.left.lock().unwrap(), 8, "a carried batch waits");
        *sink.arrives.lock().unwrap() = Some((tx, plain(1)));
        gate.pace_prune(&rx, &sink, false, 1, &mut sweep);
        assert_eq!(*sink.left.lock().unwrap(), 7, "a batch arrived meanwhile");
        gate.pace_prune(&rx, &sink, false, 1, &mut sweep);
        assert_eq!(*sink.left.lock().unwrap(), 6, "that batch still waits");
        assert!(sweep.is_some());
        assert_eq!(gate.recv(&rx, &sink).map(label).as_deref(), Some("e1"));
        gate.pace_prune(&rx, &sink, false, 1, &mut sweep);
        assert_eq!(*sink.left.lock().unwrap(), 0);
        assert!(sweep.is_none());
    }

    /// #4495: an exporter with nothing to export tells its sink so, which lets
    /// the sink archive, but not while a batch waits.
    #[test]
    fn an_idle_exporter_tells_the_sink_that_nothing_waits() {
        let sink = Stepping::default();
        let mut gate = ExportingGate::new(&sink);
        let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
        tx.send(plain(1)).unwrap();
        assert_eq!(gate.recv(&rx, &sink).map(label).as_deref(), Some("e1"));
        assert!(sink.behind.lock().unwrap().is_empty(), "a batch waited");
        std::thread::scope(|s| {
            s.spawn(|| {
                while sink.behind.lock().unwrap().is_empty() {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                tx.send(plain(2)).unwrap();
            });
            assert_eq!(gate.recv(&rx, &sink).map(label).as_deref(), Some("e2"));
        });
        assert_eq!(*sink.behind.lock().unwrap(), [false]);
    }

    /// When a sweep's archiving ends, relative to the step that keeps the
    /// instances.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Archiving {
        /// Queued before the step, archived between two calls.
        BetweenCalls,
        /// Queued and archived during the step.
        WithinStep,
        /// Queued before the step, archived after the sweep.
        AfterSweep,
        /// Nothing is queued: the finished captures lost their archive rows.
        Never,
    }

    /// A real read model and capture worker. `during_step` is exported at the
    /// start of the next retention step and archived before that step returns.
    struct ArchivingStore {
        store: Arc<nano_server_storage::readstore::ReadStore>,
        during_step: Mutex<Vec<Event>>,
    }

    impl ArchivingStore {
        /// Lets the worker archive what is queued and waits until it has.
        fn archive(&self) {
            self.store.set_projection_behind(false);
            let started = std::time::Instant::now();
            while self.store.captures_pending() {
                assert!(started.elapsed() < std::time::Duration::from_secs(60));
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
    }

    impl ProjectionSink for ArchivingStore {
        fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
            ProjectionSink::export_at(&*self.store, base, events)
        }
        fn captures_pending(&self) -> bool {
            self.store.captures_pending()
        }
        fn captures_finished(&self) -> u64 {
            self.store.captures_finished()
        }
        fn prune_terminal_step(
            &self,
            max_keep: usize,
            sweep: &mut RetentionSweep,
        ) -> anyhow::Result<Option<EvictionSummary>> {
            let events = std::mem::take(&mut *self.during_step.lock().unwrap());
            if events.is_empty() {
                return ProjectionSink::prune_terminal_step(&*self.store, max_keep, sweep);
            }
            // The worker archives so few only once no batch waits.
            self.store.set_projection_behind(true);
            self.export_at(None, &events.iter().collect::<Vec<_>>())?;
            let stepped = ProjectionSink::prune_terminal_step(&*self.store, max_keep, sweep);
            self.archive();
            stepped
        }
    }

    /// Reviews of #4495: a sweep that kept unarchived instances is repeated
    /// whenever their archiving ends after the step that kept them looked, also
    /// if it is over before the gate looks again. A sweep during which nothing
    /// was archived is not repeated: it would find the same.
    #[test]
    fn a_sweep_is_repeated_whenever_the_archiving_it_missed_ends() {
        for archiving in [
            Archiving::BetweenCalls,
            Archiving::WithinStep,
            Archiving::AfterSweep,
            Archiving::Never,
        ] {
            let dir = std::env::temp_dir().join(format!(
                "nanobpm-4495-missed-{}-{archiving:?}",
                std::process::id(),
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let store = Arc::new(
                nano_server_storage::readstore::ReadStore::open(Some(
                    &dir.join("read-model.sqlite"),
                ))
                .unwrap(),
            );
            let worker = store.start_capture_worker(Box::new(|_| {})).unwrap();
            assert!(worker.is_some());
            let events: Vec<Event> = (1..=3)
                .flat_map(|instance_key| {
                    [
                        Event::ProcessInstanceCreated {
                            instance_key,
                            process_id: "p".to_string(),
                            variables: std::collections::BTreeMap::new(),
                            created_at: 1,
                            tags: Vec::new(),
                            business_id: None,
                            process_definition_key: 1,
                            version: 1,
                            parent_process_instance_key: None,
                            parent_element_instance_key: None,
                        },
                        Event::ProcessInstanceCompleted { instance_key },
                    ]
                })
                .collect();
            let sink = ArchivingStore {
                store: Arc::clone(&store),
                during_step: Mutex::default(),
            };
            sink.archive();
            if archiving == Archiving::WithinStep {
                *sink.during_step.lock().unwrap() = events;
            } else {
                store.set_projection_behind(true);
                sink.export_at(None, &events.iter().collect::<Vec<_>>())
                    .unwrap();
            }
            if archiving == Archiving::Never {
                sink.archive();
                rusqlite::Connection::open(store.terminal_archive().unwrap())
                    .unwrap()
                    .execute("DELETE FROM process_instances", [])
                    .unwrap();
            }
            let mut gate = ExportingGate::new(&sink);
            let (_tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
            let mut sweep = Some(RetentionSweep::new(100));
            // One step, then the sweep pauses for the carried batch.
            gate.pace_prune(&rx, &sink, true, 1, &mut sweep);
            assert!(sweep.as_ref().is_some_and(RetentionSweep::kept_uncaptured));
            if archiving == Archiving::BetweenCalls {
                sink.archive();
            }
            gate.pace_prune(&rx, &sink, false, 1, &mut sweep);
            assert!(sweep.is_none());
            assert_eq!(store.instance_count(), 3, "{archiving:?}: kept");
            let repeats = archiving != Archiving::Never;
            assert_eq!(gate.sweep_again, repeats, "{archiving:?}");
            if repeats {
                // The idle gate lets the worker archive what is left.
                store.set_projection_behind(false);
                assert_eq!(gate.recv(&rx, &sink).map(label).as_deref(), Some("sweep"));
                let mut sweep = Some(RetentionSweep::new(100));
                gate.pace_prune(&rx, &sink, false, 1, &mut sweep);
                assert_eq!(store.instance_count(), 1, "{archiving:?}");
                assert!(!gate.sweep_again, "{archiving:?}: nothing was kept");
            }
            drop(worker);
            drop(sink);
            drop(store);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A sink whose phase read fails `failures` times before returning `phase`.
    struct FlakyRead {
        failures: Mutex<u32>,
        phase: ExportingPhase,
    }

    impl ProjectionSink for FlakyRead {
        fn export_at(
            &self,
            _base: Option<u64>,
            _events: &[&Event],
        ) -> anyhow::Result<ExportOutcome> {
            Ok(ExportOutcome {
                terminal_keys: Vec::new(),
                inflight_delta: 0,
            })
        }
        fn exporting_state(&self) -> anyhow::Result<(ExportingPhase, Option<u64>)> {
            let mut left = self.failures.lock().unwrap_or_else(|e| e.into_inner());
            if *left > 0 {
                *left -= 1;
                anyhow::bail!("transient read failure");
            }
            Ok((self.phase, None))
        }
    }

    /// Review of #3276: a failed startup read must not freeze a guessed
    /// phase into the gate. An exporting shard whose first reads fail still
    /// starts exporting (no phase event would ever lift a synthetic pause),
    /// and a paused one still starts paused.
    #[test]
    fn new_retries_a_failed_phase_read_instead_of_guessing() {
        for phase in [ExportingPhase::Exporting, ExportingPhase::Paused] {
            let sink = FlakyRead {
                failures: Mutex::new(3),
                phase,
            };
            let mut gate = ExportingGate::new(&sink);
            assert_eq!(
                gate.is_paused(),
                phase == ExportingPhase::Paused,
                "{phase:?}"
            );
            gate.intake(plain(1), &sink);
            let expect: Vec<String> = if phase == ExportingPhase::Paused {
                vec![]
            } else {
                vec!["e1".into()]
            };
            assert_eq!(drain(&mut gate), expect, "{phase:?}");
        }
    }

    fn paused_rev(revision: u64) -> ExportBatch {
        ExportBatch::events(
            Arc::new(vec![Event::ExportingPhaseSet {
                phase: ExportingPhase::Paused,
                revision,
            }]),
            0,
        )
    }

    /// Feeds `batches` through a closed channel and drives `recv` until it
    /// returns `None`, as the exporter loop does between exports.
    fn recv_all(
        gate: &mut ExportingGate,
        sink: &dyn ProjectionSink,
        batches: Vec<ExportBatch>,
    ) -> Vec<String> {
        let (tx, rx) = std::sync::mpsc::channel();
        for b in batches {
            tx.send(b).unwrap();
        }
        drop(tx);
        std::iter::from_fn(|| gate.recv(&rx, sink))
            .map(label)
            .collect()
    }

    /// #3448 (finding 3): a hard pause is acknowledged only once the pause
    /// batch itself (and so every export admitted before it) was delivered,
    /// never on intake while an earlier export may still be in flight.
    #[test]
    fn pause_is_acknowledged_only_after_prior_exports_were_delivered() {
        let sink = Recorder::default();
        let signals = Arc::new(ExportSignals::default());
        let mut gate = ExportingGate::with_signals(&sink, signals.clone());
        gate.intake(plain(1), &sink);
        gate.intake(paused_rev(7), &sink);
        assert_eq!(signals.paused_ack(), 0, "not acknowledged on intake");
        assert!(
            signals.held_suffix_pending(),
            "set as soon as the pause applies"
        );
        let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
        // `e1` popped: handed to the exporter, not delivered yet.
        assert_eq!(gate.recv(&rx, &sink).map(label).as_deref(), Some("e1"));
        assert_eq!(signals.paused_ack(), 0);
        assert_eq!(gate.recv(&rx, &sink).map(label).as_deref(), Some("Paused"));
        assert_eq!(signals.paused_ack(), 0);
        tx.send(plain(2)).unwrap();
        drop(tx);
        // The next `recv` runs between exports: e1 and the pause were delivered.
        assert!(gate.recv(&rx, &sink).is_none(), "e2 is held");
        assert_eq!(signals.paused_ack(), 7);
    }

    /// A sink delivering asynchronously: `undrained` batches are still in
    /// flight to its target.
    #[derive(Default)]
    struct Async {
        undrained: std::sync::atomic::AtomicBool,
    }

    impl ProjectionSink for Async {
        fn export_at(
            &self,
            _base: Option<u64>,
            _events: &[&Event],
        ) -> anyhow::Result<ExportOutcome> {
            Ok(ExportOutcome {
                terminal_keys: Vec::new(),
                inflight_delta: 0,
            })
        }
        fn export_drained(&self) -> bool {
            !self.undrained.load(std::sync::atomic::Ordering::Acquire)
        }
    }

    /// #3448 review: an asynchronous sink (remote HTTP) must report its
    /// in-flight deliveries drained before the pause is acknowledged, and the
    /// gate keeps polling while idle so the drain is noticed without a new
    /// batch arriving.
    #[test]
    fn pause_is_acknowledged_only_once_an_async_sink_drained() {
        let sink = Arc::new(Async::default());
        sink.undrained
            .store(true, std::sync::atomic::Ordering::Release);
        let signals = Arc::new(ExportSignals::default());
        let mut gate = ExportingGate::with_signals(sink.as_ref(), signals.clone());
        gate.intake(paused_rev(9), sink.as_ref());
        let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
        assert_eq!(
            gate.recv(&rx, sink.as_ref()).map(label).as_deref(),
            Some("Paused")
        );
        let drainer = {
            let sink = sink.clone();
            let signals = signals.clone();
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(100));
                assert_eq!(signals.paused_ack(), 0, "not acknowledged while undrained");
                sink.undrained
                    .store(false, std::sync::atomic::Ordering::Release);
                for _ in 0..500 {
                    if signals.paused_ack() == 9 {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                drop(tx);
            })
        };
        assert!(gate.recv(&rx, sink.as_ref()).is_none());
        drainer.join().expect("drainer thread");
        assert_eq!(signals.paused_ack(), 9);
    }

    /// #3448 review: the recovered pause revision is seeded after the boot
    /// tail, so a staged boot phase re-entering the pause (or a historical
    /// pause event with an older revision) cannot discard it.
    #[test]
    fn recovered_pause_revision_survives_the_boot_tail() {
        let sink = Recorder::default();
        let signals = Arc::new(ExportSignals::default());
        let mut gate = ExportingGate::with_signals(&sink, signals.clone());
        let tail = vec![Event::ExportingPhaseSet {
            phase: ExportingPhase::Paused,
            revision: 3,
        }];
        let _ = gate.boot_with_phases(tail, &[(1, ExportingPhase::Paused, 0)], &sink);
        gate.seed_pause_revision(11);
        assert!(recv_all(&mut gate, &sink, vec![]).is_empty());
        assert_eq!(signals.paused_ack(), 11);
    }

    /// #3448: the held-suffix signal stays set from the pause until the last
    /// held item the resume released was delivered.
    #[test]
    fn held_suffix_signal_clears_only_after_released_items_are_delivered() {
        let sink = Recorder::default();
        let signals = Arc::new(ExportSignals::default());
        let mut gate = ExportingGate::with_signals(&sink, signals.clone());
        assert_eq!(
            recv_all(&mut gate, &sink, vec![plain(1), paused_rev(1), plain(2)]),
            ["e1", "Paused"]
        );
        assert!(signals.held_suffix_pending());
        gate.intake(phase(ExportingPhase::Exporting), &sink);
        assert!(gate.held_suffix_pending());
        assert_eq!(gate.pop().map(label).as_deref(), Some("e2"));
        assert!(
            gate.held_suffix_pending(),
            "the resume batch is still undelivered"
        );
        assert_eq!(gate.pop().map(label).as_deref(), Some("Exporting"));
        assert!(!gate.held_suffix_pending());
        assert!(
            signals.held_suffix_pending(),
            "published only between exports"
        );
        assert!(recv_all(&mut gate, &sink, vec![]).is_empty());
        assert!(!signals.held_suffix_pending());
    }

    /// #3448 (findings 1 and 4): a boot tail split by a hard pause keeps the
    /// boot guard until the held boot segment is released and delivered.
    #[test]
    fn held_boot_segment_keeps_the_boot_guard_until_released() {
        let sink = Recorder::default();
        let signals = Arc::new(ExportSignals::default());
        let mut gate = ExportingGate::with_signals(&sink, signals.clone());
        let tail = vec![
            marker(1),
            Event::ExportingPhaseSet {
                phase: ExportingPhase::Paused,
                revision: 3,
            },
            marker(2),
        ];
        let now = gate.boot_with_phases(tail, &[], &sink);
        assert_eq!(now.len(), 2);
        assert!(gate.holds_boot());
        assert!(signals.held_suffix_pending());
        gate.intake(phase(ExportingPhase::Exporting), &sink);
        assert!(!gate.holds_boot(), "released to the ready queue");
        assert_eq!(recv_all(&mut gate, &sink, vec![]), ["boot1", "Exporting"]);
        assert!(!signals.held_suffix_pending());
    }

    fn drain(gate: &mut ExportingGate) -> Vec<String> {
        std::iter::from_fn(|| gate.pop()).map(label).collect()
    }

    #[test]
    fn hard_pause_holds_everything_after_it_until_resume_in_order() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        gate.intake(plain(1), &sink);
        gate.intake(phase(ExportingPhase::Paused), &sink);
        gate.intake(plain(2), &sink);
        gate.intake(plain(3), &sink);
        assert_eq!(drain(&mut gate), ["e1", "Paused"]);
        assert!(gate.is_paused());
        gate.intake(phase(ExportingPhase::Exporting), &sink);
        gate.intake(plain(4), &sink);
        assert_eq!(drain(&mut gate), ["e2", "e3", "Exporting", "e4"]);
        assert_eq!(
            *sink.phases.lock().unwrap_or_else(|e| e.into_inner()),
            [ExportingPhase::Paused, ExportingPhase::Exporting]
        );
    }

    #[test]
    fn hard_pause_tracks_held_bytes_and_resume_releases_them() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        gate.intake(ExportBatch::events(Arc::new(vec![marker(1)]), 100), &sink);
        assert_eq!(gate.held_bytes(), 0);
        gate.intake(phase(ExportingPhase::Paused), &sink);
        // The queue charge is ignored: a zero charge (Journal::persist, the
        // non-shared Raft path) still counts the payload, and a huge charge
        // does not inflate it.
        gate.intake(ExportBatch::events(Arc::new(vec![marker(2)]), 0), &sink);
        gate.intake(
            ExportBatch::events(Arc::new(vec![marker(3)]), u32::MAX),
            &sink,
        );
        let expected = events_bytes(&[marker(2)]) + events_bytes(&[marker(3)]);
        assert!(expected > 0);
        assert_eq!(gate.held_bytes(), expected);
        gate.intake(phase(ExportingPhase::Exporting), &sink);
        assert_eq!(gate.held_bytes(), 0);
        assert_eq!(gate.next_held_log, HELD_LOG_FLOOR);
    }

    #[test]
    fn held_boot_tail_counts_toward_held_bytes_and_warning_threshold() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        let mut tail = vec![Event::ExportingPhaseSet {
            phase: ExportingPhase::Paused,
            revision: 0,
        }];
        let per = events_bytes(&[marker(0)]);
        let n = HELD_LOG_FLOOR / per + 1;
        tail.extend((0..n).map(marker));
        let now = gate.boot(tail, &sink);
        assert_eq!(now.len(), 1);
        assert!(gate.held_bytes() >= HELD_LOG_FLOOR);
        assert!(gate.next_held_log > gate.held_bytes());
        gate.intake(phase(ExportingPhase::Exporting), &sink);
        assert_eq!(gate.held_bytes(), 0);
        assert_eq!(gate.next_held_log, HELD_LOG_FLOOR);
    }

    #[test]
    fn boot_resume_releases_boot_held_bytes() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        let now = gate.boot(
            vec![
                Event::ExportingPhaseSet {
                    phase: ExportingPhase::Paused,
                    revision: 0,
                },
                marker(1),
                Event::ExportingPhaseSet {
                    phase: ExportingPhase::Exporting,
                    revision: 0,
                },
            ],
            &sink,
        );
        assert_eq!(now.len(), 3);
        assert_eq!(gate.held_bytes(), 0);
    }

    #[test]
    fn soft_pause_keeps_exporting_and_records_the_hold() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        gate.intake(phase(ExportingPhase::SoftPaused), &sink);
        gate.intake(plain(1), &sink);
        assert_eq!(drain(&mut gate), ["SoftPaused", "e1"]);
        assert!(!gate.is_paused());
        assert_eq!(
            *sink.phases.lock().unwrap_or_else(|e| e.into_inner()),
            [ExportingPhase::SoftPaused]
        );
    }

    #[test]
    fn hard_pause_from_soft_pause_holds_and_resume_releases() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        gate.intake(phase(ExportingPhase::SoftPaused), &sink);
        gate.intake(phase(ExportingPhase::Paused), &sink);
        gate.intake(plain(1), &sink);
        assert_eq!(drain(&mut gate), ["SoftPaused", "Paused"]);
        gate.intake(phase(ExportingPhase::SoftPaused), &sink);
        assert_eq!(drain(&mut gate), ["e1", "SoftPaused"]);
    }

    fn adopted(p: ExportingPhase) -> ExportBatch {
        let state = nanobpmn_engine_core::State {
            exporting_phase: p,
            ..Default::default()
        };
        ExportBatch::snapshot_adopted(Arc::new(state), true, None)
    }

    /// #3430: a snapshot-adoption marker carries no events; the phase in its
    /// adopted state is a phase change like an `ExportingPhaseSet` event, so a
    /// follower that adopts a paused leader's snapshot pauses, and one that
    /// adopts a resumed leader's snapshot releases what it held.
    #[test]
    fn snapshot_adoption_applies_the_adopted_phase() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        gate.intake(adopted(ExportingPhase::Paused), &sink);
        assert!(gate.is_paused());
        gate.intake(plain(1), &sink);
        let first: Vec<String> = std::iter::from_fn(|| gate.pop())
            .map(|item| match item {
                GateItem::Batch(b) if b.adopted_state.is_some() => "adopt".to_string(),
                other => label(other),
            })
            .collect();
        assert_eq!(first, ["adopt"]);
        gate.intake(adopted(ExportingPhase::Exporting), &sink);
        assert!(!gate.is_paused());
        let released: Vec<String> = std::iter::from_fn(|| gate.pop())
            .map(|item| match item {
                GateItem::Batch(b) if b.adopted_state.is_some() => "adopt".to_string(),
                other => label(other),
            })
            .collect();
        assert_eq!(released, ["e1", "adopt"]);
        assert_eq!(
            *sink.phases.lock().unwrap_or_else(|e| e.into_inner()),
            [ExportingPhase::Paused, ExportingPhase::Exporting]
        );
    }

    #[test]
    fn boot_tail_without_phase_changes_is_returned_uncopied() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        let tail = vec![marker(1), marker(2)];
        let ptr = tail.as_ptr();
        let now = gate.boot(tail, &sink);
        assert_eq!(
            now.as_ptr(),
            ptr,
            "an unpaused, phase-free tail is not copied"
        );
        assert_eq!(now.len(), 2);
    }

    #[test]
    fn boot_tail_is_split_at_the_pause_and_released_first_on_resume() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        let now = gate.boot(
            vec![
                marker(1),
                Event::ExportingPhaseSet {
                    phase: ExportingPhase::Paused,
                    revision: 0,
                },
                marker(2),
            ],
            &sink,
        );
        assert_eq!(now.len(), 2, "events up to and including the pause");
        assert!(gate.is_paused());
        gate.intake(plain(3), &sink);
        assert!(drain(&mut gate).is_empty());
        gate.intake(phase(ExportingPhase::Exporting), &sink);
        assert_eq!(drain(&mut gate), ["boot1", "e3", "Exporting"]);
    }

    /// #3430 review: a pending adoption's phase applies at its fence inside
    /// the boot tail, overriding a differing pre-fence phase event for every
    /// event past the fence, in both directions.
    #[test]
    fn boot_phase_at_the_fence_overrides_a_differing_pre_fence_phase() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        let paused = Event::ExportingPhaseSet {
            phase: ExportingPhase::Paused,
            revision: 0,
        };
        let now = gate.boot_with_phases(
            vec![marker(1), paused, marker(2)],
            &[(2, ExportingPhase::Exporting, 0)],
            &sink,
        );
        assert_eq!(
            now.len(),
            3,
            "the adopted resume releases the pre-fence hold"
        );
        assert!(!gate.is_paused());

        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        let resumed = Event::ExportingPhaseSet {
            phase: ExportingPhase::Exporting,
            revision: 0,
        };
        let now = gate.boot_with_phases(
            vec![marker(1), resumed, marker(2)],
            &[(2, ExportingPhase::Paused, 0)],
            &sink,
        );
        assert_eq!(now.len(), 2, "events past the adopted pause are held");
        assert!(gate.is_paused());
        assert_eq!(
            *sink.phases.lock().unwrap_or_else(|e| e.into_inner()),
            [ExportingPhase::Exporting, ExportingPhase::Paused]
        );

        // A fence at (or past) the tail's end applies after the whole tail.
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        let now = gate.boot_with_phases(vec![marker(1)], &[(5, ExportingPhase::Paused, 0)], &sink);
        assert_eq!(now.len(), 1);
        assert!(gate.is_paused());
    }

    #[test]
    fn boot_tail_crossing_pause_and_resume_is_delivered_whole() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        let now = gate.boot(
            vec![
                Event::ExportingPhaseSet {
                    phase: ExportingPhase::Paused,
                    revision: 0,
                },
                marker(1),
                Event::ExportingPhaseSet {
                    phase: ExportingPhase::Exporting,
                    revision: 0,
                },
            ],
            &sink,
        );
        assert_eq!(now.len(), 3);
        assert!(!gate.is_paused());
    }

    #[test]
    fn try_recv_batch_stops_at_a_released_boot_segment() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        let _ = gate.boot(
            vec![
                Event::ExportingPhaseSet {
                    phase: ExportingPhase::Paused,
                    revision: 0,
                },
                marker(1),
            ],
            &sink,
        );
        let (tx, rx) = std::sync::mpsc::channel();
        tx.send(phase(ExportingPhase::Exporting)).ok();
        assert!(gate.try_recv_batch(&rx, &sink).is_none());
        assert!(matches!(gate.recv(&rx, &sink), Some(GateItem::Boot(_))));
        assert!(gate.try_recv_batch(&rx, &sink).is_some());
    }

    /// #2589, #4974: a reseed marker and a command that reaches the limit alone
    /// start the next batch, and a full batch leaves the rest in the queue.
    #[test]
    fn fill_batch_ends_at_a_marker_an_oversized_command_and_the_limit() {
        let sink = Recorder::default();
        let sized = |events: usize| ExportBatch::events(Arc::new(vec![marker(1); events]), 0);
        let limit = Limit::EXPORT.events;
        for (next, taken, carries, waiting) in [
            (plain(2), 3, false, false),
            (adopted(ExportingPhase::Exporting), 1, true, true),
            (sized(limit), 1, true, true),
            (sized(limit - 1), 2, false, true),
        ] {
            let mut gate = ExportingGate::new(&sink);
            let (tx, rx) = std::sync::mpsc::channel();
            tx.send(next).ok();
            tx.send(plain(3)).ok();
            let (batch, carried) = gate.fill_batch(plain(1), &rx, &sink);
            assert_eq!(batch.len(), taken);
            assert_eq!(carried.is_some(), carries);
            assert_eq!(gate.has_waiting(&rx, &sink), waiting);
        }
    }

    // ---- #3624: the held suffix is journal-backed ----

    /// #3624 review: the exporter loop merges `try_recv_batch` results into
    /// one export, so a journal run must end that merge — every chunk of a
    /// multi-chunk run is handed out by `recv` alone — and its queue charge
    /// is released only with the final chunk.
    #[test]
    fn journal_run_chunks_are_never_merged_and_charge_the_last_chunk() {
        let sink = Recorder::default();
        let (_reads, reader) = journal(6, 2);
        let mut gate = ExportingGate::new(&sink).with_reader(Some(reader));
        gate.intake(phase(ExportingPhase::Paused), &sink);
        gate.intake(positioned(1, 6, 60), &sink);
        let (tx, rx) = std::sync::mpsc::channel();
        tx.send(phase(ExportingPhase::Exporting)).ok();
        let mut sizes = Vec::new();
        let mut charges = Vec::new();
        while let Some(GateItem::Batch(first)) = gate.recv(&rx, &sink) {
            if first
                .events
                .iter()
                .all(|e| matches!(e, Event::ExportingPhaseSet { .. }))
            {
                continue;
            }
            if let Some(next) = gate.try_recv_batch(&rx, &sink) {
                assert!(
                    next.events
                        .iter()
                        .all(|e| matches!(e, Event::ExportingPhaseSet { .. })),
                    "a journal chunk must not be merged with the next"
                );
            }
            sizes.push(first.events.len());
            charges.push(first.bytes);
            if sizes.iter().sum::<usize>() == 6 {
                break;
            }
        }
        assert_eq!(sizes, vec![2, 2, 2]);
        assert_eq!(charges, vec![0, 0, 60]);
    }

    /// Resumes a pause that held one batch per entry of `commands` (events,
    /// encoded bytes), read back `chunk` events at a time, and returns each
    /// export's events, encoded bytes, position and queue charge, and the
    /// number of reads.
    #[allow(clippy::type_complexity, reason = "one row per export")]
    fn resumed(commands: &[(u64, u64)], chunk: usize) -> (Vec<(u64, Option<u64>, u64, u32)>, u64) {
        let sink = Recorder::default();
        let n = commands.iter().map(|c| c.0).sum();
        let (reads, reader) = journal(n, chunk);
        let mut gate = ExportingGate::new(&sink).with_reader(Some(reader));
        gate.intake(phase(ExportingPhase::Paused), &sink);
        let mut last = 0;
        for &(events, encoded) in commands {
            let mut batch = positioned(last + 1, last + events, 1);
            batch.encoded_bytes = Some(encoded);
            gate.intake(batch, &sink);
            last += events;
        }
        gate.intake(phase(ExportingPhase::Exporting), &sink);
        let (mut exports, mut next) = (Vec::new(), 1);
        while let Some(GateItem::Batch(b)) = gate.pop() {
            if phase_change(&b.events).is_some() {
                continue;
            }
            for e in b.events.iter() {
                assert_eq!(*e, marker(next));
                next += 1;
            }
            let events = b.events.len() as u64;
            exports.push((events, b.encoded_bytes, b.position.unwrap(), b.bytes));
        }
        assert_eq!(next, n + 1, "every event once");
        assert!(!gate.held_suffix_pending());
        let reads = *reads.lock().unwrap();
        (exports, reads)
    }

    /// #4974: a journal chunk can be a whole segment. It is read once and
    /// handed out in exports of limited size, in order, whatever the sink (the
    /// capture worker competes for the lock without the history split, #5095);
    /// its queue charge goes with the last one. The encoded size is handed on,
    /// so nothing serializes the events to measure them.
    #[test]
    fn a_long_journal_chunk_is_cut_for_every_sink() {
        let (exports, reads) = resumed(&[(5, 50); 1_601], usize::MAX);
        assert_eq!(
            exports,
            [
                (4_000, Some(40_000), 4_000, 0),
                (4_000, Some(40_000), 8_000, 0),
                (5, Some(50), 8_005, 1_601),
            ]
        );
        assert_eq!(reads, 1);
        // The byte limit cuts as well.
        let mib = 1024 * 1024;
        let (exports, _) = resumed(&[(1, mib); 5], usize::MAX);
        assert_eq!(exports, [(4, Some(4 * mib), 4, 0), (1, Some(mib), 5, 5)]);
    }

    /// The events read back do not say where a command ends, and the limit must
    /// not cut one: it is one atomic journal frame, or one Raft entry, whose
    /// last record dates its events (#4603). An oversized one is an export of
    /// its own.
    #[test]
    fn a_journal_chunk_is_never_cut_inside_a_command() {
        let sizes = |commands: &[(u64, u64)], chunk| -> Vec<u64> {
            let (exports, _) = resumed(commands, chunk);
            exports.iter().map(|e| e.0).collect()
        };
        assert_eq!(sizes(&[(5_000, 1)], usize::MAX), [5_000]);
        assert_eq!(
            sizes(&[(10, 1), (5_000, 1), (10, 1)], usize::MAX),
            [10, 5_000, 10]
        );
        assert_eq!(
            sizes(&[(3_000, 1), (3_000, 1), (10, 1)], usize::MAX),
            [6_000, 10]
        );
    }

    /// A chunk ends with its journal segment, which may be inside an export but
    /// never inside a command. The parts do not claim the size of the whole.
    #[test]
    fn a_segment_end_inside_an_export_ends_it_early() {
        let (exports, reads) = resumed(&[(2, 7), (2, 7), (2, 7)], 4);
        assert_eq!(exports, [(4, None, 4, 0), (2, None, 6, 3)]);
        assert_eq!(reads, 2);
    }

    /// A long pause keeps one entry per export, not one per command.
    #[test]
    fn a_long_pause_holds_one_entry_per_export() {
        let sink = Recorder::default();
        let (_, reader) = journal(9_000, usize::MAX);
        let mut gate = ExportingGate::new(&sink).with_reader(Some(reader));
        gate.intake(phase(ExportingPhase::Paused), &sink);
        for n in 1..=9_000 {
            gate.intake(positioned(n, n, 1), &sink);
        }
        let Some(Held::Journal(run)) = gate.held.front() else {
            panic!("held as a journal run");
        };
        assert_eq!((gate.held.len(), run.exports.len()), (1, 3));
    }

    /// #4603: the last record of a Raft entry dates its events, so a phase
    /// change inside an entry must not separate them from it.
    #[test]
    fn a_boot_tail_phase_change_never_splits_a_raft_entry() {
        let end = |index| Event::RaftEntryApplied {
            index,
            raft_state: String::new(),
            start_dispatch_rr: 0,
            at_ms: 1_000 * index,
        };
        let phase = |phase, revision| Event::ExportingPhaseSet { phase, revision };
        let first = vec![
            marker(1),
            phase(ExportingPhase::Paused, 1),
            marker(2),
            end(1),
        ];
        let second = vec![marker(3), end(2)];
        let third = vec![phase(ExportingPhase::Exporting, 2), marker(4), end(3)];
        let sink = Recorder::default();
        let tail = [first.clone(), second.clone()].concat();
        let mut gate = ExportingGate::new(&sink);
        assert_eq!(gate.boot(tail.clone(), &sink), first);
        assert_eq!(gate.held_boot, second);
        let tail = [tail, third].concat();
        let mut gate = ExportingGate::new(&sink);
        assert_eq!(gate.boot(tail.clone(), &sink), tail);
        assert!(gate.held_boot.is_empty());
    }

    /// A journal of `n` events `e1..=en` (position `i` holds `e{i+1}`) and a
    /// reader over it that returns at most `chunk` events per call.
    fn journal(n: u64, chunk: usize) -> (Arc<Mutex<u64>>, ChunkReader) {
        let reads = Arc::new(Mutex::new(0u64));
        let counter = reads.clone();
        let reader: ChunkReader = Arc::new(move |from: u64, to: u64| {
            *counter.lock().unwrap_or_else(|e| e.into_inner()) += 1;
            if to > n || from >= to {
                return Err(std::io::Error::other("out of range"));
            }
            Ok((from..to).take(chunk).map(|i| marker(i + 1)).collect())
        });
        (reads, reader)
    }

    /// A plain batch of `e{first}..=e{last}` stamped with its journal end
    /// position (`last`) and a queue charge of `bytes`.
    fn positioned(first: u64, last: u64, bytes: u32) -> ExportBatch {
        let mut b = ExportBatch::events(Arc::new((first..=last).map(marker).collect()), bytes);
        b.position = Some(last);
        b
    }

    fn fence() -> (ExportBatch, tokio::sync::oneshot::Receiver<()>) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut b = ExportBatch::events(Arc::new(Vec::new()), 0);
        b.fence = Some(tx);
        (b, rx)
    }

    /// Every popped item as its event labels (`fence` for a fence marker,
    /// `adopted` for an adoption marker), plus the total queue charge.
    fn drain_events(gate: &mut ExportingGate) -> (Vec<String>, u64) {
        let mut out = Vec::new();
        let mut bytes = 0u64;
        while let Some(item) = gate.pop() {
            let GateItem::Batch(b) = item else {
                out.push("boot".into());
                continue;
            };
            bytes += u64::from(b.bytes);
            if b.fence.is_some() {
                out.push("fence".into());
            }
            if b.adopted_state.is_some() {
                out.push("adopted".into());
            }
            for e in b.events.iter() {
                out.push(match e {
                    Event::ExportingPhaseSet { phase, .. } => format!("{phase:?}"),
                    Event::JobLockExpired { job_key, .. } => format!("e{job_key}"),
                    _ => "?".into(),
                });
            }
        }
        (out, bytes)
    }

    fn strings(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| (*s).to_string()).collect()
    }

    /// RED for #3624: a hard pause keeps only position ranges for plain
    /// event batches the journal can re-read, so the held bytes stay at zero
    /// however long the pause runs, and a resume re-reads them in order —
    /// interleaved with the control markers held in memory around them.
    #[test]
    fn hard_pause_holds_positioned_batches_as_journal_ranges() {
        let sink = Recorder::default();
        let (reads, reader) = journal(8, 2);
        let mut gate = ExportingGate::new(&sink).with_reader(Some(reader));
        gate.intake(positioned(1, 1, 10), &sink);
        gate.intake(phase(ExportingPhase::Paused), &sink);
        gate.intake(positioned(2, 2, 10), &sink);
        gate.intake(positioned(3, 5, 30), &sink);
        let (f, mut fence_rx) = fence();
        gate.intake(f, &sink);
        gate.intake(positioned(6, 7, 20), &sink);
        assert_eq!(gate.held_bytes(), 0, "nothing held in memory");
        assert_eq!(gate.held.len(), 3, "two journal runs around the fence");
        assert_eq!(drain_events(&mut gate).0, strings(&["e1", "Paused"]));
        assert!(gate.held_suffix_pending());

        gate.intake(phase(ExportingPhase::Exporting), &sink);
        gate.intake(positioned(8, 8, 10), &sink);
        let (order, bytes) = drain_events(&mut gate);
        assert_eq!(
            order,
            strings(&[
                "e2",
                "e3",
                "e4",
                "e5",
                "fence",
                "e6",
                "e7",
                "Exporting",
                "e8"
            ])
        );
        assert_eq!(bytes, 70, "the dropped batches' queue charge is released");
        assert!(*reads.lock().unwrap_or_else(|e| e.into_inner()) >= 3);
        assert!(!gate.held_suffix_pending());
        assert!(
            fence_rx.try_recv().is_err(),
            "the fence is still owned by the exporter"
        );
    }

    /// Without a reader (in-memory / legacy journals) and for batches with
    /// no position, the held suffix stays in memory as before.
    #[test]
    fn unpositioned_or_readerless_batches_stay_in_memory() {
        let sink = Recorder::default();
        let mut gate = ExportingGate::new(&sink);
        gate.intake(phase(ExportingPhase::Paused), &sink);
        gate.intake(positioned(1, 1, 0), &sink);
        assert!(gate.held_bytes() > 0);

        let (_, reader) = journal(4, 4);
        let mut gate = ExportingGate::new(&sink).with_reader(Some(reader));
        gate.intake(phase(ExportingPhase::Paused), &sink);
        gate.intake(plain(1), &sink);
        assert!(gate.held_bytes() > 0);
        gate.intake(phase(ExportingPhase::Exporting), &sink);
        assert_eq!(gate.held_bytes(), 0);
    }

    /// A snapshot adoption held in a pause re-bases the shard: every batch
    /// after it in that pause is held in memory, and the next pause is
    /// journal-backed again.
    #[test]
    fn adoption_inside_a_pause_keeps_the_rest_of_it_in_memory() {
        let sink = Recorder::default();
        let (_, reader) = journal(8, 8);
        let mut gate = ExportingGate::new(&sink).with_reader(Some(reader));
        gate.intake(phase(ExportingPhase::Paused), &sink);
        gate.intake(positioned(1, 2, 0), &sink);
        assert_eq!(gate.held_bytes(), 0);
        gate.intake(adopted(ExportingPhase::Paused), &sink);
        gate.intake(positioned(3, 3, 0), &sink);
        assert!(gate.held_bytes() > 0, "held in memory after the adoption");
        gate.intake(phase(ExportingPhase::Exporting), &sink);
        assert_eq!(
            drain_events(&mut gate).0,
            strings(&["Paused", "e1", "e2", "adopted", "e3", "Exporting"])
        );
        gate.intake(phase(ExportingPhase::Paused), &sink);
        gate.intake(positioned(4, 4, 0), &sink);
        assert_eq!(gate.held_bytes(), 0, "journal-backed again");
    }
}
