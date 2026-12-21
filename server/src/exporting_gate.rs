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
//! Held batches are kept in memory and grow with the pause's duration (timer
//! work keeps committing while paused). Hard pause is an explicit operator
//! action; the held bytes are published as `nanobpm_exporting_paused_held_bytes`
//! and logged each time they double past [`HELD_LOG_FLOOR`]. Keeping the held
//! suffix journal-backed instead is tracked in #3624; see
//! `docs/exporting-pause.md`.
//!
//! The boot tail (events above the watermark at startup) passes through the same
//! rules: [`ExportingGate::boot`] splits it at phase events, returns the part
//! that may be redelivered now and keeps the rest held for release on resume.

use std::collections::VecDeque;

use nano_server_storage::journal::ExportBatch;
use nano_server_storage::readstore::ProjectionSink;
use nanobpmn_engine_core::{Event, ExportingPhase};

/// The last exporting-phase change carried by `events`, if any.
pub(crate) fn phase_change(events: &[Event]) -> Option<ExportingPhase> {
    events.iter().rev().find_map(|e| match e {
        Event::ExportingPhaseSet { phase, .. } => Some(*phase),
        _ => None,
    })
}

/// The exporting-phase change `batch` carries, if any (#3430): the last
/// phase event in its events or, for a snapshot-adoption marker (which carries
/// no events), the phase in the adopted engine state. A follower that adopts a
/// leader's snapshot skips the log entries that set the phase, so the adopted
/// state is the only place it can learn of a pause or resume; missing it would
/// hold a paused shard forever, or keep exporting past a pause.
pub(crate) fn batch_phase_change(batch: &ExportBatch) -> Option<ExportingPhase> {
    phase_change(&batch.events).or_else(|| batch.adopted_state.as_ref().map(|s| s.exporting_phase))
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

/// What the gate hands the exporter loop next.
pub(crate) enum GateItem {
    /// A held boot-tail segment released by a resume: redeliver it exactly
    /// like the boot tail.
    Boot(Vec<Event>),
    /// A live batch to export.
    Batch(ExportBatch),
}

pub(crate) struct ExportingGate {
    paused: bool,
    /// Boot-tail events held by a hard pause (released first on resume).
    held_boot: Vec<Event>,
    /// Live batches held by a hard pause, in channel order.
    held: VecDeque<ExportBatch>,
    /// Encoded bytes of `held_boot` and `held` (published to the held-bytes
    /// gauge), measured by [`events_bytes`].
    held_bytes: u64,
    /// The held-bytes level at which the next warning is logged.
    next_held_log: u64,
    /// Items released for export, in order.
    ready: VecDeque<GateItem>,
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
    pub(crate) fn new(sink: &dyn ProjectionSink) -> Self {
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
        Self {
            paused: phase == ExportingPhase::Paused,
            held_boot: Vec::new(),
            held: VecDeque::new(),
            held_bytes: 0,
            next_held_log: HELD_LOG_FLOOR,
            ready: VecDeque::new(),
        }
    }

    /// Whether a hard pause is holding batches.
    #[cfg(test)]
    pub(crate) fn is_paused(&self) -> bool {
        self.paused
    }

    fn record(sink: &dyn ProjectionSink, phase: ExportingPhase) {
        // Retried like an export: a lost hold record would let compaction
        // outrun a pause, and a lost lift would keep compaction held.
        let mut attempt = 0u64;
        while let Err(e) = sink.record_exporting_phase(phase) {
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
        phases: &[(usize, ExportingPhase)],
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
        for (i, event) in tail.into_iter().enumerate() {
            while let Some(&(at, phase)) = phases.get(next) {
                if at > i {
                    break;
                }
                self.boot_phase(phase, &mut now, sink);
                next += 1;
            }
            let change = match &event {
                Event::ExportingPhaseSet { phase, .. } => Some(*phase),
                _ => None,
            };
            if self.paused {
                let bytes = events_bytes(std::slice::from_ref(&event));
                self.held_boot.push(event);
                self.account_held(bytes);
            } else {
                now.push(event);
            }
            if let Some(phase) = change {
                self.boot_phase(phase, &mut now, sink);
            }
        }
        for &(_, phase) in phases.get(next..).unwrap_or(&[]) {
            self.boot_phase(phase, &mut now, sink);
        }
        now
    }

    /// One phase change while applying the boot tail.
    fn boot_phase(
        &mut self,
        phase: ExportingPhase,
        now: &mut Vec<Event>,
        sink: &dyn ProjectionSink,
    ) {
        Self::record(sink, phase);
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
        if self.paused {
            self.hold(batch);
        } else {
            self.ready.push_back(GateItem::Batch(batch));
        }
        let Some(phase) = change else {
            return;
        };
        Self::record(sink, phase);
        let paused = phase == ExportingPhase::Paused;
        if self.paused && !paused {
            if !self.held_boot.is_empty() {
                self.ready
                    .push_back(GateItem::Boot(std::mem::take(&mut self.held_boot)));
            }
            self.ready.extend(self.held.drain(..).map(GateItem::Batch));
            self.release_held_bytes();
        }
        self.paused = paused;
    }

    fn hold(&mut self, batch: ExportBatch) {
        let bytes = events_bytes(&batch.events);
        self.held.push_back(batch);
        self.account_held(bytes);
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

    /// The next released item, if one is ready.
    pub(crate) fn pop(&mut self) -> Option<GateItem> {
        self.ready.pop_front()
    }

    /// The next released item only when it is a live batch (the exporter
    /// merges consecutive batches; a released boot segment ends the merge).
    pub(crate) fn pop_batch(&mut self) -> Option<ExportBatch> {
        match self.ready.front() {
            Some(GateItem::Batch(_)) => match self.ready.pop_front() {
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
            if let Some(item) = self.pop() {
                return Some(item);
            }
            let batch = rx.recv().ok()?;
            self.intake(batch, sink);
        }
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
        fn export(&self, _events: &[&Event]) -> anyhow::Result<ExportOutcome> {
            Ok(ExportOutcome {
                terminal_keys: Vec::new(),
                inflight_delta: 0,
            })
        }
        fn record_exporting_phase(&self, phase: ExportingPhase) -> anyhow::Result<()> {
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
        }
    }

    /// A sink whose phase read fails `failures` times before returning `phase`.
    struct FlakyRead {
        failures: Mutex<u32>,
        phase: ExportingPhase,
    }

    impl ProjectionSink for FlakyRead {
        fn export(&self, _events: &[&Event]) -> anyhow::Result<ExportOutcome> {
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
        ExportBatch::snapshot_adopted(Arc::new(state), None)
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
            &[(2, ExportingPhase::Exporting)],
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
            &[(2, ExportingPhase::Paused)],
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
        let now = gate.boot_with_phases(vec![marker(1)], &[(5, ExportingPhase::Paused)], &sink);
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
}
