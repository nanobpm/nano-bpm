//! The partition exporting phase (#3276): Zeebe's `pauseExporting` /
//! `resumeExporting` semantics, as a pure kernel.
//!
//! The phase is replicated engine state: a [`crate::Command::SetExportingPhase`]
//! goes through every partition's own log, so every replica of a partition
//! changes phase at the same log index, and a snapshot or journal replay
//! restores it. The host reads it to decide, per partition:
//!
//! - whether the exporters run (`Paused` stops them: nothing is exported);
//! - whether exported positions are acknowledged (`Paused` and `SoftPaused`
//!   hold the compaction watermark at the position reached when the pause
//!   took effect, so no log is compacted past it);
//! - the aggregated `GET /v2/exporting` status across partitions.
//!
//! This module is the *decision* half. Dependency-free and in the subset
//! Aeneas extracts (see AGENTS.md, "Write Provable Code").

/// The exporting phase of one partition (Zeebe `ExportingState` phases).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ExportingPhase {
    /// Exporters run and acknowledge their position (the default).
    #[default]
    Exporting,
    /// Hard pause: exporters stop; the position is held, so the log is not
    /// compacted past it.
    Paused,
    /// Soft pause: exporters keep running but do not acknowledge their
    /// position, so the log is not compacted past it.
    SoftPaused,
}

/// The exporting status aggregated over partitions (`ExportingStatusCode`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregatedExportingPhase {
    /// Every partition is exporting (also the answer over no partition).
    Exporting,
    /// Every partition is hard-paused.
    Paused,
    /// Every partition is soft-paused.
    SoftPaused,
    /// Partitions report different phases (a pause or resume in flight).
    Mixed,
}

impl ExportingPhase {
    /// Whether exporters run in this phase.
    pub fn exports(self) -> bool {
        !matches!(self, ExportingPhase::Paused)
    }

    /// Whether exported positions are acknowledged (advance the compaction
    /// watermark) in this phase.
    pub fn acknowledges(self) -> bool {
        matches!(self, ExportingPhase::Exporting)
    }
}

/// `true` iff applying `requested` over `current` changes the phase, i.e.
/// emits [`crate::Event::ExportingPhaseSet`]. Re-applying the current phase
/// is an idempotent no-op, so a re-proposal after a lost ack is harmless.
pub fn phase_changes(current: ExportingPhase, requested: ExportingPhase) -> bool {
    current != requested
}

/// `true` iff a `SetExportingPhase { phase: requested, revision }` applied over
/// a partition at `(current, current_revision)` emits
/// [`crate::Event::ExportingPhaseSet`] (#3427).
///
/// Every pause/resume request carries a revision, monotonic across gateways,
/// and a partition remembers the revision it last applied. A request OLDER
/// than that is stale: a newer request already reached this partition, so it
/// is ignored and cannot overwrite the newer phase (two concurrent fan-outs
/// would otherwise leave the cluster `Mixed`). A NEWER request is always
/// recorded, even when the phase is unchanged, so its revision fences any
/// older request still in flight. An EQUAL nonzero revision is immutable: a
/// stamp names exactly one request, so an opposing phase at the same stamp
/// (a stamp reused after a gateway restart with clock rollback) is ignored and
/// the partition reports its floor instead (#3427 review). Only the legacy,
/// revision-less revision 0 keeps applying when the phase changes.
pub fn applies(
    current: ExportingPhase,
    current_revision: u64,
    requested: ExportingPhase,
    revision: u64,
) -> bool {
    if revision < current_revision {
        false
    } else if revision > current_revision {
        true
    } else if revision == 0 {
        phase_changes(current, requested)
    } else {
        false
    }
}

/// Aggregate the phases of every partition: a single phase only when every
/// partition reports it, else `Mixed`.
pub fn aggregate(phases: &[ExportingPhase]) -> AggregatedExportingPhase {
    let mut i = 0;
    let mut first = ExportingPhase::Exporting;
    while i < phases.len() {
        let phase = phases[i];
        if i == 0 {
            first = phase;
        } else if phase != first {
            return AggregatedExportingPhase::Mixed;
        }
        i += 1;
    }
    match first {
        ExportingPhase::Exporting => AggregatedExportingPhase::Exporting,
        ExportingPhase::Paused => AggregatedExportingPhase::Paused,
        ExportingPhase::SoftPaused => AggregatedExportingPhase::SoftPaused,
    }
}

/// The compaction watermark a partition may use: its acknowledged exported
/// position, capped by the hold recorded when a pause took effect. `hold` is
/// `None` while exporting; a paused partition's watermark never exceeds its
/// hold, so a compaction racing the pause can only ever compact up to the
/// position that was already acknowledged when the pause applied.
pub fn compaction_watermark(exported: u64, hold: Option<u64>) -> u64 {
    match hold {
        Some(h) if h < exported => h,
        _ => exported,
    }
}

/// The compaction hold to record when an exporter enters `phase` (#3276),
/// given the hold it holds now and its acknowledged `exported` position:
/// exporting lifts the hold; a pause keeps an existing hold (a soft pause
/// turning hard, or the reverse, must not move it forward) and otherwise holds
/// at `exported`, the position acknowledged when the pause took effect.
pub fn next_hold(phase: ExportingPhase, current: Option<u64>, exported: u64) -> Option<u64> {
    match phase {
        ExportingPhase::Exporting => None,
        ExportingPhase::Paused | ExportingPhase::SoftPaused => match current {
            Some(h) => Some(h),
            None => Some(exported),
        },
    }
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
