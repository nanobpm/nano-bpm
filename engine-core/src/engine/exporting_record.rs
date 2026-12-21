//! The exporter's durable exporting-phase record (#3971), as pure decision
//! kernels.
//!
//! A shard's watermark keeper persists the exporting phase it last entered,
//! the compaction hold that came with it and (since #3971) the request
//! revision that phase was set by. Phase changes reach it from several
//! sources: live `ExportingPhaseSet` events, a replayed boot tail, a pending
//! snapshot-adoption marker restored at boot, and a reprojection from engine
//! state. On a restart those sources can arrive OUT of log order: an older
//! pending `Exporting` adoption marker, or an older `Exporting` event replayed
//! from the unacknowledged tail, reaches the store after a newer pause was
//! already recorded. Applying it would lift the hold, and the replayed pause
//! would then reinstall the hold at the (meanwhile advanced) acknowledged
//! position, letting compaction pass the original pause boundary without any
//! resume. [`record_phase`] rejects such a stale record by its revision.
//!
//! [`finish_reseeds`] decides the boot half of a pending adoption reconcile
//! (#3971 item 1): a local tail handed to the exporting-phase gate (a hard
//! pause, or a tail that crosses a phase change) has not been projected yet,
//! so reconciling the full recovered engine state before it would leak
//! post-fence changes into the projection behind the pause's back. The
//! reconcile and the marker cleanup are deferred to a later boot instead.
//!
//! Dependency-free and in the subset Aeneas extracts (see AGENTS.md, "Write
//! Provable Code").

use super::exporting_phase::{next_hold, ExportingPhase};

/// The exporting state a watermark keeper last recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordedPhase {
    /// The phase last entered.
    pub phase: ExportingPhase,
    /// The request revision that set it (0: legacy / never recorded).
    pub revision: u64,
    /// The compaction hold, `None` while exporting.
    pub hold: Option<u64>,
}

impl RecordedPhase {
    /// The state of a keeper that never recorded a phase.
    pub const INITIAL: RecordedPhase = RecordedPhase {
        phase: ExportingPhase::Exporting,
        revision: 0,
        hold: None,
    };
}

/// What recording a phase change does to the durable record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhaseRecord {
    /// Write this record.
    Apply(RecordedPhase),
    /// The change is older than the recorded one: keep the record as is.
    Stale,
}

/// Records entering `phase`, set by request `revision`, over `recorded`, with
/// the acknowledged `exported` position (#3971).
///
/// The ordering mirrors the engine's own request fence
/// ([`super::exporting_phase::applies`]): an older revision is stale; an equal
/// nonzero revision names the same request, so it re-applies only with the
/// same phase (a replay, which keeps an existing hold) and is otherwise stale;
/// the legacy revision 0 keeps the pre-#3971 last-writer-wins behaviour. An
/// applied record takes the hold [`next_hold`] computes.
///
/// A legacy record (revision 0, e.g. a pause written before #3971 recorded
/// revisions) cannot be ordered against a revisioned change: an older
/// revisioned `Exporting` adoption marker restored at boot looks newer. So a
/// revisioned change over a legacy record keeps any legacy hold (fail closed:
/// compaction stays at the original pause boundary); the next ordered resume,
/// over the now revisioned record, lifts it. An equal nonzero revision is a
/// replay of the request already recorded, so it keeps the recorded hold
/// verbatim: restoring the same `Exporting` marker twice must not lift a
/// carried legacy hold on the second restore. An `Exporting` record that
/// still holds can only be carrying such a legacy hold, whose ordering is
/// still unknown, so a further revisioned change keeps it too (distinct
/// stale resumes must not lift it either); only an ordered resume after a
/// recorded revisioned pause lifts it.
pub fn record_phase(
    recorded: RecordedPhase,
    phase: ExportingPhase,
    revision: u64,
    exported: u64,
) -> PhaseRecord {
    let fresh = if revision > recorded.revision {
        true
    } else if revision < recorded.revision {
        false
    } else {
        revision == 0 || phase == recorded.phase
    };
    if !fresh {
        return PhaseRecord::Stale;
    }
    PhaseRecord::Apply(RecordedPhase {
        phase,
        revision,
        hold: if (revision > 0 && revision == recorded.revision)
            || (revision > 0
                && (recorded.revision == 0 || recorded.phase == ExportingPhase::Exporting)
                && recorded.hold.is_some())
        {
            recorded.hold
        } else {
            next_hold(phase, recorded.hold, exported)
        },
    })
}

/// Reconstructs the revision of a legacy recorded pause from the recovered
/// engine state at boot (#3971), before the tail replays or any adoption
/// marker is restored.
///
/// A store written before #3971 recorded its pause without a revision, so a
/// replayed older pause/resume cycle (`SoftPaused/1, Exporting/2,
/// SoftPaused/3` over a revision-0 `SoftPaused` hold) cannot be ordered
/// against it from the change stream alone. The recovered engine state holds
/// the phase and request revision of the newest change in the journal: when
/// the recorded phase is a pause, that pause is ordered no later than the
/// engine's change. The same pause kind adopts
/// `engine_revision`. A differing pause kind (e.g. a recorded `SoftPaused`
/// under an engine `Paused/4`) must not leave it unordered (review
/// r5000937426), but must not start the gate in the engine's phase either
/// (review r5001294826): that change is still ahead in the tail, so the
/// record keeps its phase and adopts `engine_revision - 1`. The same holds for
/// an engine already back at `Exporting` (review r5002704875: a resume
/// committed before the upgrade but not yet exported): the resume is still
/// ahead in the tail, and ordering the record just below it lets that known
/// resume release the hold instead of pinning compaction. The hold is kept.
/// Every replayed change is then ordered against it, and older ones are
/// rejected as stale, so the original hold survives. Adopting a revision that
/// is newer than the record's true one only keeps the hold lower than it
/// could be (fail closed). Any other record is returned unchanged.
pub fn adopt_engine_revision(
    recorded: RecordedPhase,
    engine_phase: ExportingPhase,
    engine_revision: u64,
) -> RecordedPhase {
    if recorded.revision == 0 && engine_revision > 0 && recorded.phase != ExportingPhase::Exporting
    {
        if engine_phase == recorded.phase {
            RecordedPhase {
                phase: engine_phase,
                revision: engine_revision,
                hold: recorded.hold,
            }
        } else {
            // A differing pause kind (review r5001294826) or an engine that
            // already resumed (review r5002704875): the engine's
            // newest change was never taken in, so it is still ahead in the
            // tail and the recorded legacy pause is strictly older. Keep the
            // recorded phase (the gate starts in it, and the engine's pause
            // takes effect at its own event) and order the record just
            // below the engine's change, so that change still applies.
            RecordedPhase {
                phase: recorded.phase,
                revision: engine_revision.saturating_sub(1),
                hold: recorded.hold,
            }
        }
    } else {
        recorded
    }
}

/// Where boot catch-up sent a shard's unexported tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinishRoute {
    /// Projected locally (`sqlite` / `tee` exporter modes).
    Local,
    /// Re-shipped to a remote sink; the local shard is only the watermark.
    Redeliver,
}

/// The boot half of pending snapshot-adoption reconciles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReseedFinish {
    /// No marker is pending.
    Nothing,
    /// Keep every marker: the newest adoption was never checkpointed as the
    /// recovery base (#2589), so the recovered state is older than it.
    DeferUnbased,
    /// Keep every marker: the local tail was handed to the exporting-phase
    /// gate and is not projected yet (#3971), so the recovered state is ahead
    /// of the projection.
    DeferGatedTail,
    /// Reconcile the recovered state, then clear every marker.
    ReconcileAndClear,
    /// No recovered state to reconcile: clear every marker.
    Clear,
    /// Remote route: clear only the markers the watermark has reached.
    ClearAcked,
}

/// Decides the boot half of pending adoption reconciles (#2589, #3971) from
/// whether any marker is `pending`, the tail `route`, whether the newest
/// marker is checkpointed as the recovery base (`newest_based`), whether the
/// local tail was handed to the exporting-phase gate (`tail_gated`) and
/// whether a recovered engine state is available (`has_state`).
pub fn finish_reseeds(
    pending: bool,
    route: FinishRoute,
    newest_based: bool,
    tail_gated: bool,
    has_state: bool,
) -> ReseedFinish {
    if !pending {
        return ReseedFinish::Nothing;
    }
    match route {
        FinishRoute::Redeliver => ReseedFinish::ClearAcked,
        FinishRoute::Local => {
            if !newest_based {
                ReseedFinish::DeferUnbased
            } else if tail_gated {
                ReseedFinish::DeferGatedTail
            } else if has_state {
                ReseedFinish::ReconcileAndClear
            } else {
                ReseedFinish::Clear
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
