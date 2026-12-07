//! Staged publication of a deployment install unit (#2387) as a pure kernel.
//!
//! The reconciler seed can carry an interleaved install unit (several
//! deployments whose seed spans overlap) too large for one replicated
//! command. Publishing it batch by batch would let a create landing between
//! two commits observe a caller before its callee, or a process before the
//! rest of its deployment. Instead the unit's batches are STAGED (journaled,
//! but invisible to resolution) and the whole unit is published by the
//! batch that commits it.
//!
//! Every staged batch carries its unit's id, and so does the staging buffer.
//! Two staged runs can interleave on one partition log (a stale reconciler
//! pass on an old partition-0 leader, or a timed-out proposal that commits
//! late), so a `Continue`/`Commit` whose unit is not the one staged stages
//! and publishes NOTHING: a unit is published whole or not at all.
//!
//! Every staged batch also carries its position in the unit (`Begin` is
//! `0`, then `1, 2, …`), and the buffer records the last position staged. A
//! proposal can time out, be retried, and still commit late, so a batch
//! can reach the log twice or out of order (`Begin, Continue, Begin,
//! Commit`). Only the NEXT position of the staged unit is accepted: a
//! duplicate or delayed `Begin` of the unit already staged is ignored
//! (it would otherwise discard the staged prefix and let the `Commit`
//! publish a partial unit), and a duplicate, skipped or reordered
//! `Continue`/`Commit` stages and publishes nothing.
//!
//! This module is the *decision* half; the engine's `InstallDeployment`
//! handler gathers the staged buffer and emits the events. Dependency-free
//! and in the subset Aeneas extracts (see AGENTS.md, "Write Provable Code").

/// Where one [`crate::Command::InstallDeployment`] batch sits in its unit.
/// Staged stages carry the unit's id (non-zero; `0` is "no unit").
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum InstallStage {
    /// A whole unit in one batch: publish the carried records now. The
    /// staging buffer is left untouched. The default, and the only stage a
    /// pre-#2387 entry carries.
    #[default]
    Publish,
    /// The first batch of staged unit `unit`: discard any staged records
    /// (from a unit whose proposer stopped mid-way) and stage the carried
    /// ones under `unit`.
    Begin { unit: u64 },
    /// Batch `seq` (`>= 1`) of staged unit `unit`: stage the carried
    /// records, but only if `unit` is the unit staged and `seq` follows the
    /// last staged position.
    Continue {
        unit: u64,
        #[cfg_attr(feature = "serde", serde(default))]
        seq: u64,
    },
    /// The last batch (`seq`) of staged unit `unit`: if `unit` is the unit
    /// staged and `seq` follows the last staged position, publish every
    /// staged record, then the carried ones, in order, and empty the
    /// buffer; otherwise publish nothing.
    Commit {
        unit: u64,
        #[cfg_attr(feature = "serde", serde(default))]
        seq: u64,
    },
    /// [`InstallStage::Begin`] of a unit published through a durable commit
    /// marker (#2423): its `Commit` journals one small
    /// [`crate::Event::DeploymentInstallCommitted`] instead of re-emitting
    /// every staged record, so the unit is not bounded by one atomic journal
    /// frame. Proposed only once every member advertises
    /// `deployment-install-commit-marker-v1`.
    MarkedBegin { unit: u64 },
    /// [`InstallStage::Continue`] of a marker-published unit (#2423).
    MarkedContinue { unit: u64, seq: u64 },
    /// [`InstallStage::Commit`] of a marker-published unit (#2423).
    MarkedCommit { unit: u64, seq: u64 },
}

impl InstallStage {
    /// `true` for the default [`InstallStage::Publish`] (lets serde omit it,
    /// so a single-batch install stays byte-identical to a pre-#2387 one).
    pub fn is_publish(&self) -> bool {
        *self == InstallStage::Publish
    }

    /// The staged unit this batch belongs to (`0` for `Publish`).
    pub fn unit(&self) -> u64 {
        match *self {
            InstallStage::Publish => 0,
            InstallStage::Begin { unit }
            | InstallStage::Continue { unit, .. }
            | InstallStage::Commit { unit, .. }
            | InstallStage::MarkedBegin { unit }
            | InstallStage::MarkedContinue { unit, .. }
            | InstallStage::MarkedCommit { unit, .. } => unit,
        }
    }

    /// This batch's position in its staged unit (`0` for `Publish`/`Begin`).
    pub fn seq(&self) -> u64 {
        match *self {
            InstallStage::Publish
            | InstallStage::Begin { .. }
            | InstallStage::MarkedBegin { .. } => 0,
            InstallStage::Continue { seq, .. }
            | InstallStage::Commit { seq, .. }
            | InstallStage::MarkedContinue { seq, .. }
            | InstallStage::MarkedCommit { seq, .. } => seq,
        }
    }

    /// `true` iff this batch belongs to a unit published through the durable
    /// commit marker (#2423) rather than by re-emitting its staged records.
    pub fn is_marked(&self) -> bool {
        matches!(
            *self,
            InstallStage::MarkedBegin { .. }
                | InstallStage::MarkedContinue { .. }
                | InstallStage::MarkedCommit { .. }
        )
    }

    /// This stage with the given publication mode: the legacy
    /// (re-emitting) shape when `marked` is `false`, the marker shape
    /// (#2423) otherwise. `Publish` is unchanged. The single mapping between
    /// the two families, so a proposer downgrading below the upgrade
    /// boundary cannot drift from the engine's reading.
    pub fn with_marker(self, marked: bool) -> InstallStage {
        match (self, marked) {
            (InstallStage::Publish, _) => InstallStage::Publish,
            (InstallStage::Begin { unit } | InstallStage::MarkedBegin { unit }, false) => {
                InstallStage::Begin { unit }
            }
            (InstallStage::Begin { unit } | InstallStage::MarkedBegin { unit }, true) => {
                InstallStage::MarkedBegin { unit }
            }
            (
                InstallStage::Continue { unit, seq } | InstallStage::MarkedContinue { unit, seq },
                false,
            ) => InstallStage::Continue { unit, seq },
            (
                InstallStage::Continue { unit, seq } | InstallStage::MarkedContinue { unit, seq },
                true,
            ) => InstallStage::MarkedContinue { unit, seq },
            (
                InstallStage::Commit { unit, seq } | InstallStage::MarkedCommit { unit, seq },
                false,
            ) => InstallStage::Commit { unit, seq },
            (
                InstallStage::Commit { unit, seq } | InstallStage::MarkedCommit { unit, seq },
                true,
            ) => InstallStage::MarkedCommit { unit, seq },
        }
    }
}

/// What the engine does for one install batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstallStep {
    /// Empty the staging buffer before anything else.
    pub discard_staged: bool,
    /// Stage the carried records (under the batch's unit).
    pub stage_carried: bool,
    /// Publish the staged records (ahead of the carried ones) and empty the
    /// buffer.
    pub publish_staged: bool,
    /// Publish the carried records.
    pub publish_carried: bool,
}

const NOTHING: InstallStep = InstallStep {
    discard_staged: false,
    stage_carried: false,
    publish_staged: false,
    publish_carried: false,
};

/// `true` iff a `Continue`/`Commit` at (`unit`, `seq`) is the next batch of
/// the staged unit: same unit, same publication mode (#2423), and `seq` is
/// exactly one past `staged_seq`.
fn is_next(
    has_staged: bool,
    staged_unit: u64,
    staged_seq: u64,
    staged_marked: bool,
    unit: u64,
    seq: u64,
    marked: bool,
) -> bool {
    match staged_seq.checked_add(1) {
        Some(next) => has_staged && unit == staged_unit && marked == staged_marked && seq == next,
        None => false,
    }
}

/// The single canonical derivation of an install batch's step. `has_staged`
/// is whether the buffer holds any record; `staged_unit` is the unit the
/// buffer was staged under, `staged_seq` the last position staged and
/// `staged_marked` whether the unit publishes through the commit marker
/// (#2423). A batch of the other publication mode is never the next one.
/// Discarding or publishing an empty buffer is a no-op, so the engine emits
/// nothing for it. A `Begin` of the unit already staged (a duplicate or a
/// delayed retry) does nothing, and so does a `Continue`/`Commit` that is
/// not the staged unit's next batch.
pub fn install_step(
    stage: InstallStage,
    has_staged: bool,
    staged_unit: u64,
    staged_seq: u64,
    staged_marked: bool,
) -> InstallStep {
    let marked = stage.is_marked();
    match stage {
        InstallStage::Publish => InstallStep {
            publish_carried: true,
            ..NOTHING
        },
        InstallStage::Begin { unit } | InstallStage::MarkedBegin { unit } => {
            if has_staged && unit == staged_unit {
                NOTHING
            } else {
                InstallStep {
                    discard_staged: has_staged,
                    stage_carried: true,
                    ..NOTHING
                }
            }
        }
        InstallStage::Continue { unit, seq } | InstallStage::MarkedContinue { unit, seq } => {
            if is_next(
                has_staged,
                staged_unit,
                staged_seq,
                staged_marked,
                unit,
                seq,
                marked,
            ) {
                InstallStep {
                    stage_carried: true,
                    ..NOTHING
                }
            } else {
                NOTHING
            }
        }
        InstallStage::Commit { unit, seq } | InstallStage::MarkedCommit { unit, seq } => {
            if is_next(
                has_staged,
                staged_unit,
                staged_seq,
                staged_marked,
                unit,
                seq,
                marked,
            ) {
                InstallStep {
                    publish_staged: true,
                    publish_carried: true,
                    ..NOTHING
                }
            } else {
                NOTHING
            }
        }
    }
}

/// The largest payload one atomic journal frame can carry: the frame header
/// stores payload lengths as `u32`. The single source of truth for the
/// storage layer's frame cap (`nano-server-storage`'s `frame_atomic`) and
/// the staged-unit bound below (#2387).
pub const MAX_ATOMIC_FRAME_BYTES: u64 = u32::MAX as u64;

/// Room left in the `Commit` batch's frame for everything that is not a
/// staged or carried install record: the entry's own bookkeeping records.
/// The Raft batcher proposes every staged install batch ALONE in its entry
/// (`nano-server-raft`'s `needs_own_entry`), so no co-batched command ever
/// competes for this room.
pub const STAGED_INSTALL_HEADROOM_BYTES: u64 = 256 * 1024 * 1024;

/// Per-record journal framing on top of a record's serialized body (its
/// sequence prefix, envelope keys and line terminator), charged by
/// [`crate::Event::install_record_frame_bytes`].
pub const STAGED_INSTALL_RECORD_OVERHEAD_BYTES: u64 = 256;

/// The most install-record bytes a LEGACY staged unit may accumulate
/// (#2387): its `Commit` re-emits every staged record into ONE atomic
/// journal frame, so a unit over [`MAX_ATOMIC_FRAME_BYTES`] could be
/// committed by Raft but never persisted or replayed. A marker-published
/// unit (#2423, [`InstallStage::is_marked`]) journals only a small
/// [`crate::Event::DeploymentInstallCommitted`] on commit, so this bound
/// does not apply to it ([`staged_bound_applies`]).
pub const MAX_STAGED_INSTALL_BYTES: u64 = MAX_ATOMIC_FRAME_BYTES - STAGED_INSTALL_HEADROOM_BYTES;

// Staging memory is bounded strictly BELOW one atomic frame (#2387): the
// buffer a `Commit` re-emits must leave headroom for the entry's own
// bookkeeping, checked at compile time so the two constants cannot drift.
const _: () = assert!(
    STAGED_INSTALL_HEADROOM_BYTES > 0
        && STAGED_INSTALL_HEADROOM_BYTES < MAX_ATOMIC_FRAME_BYTES
        && MAX_STAGED_INSTALL_BYTES < MAX_ATOMIC_FRAME_BYTES
);

/// `true` iff staging (or committing) `carried` more bytes on top of the
/// `staged` bytes already buffered keeps the unit within
/// [`MAX_STAGED_INSTALL_BYTES`]. Total: an overflowing sum does not fit.
pub fn staged_total_fits(staged: u64, carried: u64) -> bool {
    match staged.checked_add(carried) {
        Some(total) => total <= MAX_STAGED_INSTALL_BYTES,
        None => false,
    }
}

/// `true` iff a staged batch must be checked against
/// [`MAX_STAGED_INSTALL_BYTES`] (#2387): only a legacy unit, whose `Commit`
/// re-emits the whole unit into one frame. A marker-published unit (#2423)
/// commits through a fixed-size marker, so its size is bounded only by each
/// batch's own replicated-entry admission.
pub fn staged_bound_applies(stage: InstallStage) -> bool {
    !stage.is_publish() && !stage.is_marked()
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
