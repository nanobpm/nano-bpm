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
    /// A middle batch of staged unit `unit`: stage the carried records, but
    /// only if `unit` is the unit staged.
    Continue { unit: u64 },
    /// The last batch of staged unit `unit`: if `unit` is the unit staged,
    /// publish every staged record, then the carried ones, in order, and
    /// empty the buffer; otherwise publish nothing.
    Commit { unit: u64 },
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
            | InstallStage::Continue { unit }
            | InstallStage::Commit { unit } => unit,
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

/// The single canonical derivation of an install batch's step. `has_staged`
/// is whether the buffer holds any record; `staged_unit` is the unit the
/// buffer was staged under. Discarding or publishing an empty buffer is a
/// no-op, so the engine emits nothing for it. A `Continue`/`Commit` of a
/// unit other than the staged one does nothing at all.
pub fn install_step(stage: InstallStage, has_staged: bool, staged_unit: u64) -> InstallStep {
    match stage {
        InstallStage::Publish => InstallStep {
            publish_carried: true,
            ..NOTHING
        },
        InstallStage::Begin { .. } => InstallStep {
            discard_staged: has_staged,
            stage_carried: true,
            ..NOTHING
        },
        InstallStage::Continue { unit } => {
            if has_staged && unit == staged_unit {
                InstallStep {
                    stage_carried: true,
                    ..NOTHING
                }
            } else {
                NOTHING
            }
        }
        InstallStage::Commit { unit } => {
            if has_staged && unit == staged_unit {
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

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
