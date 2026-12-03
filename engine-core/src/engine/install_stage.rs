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
//! This module is the *decision* half; the engine's `InstallDeployment`
//! handler gathers the staged buffer and emits the events. Dependency-free
//! and in the subset Aeneas extracts (see AGENTS.md, "Write Provable Code").

/// Where one [`crate::Command::InstallDeployment`] batch sits in its unit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum InstallStage {
    /// A whole unit in one batch: publish the carried records now. The
    /// staging buffer is left untouched. The default, and the only stage a
    /// pre-#2387 entry carries.
    #[default]
    Publish,
    /// The first batch of a staged unit: discard any stale staged records
    /// (from a unit whose proposer stopped mid-way) and stage the carried
    /// ones.
    Begin,
    /// A middle batch of a staged unit: stage the carried records.
    Continue,
    /// The last batch of a staged unit: publish every staged record, then
    /// the carried ones, in order, and empty the buffer.
    Commit,
}

impl InstallStage {
    /// `true` for the default [`InstallStage::Publish`] (lets serde omit it,
    /// so a single-batch install stays byte-identical to a pre-#2387 one).
    pub fn is_publish(&self) -> bool {
        *self == InstallStage::Publish
    }
}

/// What the engine does for one install batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstallStep {
    /// Empty the staging buffer before anything else.
    pub discard_staged: bool,
    /// Stage the carried records instead of publishing them.
    pub stage_carried: bool,
    /// Publish the staged records (ahead of the carried ones) and empty the
    /// buffer.
    pub publish_staged: bool,
}

/// The single canonical derivation of an install batch's step. `has_staged`
/// is whether the buffer holds any record: discarding or publishing an empty
/// buffer is a no-op, so the engine emits nothing for it.
pub fn install_step(stage: InstallStage, has_staged: bool) -> InstallStep {
    match stage {
        InstallStage::Publish => InstallStep {
            discard_staged: false,
            stage_carried: false,
            publish_staged: false,
        },
        InstallStage::Begin => InstallStep {
            discard_staged: has_staged,
            stage_carried: true,
            publish_staged: false,
        },
        InstallStage::Continue => InstallStep {
            discard_staged: false,
            stage_carried: true,
            publish_staged: false,
        },
        InstallStage::Commit => InstallStep {
            discard_staged: false,
            stage_carried: false,
            publish_staged: has_staged,
        },
    }
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
