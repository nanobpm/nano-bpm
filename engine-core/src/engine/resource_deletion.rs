//! Resource deletion as a pure kernel (#1954, Camunda 8.8
//! `POST /resources/{resourceKey}/deletion`).
//!
//! This module is the *decision* half; the *gathering* half (classifying the
//! key against the deployed process / DRG / form / generic-resource versions,
//! counting the live instances of a process definition, and listing the
//! retained versions of the deleted resource's id) stays in the engine's
//! `DeleteResource` handler and the `ResourceDeleted` applier. Keep it
//! dependency-free and in the subset Aeneas extracts (see AGENTS.md, "Write
//! Provable Code"): fieldless enums, counts and slices, no panics.

/// The kind of deployed resource a deletion removes. Carried on
/// `Event::ResourceDeleted`, so it is part of the persisted event frame.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum DeletedResourceKind {
    /// A process definition version (BPMN).
    Process,
    /// A decision requirements graph (one `.dmn` resource) with every decision
    /// it contains.
    DecisionRequirements,
    /// A form (`.form`) version.
    Form,
    /// A generic resource version (any other deployed file).
    Resource,
}

/// What a `DeleteResource` command does.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DeletionStep {
    /// The key names no deployed resource: rejected as not found.
    NotFound,
    /// The key names a process definition that still has live (active,
    /// suspended or terminating) instances: rejected (Camunda 8.8 refuses to
    /// delete a definition while instances of it are running).
    RejectLiveInstances,
    /// Delete the resource: emit `ResourceDeleted`.
    Delete,
    /// A per-partition copy of a deletion this partition already applied:
    /// emit nothing (idempotent retry).
    AlreadyDeleted,
}

/// The decision for a per-partition copy of a committed deletion
/// (`DeleteResource { distributed: Some(_) }`): never rejected, and a no-op
/// once the partition holds the tombstone.
pub fn distributed_step(tombstoned: bool) -> DeletionStep {
    if tombstoned {
        DeletionStep::AlreadyDeleted
    } else {
        DeletionStep::Delete
    }
}

/// The single canonical deletion decision. Only a process definition can have
/// live instances; every other kind deletes unconditionally.
pub fn deletion_step(kind: Option<DeletedResourceKind>, live_instances: usize) -> DeletionStep {
    match kind {
        None => DeletionStep::NotFound,
        Some(DeletedResourceKind::Process) if live_instances > 0 => {
            DeletionStep::RejectLiveInstances
        }
        Some(_) => DeletionStep::Delete,
    }
}

/// The successor of the latest-by-id index after one version is deleted:
/// the index (into `versions`) of the highest remaining version, skipping the
/// `deleted` index; `None` when no other version remains. Ties keep the first
/// highest (versions of one id are unique in practice). Total: no indexing
/// outside the slice, explicit bounded loop.
pub fn successor_latest(versions: &[i32], deleted: usize) -> Option<usize> {
    let mut best: Option<usize> = None;
    let mut best_version: i32 = i32::MIN;
    let mut i = 0;
    while i < versions.len() {
        if let Some(&v) = versions.get(i) {
            if i != deleted && (best.is_none() || v > best_version) {
                best = Some(i);
                best_version = v;
            }
        }
        i += 1;
    }
    best
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
