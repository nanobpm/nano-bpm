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

impl DeletedResourceKind {
    /// Whether a `deleteHistory` deletion of this kind cleans up history
    /// (#2280, #2306): process instances of a process definition, decision
    /// instances of a DRD. The single source of truth for which deletions
    /// record the durable cleanup intent.
    pub const fn has_deletable_history(self) -> bool {
        match self {
            Self::Process | Self::DecisionRequirements => true,
            Self::Form | Self::Resource => false,
        }
    }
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

/// What a `FenceResourceDeletion` command does on one partition (#2279).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FenceStep {
    /// The partition already holds the deletion tombstone: nothing to fence.
    AlreadyDeleted,
    /// Instances of the definition are still live on this partition: the
    /// deletion is rejected, and nothing is fenced.
    RejectLiveInstances,
    /// The fence is already held: emit nothing (idempotent retry).
    AlreadyFenced,
    /// Install the fence: emit `ResourceDeletionFenced`.
    Fence,
}

/// The decision for the cross-partition start fence of a resource deletion
/// (#2279). The fence is checked at the partition's own log position, so a
/// `CreateInstance` ordered before it is counted as live here, and one ordered
/// after it is rejected by [`creation_fenced`]. There is no window between
/// the live check and the fence.
pub fn fence_step(tombstoned: bool, fenced: bool, live_instances: usize) -> FenceStep {
    if tombstoned {
        FenceStep::AlreadyDeleted
    } else if live_instances > 0 {
        FenceStep::RejectLiveInstances
    } else if fenced {
        FenceStep::AlreadyFenced
    } else {
        FenceStep::Fence
    }
}

/// Whether releasing the fence emits `ResourceDeletionFenceReleased`: only
/// when the fence is held, so a repeated release is a no-op.
pub fn release_emits(fenced: bool) -> bool {
    fenced
}

/// Whether a new instance of a definition is refused because a deletion fence
/// is held on it (#2279). Refused retryably: the deletion either completes
/// (the definition is then gone) or is rejected and releases the fence.
pub fn creation_fenced(fenced: bool) -> bool {
    fenced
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

/// Whether an applied `ResourceDeleted` record of `kind` records the durable
/// `deleteHistory` cleanup intent (#2280, #2306): only a deletion that asked
/// for it, of a kind with deletable history. The single canonical predicate
/// the `ResourceDeleted` applier calls.
pub const fn records_cleanup_intent(kind: DeletedResourceKind, delete_history: bool) -> bool {
    delete_history && kind.has_deletable_history()
}

/// Whether a `DeleteResource` command (deciding copy) ends with the durable
/// cleanup intent recorded: the deletion is committed ([`deletion_step`] is
/// `Delete`, so the `ResourceDeleted` record is emitted) and the record
/// carries an intent ([`records_cleanup_intent`]). A rejected deletion (not
/// found, or a process definition with live instances) never records one.
/// The composition the engine performs across the command handler and the
/// applier, stated once for the proof and the tests.
#[cfg(any(test, kani))]
pub fn deletion_records_cleanup_intent(
    kind: Option<DeletedResourceKind>,
    live_instances: usize,
    delete_history: bool,
) -> bool {
    match (deletion_step(kind, live_instances), kind) {
        (DeletionStep::Delete, Some(k)) => records_cleanup_intent(k, delete_history),
        _ => false,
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

/// What a routed `DispatchStartInstance` does at the receiving partition.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DispatchedStartStep {
    /// No surviving target and no tombstone proves the start final: the
    /// deployment may not have reached this partition yet. Reject retryably
    /// (the delivery is NOT recorded, so the sender re-delivers).
    NotYetInstalled,
    /// The start is final but mints nothing (deleted or suspended target):
    /// release any message-start lock and record the delivery.
    Suppress,
    /// Mint the instance on the surviving, active target.
    Start,
    /// The surviving target is fenced by an in-flight deletion (#2279):
    /// reject retryably (the delivery is NOT recorded). The sender re-delivers
    /// and the start then resolves against the deletion's outcome.
    DeletionInProgress,
}

/// Plain inputs to [`dispatched_start_step`], gathered by the engine.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct DispatchedStartInputs {
    /// A surviving definition resolves (pinned version, else latest by id).
    pub target_present: bool,
    /// The pinned message-start key is non-zero and tombstoned.
    pub pinned_tombstoned: bool,
    /// The originating definition key is non-zero and tombstoned.
    pub source_tombstoned: bool,
    /// The dispatch pins no key at all (pinned and source keys both zero).
    pub keyless: bool,
    /// Some deleted version of this process id is archived.
    pub id_tombstoned: bool,
    /// The resolved target is suspended.
    pub target_suspended: bool,
    /// A resource-deletion fence is held on the resolved target (#2279).
    pub target_fenced: bool,
}

/// The single canonical receiving-side decision for a dispatched start
/// (#1954, #2177). A key-less dispatch with no surviving target is judged by
/// its process id's tombstones; a keyed dispatch only by its own keys; a
/// surviving target of a key-less dispatch always runs unless suspended.
pub fn dispatched_start_step(i: DispatchedStartInputs) -> DispatchedStartStep {
    let id_final = i.keyless && !i.target_present && i.id_tombstoned;
    let deleted = i.pinned_tombstoned || i.source_tombstoned || id_final;
    if !i.target_present && !deleted {
        return DispatchedStartStep::NotYetInstalled;
    }
    if deleted || !i.target_present || i.target_suspended {
        DispatchedStartStep::Suppress
    } else if i.target_fenced {
        DispatchedStartStep::DeletionInProgress
    } else {
        DispatchedStartStep::Start
    }
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
