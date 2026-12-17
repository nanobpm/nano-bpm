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

/// A deletion draining on one partition (#3209): the kind and
/// `deleteHistory` intent its finalizing `ResourceDeleted` carries.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DrainingDeletion {
    pub kind: DeletedResourceKind,
    #[cfg_attr(feature = "serde", serde(default))]
    pub delete_history: bool,
}

/// What a `DeleteResource` command does.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DeletionStep {
    /// The key names no deployed resource: rejected as not found.
    NotFound,
    /// The key names a process definition that still has live (active,
    /// suspended or terminating) instances on this partition (#3209, Camunda
    /// 8.10 / Zeebe `DRAINING`): the deletion is accepted, the definition
    /// refuses new instances here, and it is removed (`ResourceDeleted`) by
    /// [`finalize_step`] once its last local instance has ended. Emit
    /// `ResourceDeletionDraining`.
    Drain,
    /// The key names a process definition with live instances on this
    /// partition and the command is unstamped (`drain: false`, a pre-#3209
    /// entry): rejected, exactly as the version that wrote it did (Camunda
    /// 8.8), so mixed-version replicas and a replayed pre-upgrade log agree.
    RejectLiveInstances,
    /// Delete the resource: emit `ResourceDeleted`.
    Delete,
    /// A per-partition copy of a deletion this partition already applied:
    /// emit nothing (idempotent retry).
    AlreadyDeleted,
    /// A per-partition copy of a deletion this partition is still draining
    /// (#3209): emit nothing and refuse retryably, so the deployment
    /// partition's release outbox acknowledges the copy only once this
    /// partition has finalized it (Zeebe's `DELETE_COMPLETE` report).
    StillDraining,
}

/// The decision for a per-partition copy of a committed deletion
/// (`DeleteResource { distributed: Some(_) }`): a no-op once the partition
/// holds the tombstone, a retryable refusal while it drains (#3209), and
/// otherwise [`deletion_step`] over the local live instances. An unstamped
/// (`drain: false`, pre-#3209) copy keeps the legacy semantics: it never
/// rejects and never reads the live count, it deletes.
pub fn distributed_step(
    tombstoned: bool,
    draining: bool,
    kind: DeletedResourceKind,
    live_instances: usize,
    drain: bool,
) -> DeletionStep {
    if tombstoned {
        DeletionStep::AlreadyDeleted
    } else if !drain {
        DeletionStep::Delete
    } else if draining {
        DeletionStep::StillDraining
    } else {
        deletion_step(Some(kind), live_instances, true)
    }
}

/// What a `FinalizeResourceDeletion` command does on one partition (#3209).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FinalizeStep {
    /// No deletion of the resource is draining here: emit nothing.
    NotDraining,
    /// Instances of the draining definition are still live here: emit
    /// nothing; a later finalize re-checks.
    Wait,
    /// The last local instance has ended: emit `ResourceDeleted`.
    Finalize,
}

/// The single per-partition finalize decision of a draining deletion
/// (#3209; Zeebe `finalizeDeletionIfDraining` and, on bootstrap,
/// `finalizeDrainingDefinitionsWithoutLocalInstances`). The tombstone wins:
/// a partition that already removed the resource finalizes nothing twice.
pub fn finalize_step(tombstoned: bool, draining: bool, live_instances: usize) -> FinalizeStep {
    if tombstoned || !draining {
        FinalizeStep::NotDraining
    } else if live_instances > 0 {
        FinalizeStep::Wait
    } else {
        FinalizeStep::Finalize
    }
}

/// Whether a `FinalizeResourceDeletion` reads the live-instance count at all
/// (#3209): only while the resource drains here, so a storage layer pages in
/// no cold witness (and never fails closed on an unreadable one) for a no-op.
pub fn finalize_consults_live(tombstoned: bool, draining: bool) -> bool {
    finalize_step(tombstoned, draining, 1) == FinalizeStep::Wait
}

/// What a `FenceResourceDeletion` command does on one partition (#2279).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FenceStep {
    /// The partition already holds the deletion tombstone: nothing to fence.
    AlreadyDeleted,
    /// Instances of the definition are still live on this partition and the
    /// command is unstamped (`drain: false`, pre-#3209): the deletion is
    /// rejected and nothing is fenced, as the version that wrote it did.
    RejectLiveInstances,
    /// The fence is already held for this attempt: emit nothing (idempotent
    /// retry).
    AlreadyFenced,
    /// A delayed copy of an attempt that was already released, or that a
    /// newer attempt superseded (#2447): emit nothing, so it can never
    /// re-install a fence nobody will lift.
    Stale,
    /// Install the fence: emit `ResourceDeletionFenceChanged` `fenced: true`.
    Fence,
}

/// The decision for the cross-partition start fence of a resource deletion
/// (#2279). The fence is installed at the partition's own log position, so a
/// `CreateInstance` ordered after it is rejected by [`creation_fenced`]. Live
/// instances never reject it (#3209, Camunda 8.10): they keep running, and
/// the deletion drains on this partition until the last one ends.
///
/// `held` is the attempt of the fence held on this partition (`None` when no
/// fence is held, `Some(0)` for a fence installed before attempts existed),
/// `released` the highest attempt released here, and `attempt` the attempt
/// this command fences for (#2447; `0` is the legacy, attempt-less form). A
/// fence never lapses on its own: only a release of its own attempt, or the
/// tombstone, lifts it. A copy of an attempt at or below `released`, or
/// below the held one, is stale and changes nothing.
///
/// `drain` is the command's replicated #3209 stamp: unstamped, live
/// instances reject the fence ([`FenceStep::RejectLiveInstances`]).
pub fn fence_step(
    tombstoned: bool,
    held: Option<u64>,
    released: u64,
    attempt: u64,
    live_instances: usize,
    drain: bool,
) -> FenceStep {
    let superseded = match held {
        Some(h) => attempt < h,
        None => false,
    };
    if tombstoned {
        FenceStep::AlreadyDeleted
    } else if attempt != 0 && (attempt <= released || superseded) {
        FenceStep::Stale
    } else if !drain && live_instances > 0 {
        FenceStep::RejectLiveInstances
    } else if held == Some(attempt) || (attempt == 0 && held.is_some()) {
        FenceStep::AlreadyFenced
    } else {
        FenceStep::Fence
    }
}

/// Whether a `FenceResourceDeletion` of `attempt` (or a fresh begin) would
/// consult the live-instance count at all (#2447 review): only when
/// [`fence_step`] could select [`FenceStep::RejectLiveInstances`], so never
/// for a stamped (`drain`, #3209) command. A tombstoned or stale attempt is a
/// no-op whatever is live, so a storage layer must not page in (and fail
/// closed on) a cold witness for it.
pub fn fence_consults_live(
    tombstoned: bool,
    held: Option<u64>,
    released: u64,
    attempt: u64,
    drain: bool,
) -> bool {
    fence_step(tombstoned, held, released, attempt, 1, drain) == FenceStep::RejectLiveInstances
}

/// Whether a release of `attempt` emits `ResourceDeletionFenceChanged`
/// `fenced: false` (#2279, #2447). A legacy release (`attempt == 0`) emits
/// only while a fence is held. An attempt-scoped release emits whenever it
/// is newer than every release recorded here, even with no fence held: the
/// record raises the released high-water mark, so a fence copy of that
/// attempt delayed past its release stays [`FenceStep::Stale`]. It also
/// emits whenever it lifts the held fence, even at or below the watermark: a
/// newer attempt's release may have raised the mark while an older attempt's
/// fence is still held, and that older release is the only thing that can
/// lift it. A repeated release is a no-op.
pub fn release_emits(held: Option<u64>, released: u64, attempt: u64) -> bool {
    if attempt == 0 {
        held.is_some()
    } else {
        attempt > released || release_lifts(held, attempt)
    }
}

/// What an attempt-scoped `FenceResourceDeletion { release: true }` does on
/// one partition (#2279, #2447, #2432).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ReleaseStep {
    /// The partition holds the tombstone: the deletion was decided, ordered
    /// before this release in the partition's log. Nothing is released or
    /// queued, so a release (on partition 0: the abort) whose issuer did
    /// not see the decision can never lift a fence without the deletion.
    Decided,
    /// A repeated or superseded release: emit nothing.
    NoOp,
    /// Emit `ResourceDeletionFenceChanged` `fenced: false`.
    Release,
    /// On the deployment partition, the logged abort of an attempt: release
    /// it here AND queue the release every other partition is owed.
    ReleaseAndQueue,
}

/// The single decision for a release of `attempt` on `partition` (#2432).
/// The tombstone wins over the release: a missing local tombstone on the
/// node that proposed the release is not proof the deletion failed, so the
/// release is decided where it is ordered, against the log's own state.
pub fn release_step(
    partition: u64,
    tombstoned: bool,
    held: Option<u64>,
    released: u64,
    attempt: u64,
) -> ReleaseStep {
    if tombstoned {
        ReleaseStep::Decided
    } else if !release_emits(held, released, attempt) {
        ReleaseStep::NoOp
    } else if queues_releases(partition, attempt) {
        ReleaseStep::ReleaseAndQueue
    } else {
        ReleaseStep::Release
    }
}

/// Whether an applied release of `attempt` lifts the held fence (#2447): a
/// legacy release lifts any fence, an attempt-scoped one only its own
/// attempt's (or a legacy fence), never a newer attempt's.
pub fn release_lifts(held: Option<u64>, attempt: u64) -> bool {
    match held {
        None => false,
        Some(h) => attempt == 0 || h == 0 || h == attempt,
    }
}

/// Whether a monotone release through attempt `through` lifts the held
/// fence (#2447): any fence of an attempt at or below the watermark (a legacy
/// fence, attempt `0`, included), never a newer attempt's.
pub fn release_through_lifts(held: Option<u64>, through: u64) -> bool {
    match held {
        None => false,
        Some(h) => h <= through,
    }
}

/// Whether a `ReleaseResourceDeletionFenceThrough` emits
/// `ResourceDeletionFenceReleasedThrough` (#2447): when it lifts the held
/// fence or raises the released high-water mark. A watermark of `0` names no
/// attempt and a repeated or lower release is a no-op, so the operation is
/// idempotent and order-insensitive.
pub fn release_through_emits(held: Option<u64>, released: u64, through: u64) -> bool {
    through != 0 && (through > released || release_through_lifts(held, through))
}

/// Whether a decision on `partition` queues the releases it owes the other
/// partitions (#2447): only an attempt-bound decision (abort or deciding
/// deletion) on the deployment partition. Legacy, attempt-less decisions
/// predate the outbox, so a replica that never emits it stays byte-identical.
pub fn queues_releases(partition: u64, attempt: u64) -> bool {
    partition == 0 && attempt != 0
}

/// One owed entry of the deployment partition's release outbox (#2447): the
/// release watermark owed to a target partition, and whether the deletion
/// copy itself (the tombstone) is owed.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ReleaseOutboxEntry {
    pub through: u64,
    pub tombstone: bool,
}

/// Merges a newly queued release into the outbox entry for one target
/// (#2447): the watermark only rises and an owed tombstone is sticky, so a
/// later abort never weakens an owed deletion copy.
pub fn outbox_merge(
    existing: Option<ReleaseOutboxEntry>,
    through: u64,
    tombstone: bool,
) -> ReleaseOutboxEntry {
    match existing {
        None => ReleaseOutboxEntry { through, tombstone },
        Some(e) => ReleaseOutboxEntry {
            through: if through > e.through {
                through
            } else {
                e.through
            },
            tombstone: e.tombstone || tombstone,
        },
    }
}

/// Whether an acknowledgement clears the outbox entry for one target
/// (#2447): a tombstone acknowledgement settles anything (the target holds
/// the tombstone, which lifts every fence for good); a release
/// acknowledgement settles only a release-only entry at or below its
/// watermark. A duplicate, a late lower acknowledgement, or one for a missing
/// entry clears nothing.
pub fn outbox_ack_clears(entry: Option<ReleaseOutboxEntry>, through: u64, tombstone: bool) -> bool {
    match entry {
        None => false,
        Some(e) => tombstone || (!e.tombstone && e.through <= through),
    }
}

/// The attempt a `BeginResourceDeletion` opens on the deployment partition
/// (#2447): one above every attempt it has fenced or released, so attempts
/// are unique and increasing per resource. Saturating, so the kernel is total.
pub fn next_attempt(held: Option<u64>, released: u64) -> u64 {
    let top = match held {
        Some(h) if h > released => h,
        _ => released,
    };
    top.saturating_add(1)
}

/// Whether the deciding `DeleteResource` of `attempt` is admitted on the
/// deployment partition (#2447). An attempt-bound deciding entry is admitted
/// only while its OWN attempt's fence is held there: one whose attempt was
/// aborted is refused even after a newer attempt has begun (that attempt has
/// not necessarily fenced the other partitions yet), so a delayed deciding
/// entry never deletes the resource while instances may still be created
/// elsewhere. A legacy, attempt-less entry (`attempt == 0`) is admitted
/// while any fence is held, or when no attempt was ever released here.
pub fn decide_admitted(held: Option<u64>, released: u64, attempt: u64) -> bool {
    if attempt == 0 {
        held.is_some() || released == 0
    } else {
        held == Some(attempt)
    }
}

/// Whether a new instance of a definition is refused because a deletion fence
/// is held on it (#2279) or its deletion is draining here (#3209). Refused
/// retryably: the deletion either completes (the definition is then gone) or
/// is aborted and releases the fence.
pub fn creation_fenced(fenced: bool, draining: bool) -> bool {
    fenced || draining
}

/// The single canonical deletion decision. Only a process definition can have
/// live instances; every other kind deletes unconditionally.
/// `drain` is the command's replicated #3209 stamp: unstamped, live
/// instances reject ([`DeletionStep::RejectLiveInstances`]).
pub fn deletion_step(
    kind: Option<DeletedResourceKind>,
    live_instances: usize,
    drain: bool,
) -> DeletionStep {
    match kind {
        None => DeletionStep::NotFound,
        Some(DeletedResourceKind::Process) if live_instances > 0 && drain => DeletionStep::Drain,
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

/// Whether the deciding `DeleteResource` of a drain-stamped (#3209)
/// `deleteHistory` deletion defers its history cleanup (#3273): a process
/// definition's instances may still be running on some partition, and a
/// history batch minted now would cover only the instances already ended.
/// The deployment partition records the deferral
/// ([`crate::event::Event::HistoryCleanupDeferral`]) with the decision, and
/// the host schedules the batch once [`deferred_cleanup_step`] says every
/// partition has finalized the drain (Zeebe: the history deletion runs once
/// the definition is fully deleted). Unstamped deletions never defer: the
/// version that wrote them refused live instances instead.
pub const fn defers_history_cleanup(
    kind: DeletedResourceKind,
    delete_history: bool,
    drain: bool,
) -> bool {
    drain && delete_history && matches!(kind, DeletedResourceKind::Process)
}

/// What a `CompleteDeferredHistoryCleanup` command does on the deployment
/// partition (#3273).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DeferredCleanupStep {
    /// No history cleanup is deferred for the resource: emit nothing.
    NotDeferred,
    /// The drain has not finished everywhere (the deployment partition has
    /// not finalized it, or another partition's finalize is still owed in
    /// the release outbox): emit nothing, a later pass re-checks.
    Wait,
    /// Every partition has finalized the drain: the host has scheduled the
    /// history batch; emit the deferral's completion.
    Complete,
}

/// The single decision of a deferred history cleanup (#3273). `tombstoned`:
/// the deployment partition holds the resource's tombstone (its own drain
/// finalized); `copy_owed`: some other partition's deletion copy (its
/// finalize) is still owed in the release outbox (#2447, #3209).
pub fn deferred_cleanup_step(
    deferred: bool,
    tombstoned: bool,
    copy_owed: bool,
) -> DeferredCleanupStep {
    if !deferred {
        DeferredCleanupStep::NotDeferred
    } else if tombstoned && !copy_owed {
        DeferredCleanupStep::Complete
    } else {
        DeferredCleanupStep::Wait
    }
}

/// Whether a `DeleteResource` command (deciding copy) ends with the durable
/// cleanup intent recorded: the deletion is committed ([`deletion_step`] is
/// `Delete`, so the `ResourceDeleted` record is emitted, or `Drain`, whose
/// finalize emits it with the same intent, #3209) and the record carries an
/// intent ([`records_cleanup_intent`]). A rejected deletion (not found, or
/// an unstamped one with live instances) never records one.
/// The composition the engine performs across the command handler and the
/// applier, stated once for the proof and the tests.
#[cfg(any(test, kani))]
pub fn deletion_records_cleanup_intent(
    kind: Option<DeletedResourceKind>,
    live_instances: usize,
    delete_history: bool,
    drain: bool,
) -> bool {
    match (deletion_step(kind, live_instances, drain), kind) {
        (DeletionStep::Delete | DeletionStep::Drain, Some(k)) => {
            records_cleanup_intent(k, delete_history)
        }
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

/// The partition command a received `ApplyResourceDeletionFence` frame
/// commits (#2447 review): a fence is committed as-is; an attempt-bound
/// release becomes the monotone release through that attempt; a legacy,
/// attempt-less release (attempt `0`) stays the legacy release, because a
/// watermark of `0` names no attempt and would lift nothing. `drain` is the
/// frame's #3209 stamp, carried onto the fence unchanged.
pub fn fence_frame_command(
    resource_key: crate::Key,
    release: bool,
    attempt: u64,
    drain: bool,
) -> crate::command::Command {
    if release && attempt != 0 {
        crate::command::Command::ReleaseResourceDeletionFenceThrough {
            resource_key,
            through: attempt,
        }
    } else {
        crate::command::Command::FenceResourceDeletion {
            resource_key,
            release,
            attempt,
            drain,
        }
    }
}
