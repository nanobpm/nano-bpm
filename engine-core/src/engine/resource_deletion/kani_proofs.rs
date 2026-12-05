//! Kani harnesses for the pure resource-deletion kernel (#1954). See
//! `formal/kani/README.md`.
use super::*;

/// Over every kind and live-instance count: a missing key is never deleted,
/// only a process definition with live instances is rejected, and everything
/// else is deleted. `cover!`s keep all three steps non-vacuous.
#[kani::proof]
fn resource_deletion_step_total_and_exact() {
    let tag: u8 = kani::any();
    kani::assume(tag < 5);
    let kind = match tag {
        0 => None,
        1 => Some(DeletedResourceKind::Process),
        2 => Some(DeletedResourceKind::DecisionRequirements),
        3 => Some(DeletedResourceKind::Form),
        _ => Some(DeletedResourceKind::Resource),
    };
    let live: usize = kani::any();
    let step = deletion_step(kind, live);
    assert!((step == DeletionStep::NotFound) == kind.is_none());
    assert!(
        (step == DeletionStep::RejectLiveInstances)
            == (kind == Some(DeletedResourceKind::Process) && live > 0)
    );
    kani::cover!(step == DeletionStep::NotFound);
    kani::cover!(step == DeletionStep::RejectLiveInstances);
    kani::cover!(step == DeletionStep::Delete);
}

/// A per-partition copy is never rejected and is a no-op exactly when the
/// tombstone is already present.
#[kani::proof]
fn resource_deletion_distributed_step_is_idempotent() {
    let tombstoned: bool = kani::any();
    let step = distributed_step(tombstoned);
    assert!(step != DeletionStep::NotFound && step != DeletionStep::RejectLiveInstances);
    assert!((step == DeletionStep::AlreadyDeleted) == tombstoned);
    kani::cover!(step == DeletionStep::Delete);
    kani::cover!(step == DeletionStep::AlreadyDeleted);
}

/// The latest-successor scan never picks the deleted index, stays in bounds,
/// and picks a maximum of the remaining versions.
#[kani::proof]
#[kani::unwind(5)]
fn resource_deletion_successor_latest_is_max_of_rest() {
    let versions: [i32; 4] = kani::any();
    let len: usize = kani::any();
    kani::assume(len <= 4);
    let deleted: usize = kani::any();
    kani::assume(deleted <= 4);
    let slice = &versions[..len];
    match successor_latest(slice, deleted) {
        Some(i) => {
            assert!(i < len && i != deleted);
            let mut j = 0;
            while j < len {
                if j != deleted {
                    assert!(slice[j] <= slice[i]);
                }
                j += 1;
            }
            kani::cover!(true);
        }
        None => {
            assert!(len == 0 || (len == 1 && deleted == 0));
            kani::cover!(len == 1);
        }
    }
}

/// The receiving-side dispatched-start decision: retryable exactly when no
/// target survives and no tombstone proves the start final; it starts exactly
/// on a surviving, active target not deleted by key; a process-id tombstone
/// never suppresses a surviving version.
#[kani::proof]
fn resource_deletion_dispatched_start_exact() {
    let i = DispatchedStartInputs {
        target_present: kani::any(),
        pinned_tombstoned: kani::any(),
        source_tombstoned: kani::any(),
        keyless: kani::any(),
        id_tombstoned: kani::any(),
        target_suspended: kani::any(),
        target_fenced: kani::any(),
    };
    let step = dispatched_start_step(i);
    let by_key = i.pinned_tombstoned || i.source_tombstoned;
    assert!(
        (step == DispatchedStartStep::NotYetInstalled)
            == (!i.target_present && !by_key && !(i.keyless && i.id_tombstoned))
    );
    assert!(
        (step == DispatchedStartStep::Start)
            == (i.target_present && !by_key && !i.target_suspended && !i.target_fenced)
    );
    assert!(
        (step == DispatchedStartStep::DeletionInProgress)
            == (i.target_present && !by_key && !i.target_suspended && i.target_fenced)
    );
    kani::cover!(step == DispatchedStartStep::NotYetInstalled);
    kani::cover!(step == DispatchedStartStep::Suppress);
    kani::cover!(step == DispatchedStartStep::Start);
    kani::cover!(step == DispatchedStartStep::DeletionInProgress);
}

/// The cross-partition start fence (#2279): a tombstoned partition is never
/// fenced, live instances always reject (the fence is never installed over a
/// live instance), and a held fence is idempotent.
#[kani::proof]
fn resource_deletion_fence_step_exact() {
    let tombstoned: bool = kani::any();
    let fenced: bool = kani::any();
    let live: usize = kani::any();
    let step = fence_step(tombstoned, fenced, live);
    assert!((step == FenceStep::AlreadyDeleted) == tombstoned);
    assert!((step == FenceStep::RejectLiveInstances) == (!tombstoned && live > 0));
    assert!((step == FenceStep::Fence) == (!tombstoned && live == 0 && !fenced));
    assert!((step == FenceStep::AlreadyFenced) == (!tombstoned && live == 0 && fenced));
    kani::cover!(step == FenceStep::AlreadyDeleted);
    kani::cover!(step == FenceStep::RejectLiveInstances);
    kani::cover!(step == FenceStep::AlreadyFenced);
    kani::cover!(step == FenceStep::Fence);
}

/// The durable `deleteHistory` cleanup intent (#2280, #2306, #2487), over all
/// four resource kinds (and an unclassified key), any live-instance count and
/// both flag values: the intent is recorded iff the deletion is committed,
/// asked for it and the kind has deletable history (process, DRD); it is never
/// recorded for a form or generic resource, nor for a process definition
/// that still has live instances (no live instance is ever targeted). The
/// applier predicate agrees with the deciding command on every committed
/// deletion. `cover!`s keep the recorded case non-vacuous for both history
/// kinds and the not-recorded case for every reason.
#[kani::proof]
fn resource_deletion_cleanup_intent_iff_committed() {
    let tag: u8 = kani::any();
    kani::assume(tag < 5);
    let kind = match tag {
        0 => None,
        1 => Some(DeletedResourceKind::Process),
        2 => Some(DeletedResourceKind::DecisionRequirements),
        3 => Some(DeletedResourceKind::Form),
        _ => Some(DeletedResourceKind::Resource),
    };
    let live: usize = kani::any();
    let delete_history: bool = kani::any();
    let committed = deletion_step(kind, live) == DeletionStep::Delete;
    let intent = deletion_records_cleanup_intent(kind, live, delete_history);
    let history_kind = matches!(
        kind,
        Some(DeletedResourceKind::Process) | Some(DeletedResourceKind::DecisionRequirements)
    );
    assert!(intent == (committed && delete_history && history_kind));
    assert!(!(intent && kind == Some(DeletedResourceKind::Process) && live > 0));
    if let Some(k) = kind {
        if committed {
            assert!(intent == records_cleanup_intent(k, delete_history));
        }
        assert!(!records_cleanup_intent(k, false));
    }
    kani::cover!(intent && kind == Some(DeletedResourceKind::Process));
    kani::cover!(intent && kind == Some(DeletedResourceKind::DecisionRequirements));
    kani::cover!(!intent && delete_history && kind == Some(DeletedResourceKind::Form));
    kani::cover!(!intent && delete_history && kind == Some(DeletedResourceKind::Resource));
    kani::cover!(
        !intent && delete_history && kind == Some(DeletedResourceKind::Process) && live > 0
    );
    kani::cover!(!intent && delete_history && kind.is_none());
}
