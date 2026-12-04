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
    assert!((step == FenceStep::Refresh) == (!tombstoned && live == 0 && fenced));
    kani::cover!(step == FenceStep::AlreadyDeleted);
    kani::cover!(step == FenceStep::RejectLiveInstances);
    kani::cover!(step == FenceStep::Refresh);
    kani::cover!(step == FenceStep::Fence);
}

/// #2447: a fence lapses exactly at its deadline, a deadline-less (legacy)
/// fence never lapses, an unheld fence is never in force, and a fence
/// installed at `now` is in force at `now` (the TTL is positive) without
/// overflowing.
#[kani::proof]
fn resource_deletion_fence_lapse_exact() {
    let held: bool = kani::any();
    let has_deadline: bool = kani::any();
    let deadline: u64 = kani::any();
    let now: u64 = kani::any();
    let expires_at = if has_deadline { Some(deadline) } else { None };
    let active = fence_active(held, expires_at, now);
    assert!(active == (held && (!has_deadline || now < deadline)));
    let installed: u64 = kani::any();
    kani::assume(installed < u64::MAX - RESOURCE_DELETION_FENCE_TTL_MS);
    assert!(fence_active(
        true,
        Some(fence_deadline(installed)),
        installed
    ));
    kani::cover!(held && has_deadline && !active);
    kani::cover!(held && has_deadline && active);
    kani::cover!(held && !has_deadline);
}
