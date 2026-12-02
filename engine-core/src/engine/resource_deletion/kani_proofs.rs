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
