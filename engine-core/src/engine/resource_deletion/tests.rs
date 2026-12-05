//! Exhaustive tests of the resource-deletion kernel (#1954).
use super::*;

const KINDS: [Option<DeletedResourceKind>; 5] = [
    None,
    Some(DeletedResourceKind::Process),
    Some(DeletedResourceKind::DecisionRequirements),
    Some(DeletedResourceKind::Form),
    Some(DeletedResourceKind::Resource),
];

#[test]
fn deletion_step_is_exact_over_every_kind_and_small_count() {
    for kind in KINDS {
        for live in 0..4usize {
            let expected = match kind {
                None => DeletionStep::NotFound,
                Some(DeletedResourceKind::Process) if live > 0 => DeletionStep::RejectLiveInstances,
                Some(_) => DeletionStep::Delete,
            };
            assert_eq!(deletion_step(kind, live), expected, "{kind:?} {live}");
        }
    }
}

#[test]
fn distributed_step_never_rejects_and_is_idempotent() {
    assert_eq!(distributed_step(false), DeletionStep::Delete);
    assert_eq!(distributed_step(true), DeletionStep::AlreadyDeleted);
}

/// Reference: the max over the remaining versions, computed the obvious way.
fn reference(versions: &[i32], deleted: usize) -> Option<i32> {
    versions
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != deleted)
        .map(|(_, v)| *v)
        .max()
}

#[test]
fn successor_latest_matches_reference_exhaustively() {
    let alphabet = [i32::MIN, -1, 0, 1, 2, i32::MAX];
    for len in 0..=4usize {
        let total = alphabet.len().pow(len as u32);
        for code in 0..total {
            let mut c = code;
            let versions: Vec<i32> = (0..len)
                .map(|_| {
                    let v = alphabet[c % alphabet.len()];
                    c /= alphabet.len();
                    v
                })
                .collect();
            for deleted in 0..=len {
                let got = successor_latest(&versions, deleted).map(|i| versions[i]);
                assert_eq!(got, reference(&versions, deleted), "{versions:?} {deleted}");
                if let Some(i) = successor_latest(&versions, deleted) {
                    assert_ne!(i, deleted);
                }
            }
        }
    }
}

/// The pre-kernel inline decision of `DispatchStartInstance`, kept verbatim
/// as the oracle the extracted kernel must match over every input.
/// The fence (#2279) is layered on top: a surviving target that would start
/// is held back retryably while a deletion fence is held on it.
fn legacy_dispatched_start(i: DispatchedStartInputs) -> DispatchedStartStep {
    let process_deleted = i.keyless && !i.target_present && i.id_tombstoned;
    let pinned_deleted = i.pinned_tombstoned || i.source_tombstoned || process_deleted;
    if !i.target_present && !pinned_deleted {
        return DispatchedStartStep::NotYetInstalled;
    }
    let target_suspended = pinned_deleted || !i.target_present || i.target_suspended;
    if crate::engine::definition_suspension::creation_allowed(target_suspended) {
        if i.target_fenced {
            return DispatchedStartStep::DeletionInProgress;
        }
        DispatchedStartStep::Start
    } else {
        DispatchedStartStep::Suppress
    }
}

#[test]
fn dispatched_start_step_matches_legacy_over_all_inputs() {
    for bits in 0u8..128 {
        let b = |n: u8| bits & (1 << n) != 0;
        let i = DispatchedStartInputs {
            target_present: b(0),
            pinned_tombstoned: b(1),
            source_tombstoned: b(2),
            keyless: b(3),
            id_tombstoned: b(4),
            target_suspended: b(5),
            target_fenced: b(6),
        };
        let step = dispatched_start_step(i);
        assert_eq!(step, legacy_dispatched_start(i), "{i:?}");
        // Exactness: retryable only with no target and no tombstone proof.
        let final_by_key = i.pinned_tombstoned || i.source_tombstoned;
        let final_by_id = i.keyless && i.id_tombstoned;
        assert_eq!(
            step == DispatchedStartStep::NotYetInstalled,
            !i.target_present && !final_by_key && !final_by_id,
            "{i:?}"
        );
        // A start runs only on a live, active, un-tombstoned target; an id
        // tombstone never suppresses a surviving target.
        assert_eq!(
            step == DispatchedStartStep::Start,
            i.target_present && !final_by_key && !i.target_suspended && !i.target_fenced,
            "{i:?}"
        );
        // The fence only ever holds back a start that would otherwise run.
        assert_eq!(
            step == DispatchedStartStep::DeletionInProgress,
            i.target_present && !final_by_key && !i.target_suspended && i.target_fenced,
            "{i:?}"
        );
    }
}

/// #2279: the fence decision over every input up to a small live count. A
/// tombstone wins, live instances reject, a held fence is idempotent, and
/// otherwise the fence is installed.
#[test]
fn fence_step_is_exact_over_every_input() {
    for tombstoned in [false, true] {
        for fenced in [false, true] {
            for live in 0usize..4 {
                let step = fence_step(tombstoned, fenced, live);
                let expected = if tombstoned {
                    FenceStep::AlreadyDeleted
                } else if live > 0 {
                    FenceStep::RejectLiveInstances
                } else if fenced {
                    FenceStep::AlreadyFenced
                } else {
                    FenceStep::Fence
                };
                assert_eq!(step, expected, "{tombstoned} {fenced} {live}");
            }
        }
    }
    assert!(release_emits(true));
    assert!(!release_emits(false));
    assert!(creation_fenced(true));
    assert!(!creation_fenced(false));
}

/// #2487: the cleanup intent over every kind, live count and flag, against
/// explicit per-kind expectations (not derived from `has_deletable_history`).
#[test]
fn cleanup_intent_is_exact_for_every_kind() {
    for kind in KINDS {
        for live in 0..4usize {
            for delete_history in [false, true] {
                let expected = delete_history
                    && match kind {
                        None => false,
                        Some(DeletedResourceKind::Process) => live == 0,
                        Some(DeletedResourceKind::DecisionRequirements) => true,
                        Some(DeletedResourceKind::Form) | Some(DeletedResourceKind::Resource) => {
                            false
                        }
                    };
                assert_eq!(
                    deletion_records_cleanup_intent(kind, live, delete_history),
                    expected,
                    "{kind:?} {live} {delete_history}"
                );
            }
        }
    }
}

#[test]
fn records_cleanup_intent_per_kind() {
    use DeletedResourceKind::*;
    assert!(records_cleanup_intent(Process, true));
    assert!(records_cleanup_intent(DecisionRequirements, true));
    assert!(!records_cleanup_intent(Form, true));
    assert!(!records_cleanup_intent(Resource, true));
    for k in [Process, DecisionRequirements, Form, Resource] {
        assert!(!records_cleanup_intent(k, false), "{k:?}");
    }
}
