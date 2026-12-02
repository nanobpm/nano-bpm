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
