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
            for drain in [false, true] {
                // #3209: only a stamped command drains; an unstamped
                // (pre-#3209) one rejects, as the version that wrote it did.
                let expected = match kind {
                    None => DeletionStep::NotFound,
                    Some(DeletedResourceKind::Process) if live > 0 && drain => DeletionStep::Drain,
                    Some(DeletedResourceKind::Process) if live > 0 => {
                        DeletionStep::RejectLiveInstances
                    }
                    Some(_) => DeletionStep::Delete,
                };
                assert_eq!(
                    deletion_step(kind, live, drain),
                    expected,
                    "{kind:?} {live} {drain}"
                );
            }
        }
    }
}

/// #3209: a copy is a no-op once tombstoned, refuses retryably while the
/// partition drains, and otherwise follows `deletion_step` over the local
/// live count (it drains a process definition with live instances).
#[test]
fn distributed_step_is_exact_over_every_input() {
    for tombstoned in [false, true] {
        for draining in [false, true] {
            for kind in KINDS.into_iter().flatten() {
                for live in 0..3usize {
                    for drain in [false, true] {
                        // #3209: an unstamped (pre-#3209) copy deletes
                        // whatever is live, as the version that wrote it did.
                        let expected = if tombstoned {
                            DeletionStep::AlreadyDeleted
                        } else if !drain {
                            DeletionStep::Delete
                        } else if draining {
                            DeletionStep::StillDraining
                        } else if kind == DeletedResourceKind::Process && live > 0 {
                            DeletionStep::Drain
                        } else {
                            DeletionStep::Delete
                        };
                        assert_eq!(
                            distributed_step(tombstoned, draining, kind, live, drain),
                            expected,
                            "{tombstoned} {draining} {kind:?} {live} {drain}"
                        );
                    }
                }
            }
        }
    }
}

/// #3209: a draining deletion finalizes exactly when its last local instance
/// has ended, never twice, and the live count is read only while draining.
#[test]
fn finalize_step_is_exact_over_every_input() {
    for tombstoned in [false, true] {
        for draining in [false, true] {
            for live in 0..3usize {
                let expected = if tombstoned || !draining {
                    FinalizeStep::NotDraining
                } else if live > 0 {
                    FinalizeStep::Wait
                } else {
                    FinalizeStep::Finalize
                };
                assert_eq!(finalize_step(tombstoned, draining, live), expected);
            }
            assert_eq!(
                finalize_consults_live(tombstoned, draining),
                !tombstoned && draining
            );
        }
    }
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

/// #2279, #2447: the fence decision over every input up to a small bound. A
/// tombstone wins; a copy of a released or superseded attempt is stale; live
/// instances reject only an unstamped (pre-#3209) fence (a stamped one drains
/// them); a fence held for the same attempt is idempotent; and
/// otherwise the fence is installed. A fence never lapses: no input lifts it.
#[test]
fn fence_step_is_exact_over_every_input() {
    let helds = [None, Some(0u64), Some(1), Some(2), Some(3)];
    for tombstoned in [false, true] {
        for held in helds {
            for released in 0u64..4 {
                for attempt in 0u64..4 {
                    for (live, drain) in [(0usize, false), (1, false), (0, true), (2, true)] {
                        let step = fence_step(tombstoned, held, released, attempt, live, drain);
                        let superseded = held.is_some_and(|h| attempt < h);
                        let expected = if tombstoned {
                            FenceStep::AlreadyDeleted
                        } else if attempt != 0 && (attempt <= released || superseded) {
                            FenceStep::Stale
                        } else if !drain && live > 0 {
                            FenceStep::RejectLiveInstances
                        } else if held == Some(attempt) || (attempt == 0 && held.is_some()) {
                            FenceStep::AlreadyFenced
                        } else {
                            FenceStep::Fence
                        };
                        assert_eq!(
                            step, expected,
                            "{tombstoned} {held:?} {released} {attempt} {live} {drain}"
                        );
                        assert_eq!(
                            fence_consults_live(tombstoned, held, released, attempt, drain),
                            fence_step(tombstoned, held, released, attempt, 1, drain)
                                == FenceStep::RejectLiveInstances
                        );
                        if drain {
                            assert!(!fence_consults_live(
                                tombstoned, held, released, attempt, drain
                            ));
                        }
                        // Never installs over a newer attempt, and never
                        // re-installs a released one.
                        if step == FenceStep::Fence {
                            assert!(attempt == 0 || attempt > released);
                            assert!(held.is_none_or(|h| attempt >= h));
                        }
                    }
                }
            }
        }
    }
    assert!(creation_fenced(true, false));
    assert!(creation_fenced(false, true));
    assert!(!creation_fenced(false, false));
}

/// #2447: releases are attempt-scoped. A legacy release lifts any held fence;
/// an attempt release emits once per new attempt (raising the high-water mark
/// even with no fence held) and lifts only its own attempt's fence.
#[test]
fn release_is_attempt_scoped_over_every_input() {
    let helds = [None, Some(0u64), Some(1), Some(2), Some(3)];
    for held in helds {
        for released in 0u64..4 {
            for attempt in 0u64..4 {
                let emits = release_emits(held, released, attempt);
                let expected = if attempt == 0 {
                    held.is_some()
                } else {
                    attempt > released || held.is_some_and(|h| h == 0 || h == attempt)
                };
                assert_eq!(emits, expected, "{held:?} {released} {attempt}");
                let lifts = release_lifts(held, attempt);
                let expected = held.is_some_and(|h| attempt == 0 || h == 0 || h == attempt);
                assert_eq!(lifts, expected, "{held:?} {attempt}");
            }
        }
    }
}

/// #2487: the cleanup intent over every kind, live count and flag, against
/// explicit per-kind expectations (not derived from `has_deletable_history`).
#[test]
fn cleanup_intent_is_exact_for_every_kind() {
    for kind in KINDS {
        for live in 0..4usize {
            for delete_history in [false, true] {
                for drain in [false, true] {
                    let rejected = !drain && live > 0;
                    let expected = delete_history
                        && !(rejected && kind == Some(DeletedResourceKind::Process))
                        && match kind {
                            None => false,
                            Some(DeletedResourceKind::Process) => true,
                            Some(DeletedResourceKind::DecisionRequirements) => true,
                            Some(DeletedResourceKind::Form)
                            | Some(DeletedResourceKind::Resource) => false,
                        };
                    assert_eq!(
                        deletion_records_cleanup_intent(kind, live, delete_history, drain),
                        expected,
                        "{kind:?} {live} {delete_history} {drain}"
                    );
                }
            }
        }
    }
}

/// #2447: a new attempt is above every attempt fenced or released, and the
/// deciding command is refused only after an abort (released, none held).
#[test]
fn attempts_increase_and_an_aborted_attempt_refuses_the_decision() {
    for held in [None, Some(0u64), Some(1), Some(5)] {
        for released in [0u64, 1, 4, 7] {
            let next = next_attempt(held, released);
            assert!(next > released, "{held:?} {released}");
            assert!(held.is_none_or(|h| next > h), "{held:?} {released}");
            assert_eq!(
                fence_step(false, held, released, next, 0, true),
                FenceStep::Fence,
                "a fresh attempt is never stale"
            );
        }
    }
    assert_eq!(next_attempt(Some(u64::MAX), 0), u64::MAX);
    // Legacy, attempt-less deciding entries.
    assert!(decide_admitted(Some(0), 0, 0));
    assert!(decide_admitted(Some(4), 3, 0));
    assert!(decide_admitted(None, 0, 0));
    assert!(!decide_admitted(None, 3, 0));
    // Attempt-bound: only while its own attempt's fence is held.
    assert!(decide_admitted(Some(2), 1, 2));
    assert!(
        !decide_admitted(Some(2), 1, 1),
        "aborted attempt under a newer one"
    );
    assert!(!decide_admitted(None, 1, 1), "aborted attempt");
    assert!(
        !decide_admitted(Some(0), 0, 1),
        "legacy fence is not this attempt's"
    );
    assert!(!decide_admitted(None, 0, 1));
}

/// #2447: the release-outbox kernels over every small input, against
/// closed-form oracles (the Kani harness `resource_deletion_release_outbox_exact`
/// proves the same over all `u64`s).
#[test]
fn release_outbox_kernels_over_every_input() {
    let helds = [None, Some(0), Some(1), Some(2), Some(3)];
    for held in helds {
        for released in 0..4 {
            for through in 0..4 {
                let lifts = release_through_lifts(held, through);
                assert_eq!(lifts, matches!(held, Some(h) if h <= through));
                let emits = release_through_emits(held, released, through);
                assert_eq!(emits, through != 0 && (through > released || lifts));
                let held_after = if lifts { None } else { held };
                assert!(!release_through_emits(
                    held_after,
                    released.max(through),
                    through
                ));
            }
        }
    }
    // Held attempt 1 while the watermark has advanced to 2: a release through
    // 2 recovers the lost release of 1; a newer attempt 3 is never lifted.
    assert!(release_through_lifts(Some(1), 2));
    assert!(release_through_emits(Some(1), 2, 2));
    assert!(!release_through_lifts(Some(3), 2));

    let entries = [
        None,
        Some(ReleaseOutboxEntry {
            through: 1,
            tombstone: false,
        }),
        Some(ReleaseOutboxEntry {
            through: 2,
            tombstone: true,
        }),
    ];
    for existing in entries {
        for through in 0..4 {
            for tombstone in [false, true] {
                let m = outbox_merge(existing, through, tombstone);
                assert!(m.through >= through && (m.tombstone || !tombstone));
                if let Some(e) = existing {
                    assert!(m.through >= e.through && (m.tombstone || !e.tombstone));
                }
                for a_through in 0..4 {
                    for a_tomb in [false, true] {
                        assert_eq!(
                            outbox_ack_clears(Some(m), a_through, a_tomb),
                            a_tomb || (!m.tombstone && m.through <= a_through)
                        );
                        assert!(!outbox_ack_clears(None, a_through, a_tomb));
                    }
                }
            }
        }
    }
    assert!(queues_releases(0, 1));
    assert!(!queues_releases(0, 0), "legacy decisions queue nothing");
    assert!(
        !queues_releases(1, 1),
        "only the deployment partition queues"
    );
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

/// #2432: `release_step` is pinned to the inline decision it replaced
/// (`!tombstoned && release_emits(..)`, then `queues_releases(..)`) over every
/// small input, and a tombstoned partition never releases: a release ordered
/// after the deciding entry cannot lift a fence without the deletion.
#[test]
fn release_step_matches_the_legacy_decision_and_the_tombstone_wins() {
    let helds = [None, Some(0), Some(1), Some(2), Some(3)];
    for partition in 0..3u64 {
        for tombstoned in [false, true] {
            for held in helds {
                for released in 0..4u64 {
                    for attempt in 0..4u64 {
                        let step = release_step(partition, tombstoned, held, released, attempt);
                        let legacy_emits = !tombstoned && release_emits(held, released, attempt);
                        let expected = if tombstoned {
                            ReleaseStep::Decided
                        } else if !legacy_emits {
                            ReleaseStep::NoOp
                        } else if queues_releases(partition, attempt) {
                            ReleaseStep::ReleaseAndQueue
                        } else {
                            ReleaseStep::Release
                        };
                        assert_eq!(
                            step, expected,
                            "{partition} {tombstoned} {held:?} {released} {attempt}"
                        );
                        let releases =
                            matches!(step, ReleaseStep::Release | ReleaseStep::ReleaseAndQueue);
                        assert_eq!(releases, legacy_emits);
                        assert!(!(tombstoned && releases));
                    }
                }
            }
        }
    }
}

/// #3273: only a drain-stamped `deleteHistory` deletion of a process
/// definition defers its history cleanup, exhaustively.
#[test]
fn defers_history_cleanup_is_exact() {
    for kind in KINDS.into_iter().flatten() {
        for delete_history in [false, true] {
            for drain in [false, true] {
                assert_eq!(
                    defers_history_cleanup(kind, delete_history, drain),
                    drain && delete_history && kind == DeletedResourceKind::Process,
                    "{kind:?} {delete_history} {drain}"
                );
                // A deferral always names a kind whose intent is recorded.
                if defers_history_cleanup(kind, delete_history, drain) {
                    assert!(records_cleanup_intent(kind, delete_history));
                }
            }
        }
    }
}

/// #3273: the deferred cleanup completes exactly when it is deferred, the
/// deployment partition holds the tombstone and no finalize is still owed.
#[test]
fn deferred_cleanup_step_is_exact_over_every_input() {
    for deferred in [false, true] {
        for tombstoned in [false, true] {
            for copy_owed in [false, true] {
                let expected = if !deferred {
                    DeferredCleanupStep::NotDeferred
                } else if tombstoned && !copy_owed {
                    DeferredCleanupStep::Complete
                } else {
                    DeferredCleanupStep::Wait
                };
                assert_eq!(
                    deferred_cleanup_step(deferred, tombstoned, copy_owed),
                    expected
                );
            }
        }
    }
}
