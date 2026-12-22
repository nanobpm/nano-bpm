//! Kani harnesses for the pure resource-deletion kernel (#1954). See
//! `formal/kani/README.md`.
use super::*;

/// Over every kind and live-instance count: a missing key is never deleted,
/// a process definition with live instances drains under a stamped command
/// and is rejected under an unstamped (pre-#3209) one, and everything else is
/// deleted. `cover!`s keep all four steps non-vacuous.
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
    let drain: bool = kani::any();
    let step = deletion_step(kind, live, drain);
    let busy = kind == Some(DeletedResourceKind::Process) && live > 0;
    assert!((step == DeletionStep::NotFound) == kind.is_none());
    assert!((step == DeletionStep::Drain) == (busy && drain));
    assert!((step == DeletionStep::RejectLiveInstances) == (busy && !drain));
    kani::cover!(step == DeletionStep::NotFound);
    kani::cover!(step == DeletionStep::Drain);
    kani::cover!(step == DeletionStep::RejectLiveInstances);
    kani::cover!(step == DeletionStep::Delete);
}

/// A per-partition copy never answers not-found, is a no-op exactly when the
/// tombstone is already present, refuses retryably exactly while the
/// partition drains (so the outbox acknowledges only a finalized copy,
/// #3209), and drains exactly a process definition with local live instances.
/// An unstamped (pre-#3209) copy keeps the legacy semantics: it deletes.
#[kani::proof]
fn resource_deletion_distributed_step_is_idempotent() {
    let tombstoned: bool = kani::any();
    let draining: bool = kani::any();
    let process: bool = kani::any();
    let kind = if process {
        DeletedResourceKind::Process
    } else {
        DeletedResourceKind::Form
    };
    let live: usize = kani::any();
    let drain: bool = kani::any();
    let step = distributed_step(tombstoned, draining, kind, live, drain);
    assert!(step != DeletionStep::NotFound);
    assert!(step != DeletionStep::RejectLiveInstances);
    assert!((step == DeletionStep::AlreadyDeleted) == tombstoned);
    assert!((step == DeletionStep::StillDraining) == (!tombstoned && drain && draining));
    assert!(
        (step == DeletionStep::Drain) == (!tombstoned && drain && !draining && process && live > 0)
    );
    kani::cover!(step == DeletionStep::Delete);
    kani::cover!(step == DeletionStep::Drain);
    kani::cover!(step == DeletionStep::StillDraining);
    kani::cover!(step == DeletionStep::AlreadyDeleted);
}

/// #3209: a draining deletion finalizes exactly when no local instance is
/// live and the tombstone is absent, so a definition is never removed under
/// a live instance and never finalized twice; the live count is consulted
/// exactly when it can change the decision.
#[kani::proof]
fn resource_deletion_finalize_step_exact() {
    let tombstoned: bool = kani::any();
    let draining: bool = kani::any();
    let live: usize = kani::any();
    let step = finalize_step(tombstoned, draining, live);
    assert!((step == FinalizeStep::Finalize) == (!tombstoned && draining && live == 0));
    assert!((step == FinalizeStep::Wait) == (!tombstoned && draining && live > 0));
    assert!(finalize_consults_live(tombstoned, draining) == (!tombstoned && draining));
    kani::cover!(step == FinalizeStep::NotDraining);
    kani::cover!(step == FinalizeStep::Wait);
    kani::cover!(step == FinalizeStep::Finalize);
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

/// The cross-partition start fence (#2279, #2447): a tombstoned partition is
/// never fenced, live instances reject only an unstamped (pre-#3209) fence (a
/// stamped one drains them, #3209), a held fence of the same attempt is
/// idempotent, and
/// a copy of a released or superseded attempt never (re-)installs a fence.
#[kani::proof]
fn resource_deletion_fence_step_exact() {
    let tombstoned: bool = kani::any();
    let has_held: bool = kani::any();
    let held_attempt: u64 = kani::any();
    let held = if has_held { Some(held_attempt) } else { None };
    let released: u64 = kani::any();
    let attempt: u64 = kani::any();
    let live: usize = kani::any();
    let drain: bool = kani::any();
    let step = fence_step(tombstoned, held, released, attempt, live, drain);
    let stale = attempt != 0 && (attempt <= released || (has_held && attempt < held_attempt));
    let reject = !drain && live > 0;
    assert!((step == FenceStep::AlreadyDeleted) == tombstoned);
    assert!((step == FenceStep::Stale) == (!tombstoned && stale));
    assert!((step == FenceStep::RejectLiveInstances) == (!tombstoned && !stale && reject));
    let same = has_held && (held_attempt == attempt || attempt == 0);
    assert!((step == FenceStep::AlreadyFenced) == (!tombstoned && !stale && !reject && same));
    assert!((step == FenceStep::Fence) == (!tombstoned && !stale && !reject && !same));
    assert!(
        fence_consults_live(tombstoned, held, released, attempt, drain)
            == (!drain && !tombstoned && !stale)
    );
    kani::cover!(step == FenceStep::RejectLiveInstances);
    kani::cover!(step == FenceStep::AlreadyDeleted);
    kani::cover!(step == FenceStep::Stale);
    kani::cover!(step == FenceStep::AlreadyFenced);
    kani::cover!(step == FenceStep::Fence);
}

/// #2447: an attempt-scoped release never lifts another attempt's fence, a
/// newer release always records itself (so a delayed fence copy of it is
/// stale), a fresh attempt is above everything fenced or released (so it is
/// never stale), and an aborted attempt refuses the deciding command.
#[kani::proof]
fn resource_deletion_fence_attempts_exact() {
    let has_held: bool = kani::any();
    let held_attempt: u64 = kani::any();
    let held = if has_held { Some(held_attempt) } else { None };
    let released: u64 = kani::any();
    let attempt: u64 = kani::any();
    let lifts = release_lifts(held, attempt);
    assert!(lifts == (has_held && (attempt == 0 || held_attempt == 0 || held_attempt == attempt)));
    if attempt != 0 && attempt > released {
        assert!(release_emits(held, released, attempt));
    }
    // A release that lifts the held fence always emits, even below the
    // released watermark (fence(1), release(2), release(1)).
    if lifts {
        assert!(release_emits(held, released, attempt));
    }
    if attempt != 0 && attempt <= released && !lifts {
        assert!(!release_emits(held, released, attempt));
    }
    if attempt != 0 && attempt <= released {
        assert!(fence_step(false, held, released, attempt, 0, true) == FenceStep::Stale);
    }
    kani::assume(released < u64::MAX && held_attempt < u64::MAX);
    let next = next_attempt(held, released);
    assert!(next > released);
    assert!(!has_held || next > held_attempt);
    assert!(fence_step(false, held, released, next, 0, true) == FenceStep::Fence);
    let decide_attempt: u64 = kani::any();
    let admitted = decide_admitted(held, released, decide_attempt);
    if decide_attempt != 0 {
        // An attempt-bound deciding entry needs its own fence held.
        assert!(admitted == (held == Some(decide_attempt)));
    } else {
        assert!(admitted == (held.is_some() || released == 0));
    }
    kani::cover!(decide_attempt != 0 && !admitted && held.is_some());
    kani::cover!(has_held && attempt != 0 && !lifts);
    kani::cover!(lifts && attempt != 0 && attempt <= released);
    kani::cover!(has_held && lifts);
}

/// #2447: the release outbox and the monotone release. A release through a
/// watermark lifts exactly the fences at or below it (never a newer
/// attempt's) and emits only when it changes something; queued entries only
/// strengthen (watermark rises, tombstone sticky); an acknowledgement clears
/// an entry exactly when it covers it, so a late lower or release-only
/// acknowledgement never drops an owed deletion copy or a higher release.
#[kani::proof]
fn resource_deletion_release_outbox_exact() {
    let held: Option<u64> = kani::any();
    let released: u64 = kani::any();
    let through: u64 = kani::any();
    let lifts = release_through_lifts(held, through);
    assert!(lifts == matches!(held, Some(h) if h <= through));
    let emits = release_through_emits(held, released, through);
    if emits {
        assert!(through != 0 && (through > released || lifts));
    }
    // Idempotent: after applying, a repeat emits nothing.
    let held_after = if lifts { None } else { held };
    let released_after = if through > released {
        through
    } else {
        released
    };
    assert!(!release_through_emits(held_after, released_after, through));

    let existing: Option<ReleaseOutboxEntry> = if kani::any() {
        Some(ReleaseOutboxEntry {
            through: kani::any(),
            tombstone: kani::any(),
        })
    } else {
        None
    };
    let q_through: u64 = kani::any();
    let q_tomb: bool = kani::any();
    let merged = outbox_merge(existing, q_through, q_tomb);
    assert!(merged.through >= q_through);
    assert!(merged.tombstone || !q_tomb);
    if let Some(e) = existing {
        assert!(merged.through >= e.through);
        assert!(merged.tombstone || !e.tombstone);
    }
    let a_through: u64 = kani::any();
    let a_tomb: bool = kani::any();
    let clears = outbox_ack_clears(Some(merged), a_through, a_tomb);
    assert!(clears == (a_tomb || (!merged.tombstone && merged.through <= a_through)));
    assert!(!outbox_ack_clears(None, a_through, a_tomb));
    kani::cover!(lifts && emits);
    kani::cover!(!lifts && emits);
    kani::cover!(clears);
    kani::cover!(!clears && merged.tombstone);
}

/// The durable `deleteHistory` cleanup intent (#2280, #2306, #2487), over all
/// four resource kinds (and an unclassified key), any live-instance count and
/// both flag values: the intent is recorded iff the deletion is committed,
/// asked for it and the kind has deletable history (process, DRD); it is never
/// recorded for a form or generic resource. A process definition with live
/// instances drains (#3209) and records the intent when it finalizes. The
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
    let drain: bool = kani::any();
    let committed = matches!(
        deletion_step(kind, live, drain),
        DeletionStep::Delete | DeletionStep::Drain
    );
    let intent = deletion_records_cleanup_intent(kind, live, delete_history, drain);
    let history_kind = matches!(
        kind,
        Some(DeletedResourceKind::Process) | Some(DeletedResourceKind::DecisionRequirements)
    );
    assert!(intent == (committed && delete_history && history_kind));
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
    kani::cover!(intent && kind == Some(DeletedResourceKind::Process) && live > 0);
    kani::cover!(!intent && delete_history && kind.is_none());
}

/// #2432: a release is decided against the log's own state. On a
/// tombstoned partition it is always `Decided` (never releases, never
/// queues), so an abort ordered after the deciding entry lifts no fence;
/// otherwise it releases exactly when `release_emits`, and queues the owed
/// releases only on the deployment partition for an attempt-bound release.
#[kani::proof]
fn resource_deletion_release_step_tombstone_wins() {
    let partition: u64 = kani::any();
    let tombstoned: bool = kani::any();
    let held: Option<u64> = kani::any();
    let released: u64 = kani::any();
    let attempt: u64 = kani::any();
    let step = release_step(partition, tombstoned, held, released, attempt);
    let releases = matches!(step, ReleaseStep::Release | ReleaseStep::ReleaseAndQueue);
    if tombstoned {
        assert!(step == ReleaseStep::Decided);
    } else {
        assert!(step != ReleaseStep::Decided);
        assert!(releases == release_emits(held, released, attempt));
    }
    if step == ReleaseStep::ReleaseAndQueue {
        assert!(partition == 0 && attempt != 0);
    }
    kani::cover!(step == ReleaseStep::Decided);
    kani::cover!(step == ReleaseStep::NoOp);
    kani::cover!(step == ReleaseStep::Release);
    kani::cover!(step == ReleaseStep::ReleaseAndQueue);
}

/// #3273: a deferred history cleanup completes only once the drain is
/// finalized everywhere (tombstone on the deployment partition, no finalize
/// owed in the outbox), and a deferral is recorded only for a drain-stamped
/// `deleteHistory` process deletion, whose history intent the finalize
/// records. `cover!`s keep every step reachable.
#[kani::proof]
fn resource_deletion_deferred_cleanup_waits_for_drain() {
    let deferred: bool = kani::any();
    let tombstoned: bool = kani::any();
    let copy_owed: bool = kani::any();
    let step = deferred_cleanup_step(deferred, tombstoned, copy_owed);
    if step == DeferredCleanupStep::Complete {
        assert!(deferred && tombstoned && !copy_owed);
    }
    assert!((step == DeferredCleanupStep::NotDeferred) == !deferred);
    let delete_history: bool = kani::any();
    let drain: bool = kani::any();
    let kind = if kani::any() {
        DeletedResourceKind::Process
    } else {
        DeletedResourceKind::DecisionRequirements
    };
    if defers_history_cleanup(kind, delete_history, drain) {
        assert!(drain && records_cleanup_intent(kind, delete_history));
    }
    kani::cover!(step == DeferredCleanupStep::NotDeferred);
    kani::cover!(step == DeferredCleanupStep::Wait && tombstoned);
    kani::cover!(step == DeferredCleanupStep::Wait && !tombstoned);
    kani::cover!(step == DeferredCleanupStep::Complete);
    kani::cover!(defers_history_cleanup(kind, delete_history, drain));
}
