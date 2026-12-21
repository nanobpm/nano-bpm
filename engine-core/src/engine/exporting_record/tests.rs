//! Exhaustive tests of the exporting-record kernels (#3971).
use super::*;

const PHASES: [ExportingPhase; 3] = [
    ExportingPhase::Exporting,
    ExportingPhase::Paused,
    ExportingPhase::SoftPaused,
];

fn holds() -> [Option<u64>; 4] {
    [None, Some(0), Some(4), Some(9)]
}

/// Every recorded state × phase × revision × exported position up to a bound:
/// a record applies exactly under the engine's request fence, never lowers
/// the revision, and an applied pause never moves an existing hold forward.
#[test]
fn record_phase_is_exhaustively_ordered() {
    for rec_phase in PHASES {
        for rec_rev in 0..4u64 {
            for hold in holds() {
                let recorded = RecordedPhase {
                    phase: rec_phase,
                    revision: rec_rev,
                    hold,
                };
                for phase in PHASES {
                    for revision in 0..4u64 {
                        for exported in 0..12u64 {
                            let got = record_phase(recorded, phase, revision, exported);
                            let fresh = revision > rec_rev
                                || (revision == rec_rev && (revision == 0 || phase == rec_phase));
                            match got {
                                PhaseRecord::Stale => assert!(!fresh),
                                PhaseRecord::Apply(next) => {
                                    assert!(fresh);
                                    assert_eq!(next.phase, phase);
                                    assert!(next.revision >= rec_rev);
                                    if revision > 0 && revision == rec_rev {
                                        // A replay keeps the recorded hold.
                                        assert_eq!(next.hold, hold);
                                    } else if revision > 0
                                        && (rec_rev == 0 || rec_phase == ExportingPhase::Exporting)
                                    {
                                        // Unordered legacy record, or a carried
                                        // legacy hold: a hold is kept.
                                        assert_eq!(
                                            next.hold,
                                            hold.or(next_hold(phase, hold, exported))
                                        );
                                    } else {
                                        assert_eq!(next.hold, next_hold(phase, hold, exported));
                                    }
                                    if phase != ExportingPhase::Exporting && hold.is_some() {
                                        assert_eq!(next.hold, hold);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The #3971 restart scenario: `SoftPaused` at revision 2 held at 4, the ack
/// advanced to 5, then a restart replays the older `Exporting` (revision 1)
/// before the pause. The stale resume is rejected and the replayed pause
/// keeps the original hold, so compaction never passes 4.
#[test]
fn stale_resume_replayed_before_a_pause_keeps_the_original_hold() {
    let mut rec = RecordedPhase::INITIAL;
    let PhaseRecord::Apply(r) = record_phase(rec, ExportingPhase::Exporting, 1, 3) else {
        panic!("resume applies");
    };
    rec = r;
    let PhaseRecord::Apply(r) = record_phase(rec, ExportingPhase::SoftPaused, 2, 4) else {
        panic!("pause applies");
    };
    rec = r;
    assert_eq!(rec.hold, Some(4));
    // Restart: the ack moved to 5; the tail replays rev 1 then rev 2.
    assert_eq!(
        record_phase(rec, ExportingPhase::Exporting, 1, 5),
        PhaseRecord::Stale
    );
    let PhaseRecord::Apply(r) = record_phase(rec, ExportingPhase::SoftPaused, 2, 5) else {
        panic!("replayed pause re-applies");
    };
    assert_eq!(r.hold, Some(4));
}

/// Upgrading a store written before #3971 (review r4999921281): its pause
/// was recorded without a revision (0), so an older revisioned `Exporting`
/// adoption marker restored at boot cannot be ordered against it. Applying it
/// must not lift the legacy hold, or the replayed pause would reinstall the
/// hold at the advanced cursor (5) instead of 4. A later ordered resume
/// (over a revisioned record) lifts it.
#[test]
fn legacy_pause_hold_survives_an_unordered_revisioned_resume() {
    let legacy = RecordedPhase {
        phase: ExportingPhase::SoftPaused,
        revision: 0,
        hold: Some(4),
    };
    let PhaseRecord::Apply(r) = record_phase(legacy, ExportingPhase::Exporting, 1, 5) else {
        panic!("a revisioned change over a legacy record applies");
    };
    assert_eq!(r.hold, Some(4));
    // Restoring the same marker again (review r5000055337) keeps the hold.
    let PhaseRecord::Apply(r) = record_phase(r, ExportingPhase::Exporting, 1, 5) else {
        panic!("a replayed marker re-applies");
    };
    assert_eq!(r.hold, Some(4));
    let PhaseRecord::Apply(r) = record_phase(r, ExportingPhase::SoftPaused, 2, 5) else {
        panic!("replayed pause applies");
    };
    assert_eq!(r.hold, Some(4));
    let PhaseRecord::Apply(r) = record_phase(r, ExportingPhase::Exporting, 3, 6) else {
        panic!("ordered resume applies");
    };
    assert_eq!(r.hold, None);
}

/// Distinct stale resumes on upgrade (review r5000173988): from a legacy
/// pause held at 4, restoring `Exporting/1` then `Exporting/2` then the
/// replayed `SoftPaused/3` must keep the original hold at 4, not lift it and
/// reinstall it at the advanced cursor. A carried legacy hold (an `Exporting`
/// record that still holds) stays until an ordered pause-then-resume lifts it.
#[test]
fn legacy_hold_survives_distinct_stale_resumes() {
    let legacy = RecordedPhase {
        phase: ExportingPhase::SoftPaused,
        revision: 0,
        hold: Some(4),
    };
    let mut rec = legacy;
    for (phase, rev) in [
        (ExportingPhase::Exporting, 1),
        (ExportingPhase::Exporting, 2),
        (ExportingPhase::SoftPaused, 3),
    ] {
        let PhaseRecord::Apply(r) = record_phase(rec, phase, rev, 5) else {
            panic!("newer revision applies");
        };
        assert_eq!(r.hold, Some(4));
        rec = r;
    }
    let PhaseRecord::Apply(r) = record_phase(rec, ExportingPhase::Exporting, 4, 6) else {
        panic!("ordered resume applies");
    };
    assert_eq!(r.hold, None);
}

/// Every input of `finish_reseeds`: markers are only cleared without a
/// reconcile on the remote route or with no state, and never while the local
/// tail is gated or the newest adoption is unbased.
#[test]
fn finish_reseeds_is_exhaustive() {
    for pending in [false, true] {
        for route in [FinishRoute::Local, FinishRoute::Redeliver] {
            for based in [false, true] {
                for gated in [false, true] {
                    for state in [false, true] {
                        let got = finish_reseeds(pending, route, based, gated, state);
                        let want = if !pending {
                            ReseedFinish::Nothing
                        } else if route == FinishRoute::Redeliver {
                            ReseedFinish::ClearAcked
                        } else if !based {
                            ReseedFinish::DeferUnbased
                        } else if gated {
                            ReseedFinish::DeferGatedTail
                        } else if state {
                            ReseedFinish::ReconcileAndClear
                        } else {
                            ReseedFinish::Clear
                        };
                        assert_eq!(got, want);
                    }
                }
            }
        }
    }
}
