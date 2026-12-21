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

/// `adopt_engine_revision` adopts exactly for a legacy pause under a paused
/// recovered engine state, taking the engine phase, and never touches the hold.
#[test]
fn adopt_engine_revision_is_exhaustive() {
    for rec_phase in PHASES {
        for rec_rev in 0..3u64 {
            for hold in holds() {
                let recorded = RecordedPhase {
                    phase: rec_phase,
                    revision: rec_rev,
                    hold,
                };
                for phase in PHASES {
                    for revision in 0..3u64 {
                        let got = adopt_engine_revision(recorded, phase, revision);
                        assert_eq!(got.hold, hold);
                        let adopts =
                            rec_rev == 0 && revision > 0 && rec_phase != ExportingPhase::Exporting;
                        let same = phase == rec_phase;
                        let want_rev = match (adopts, same) {
                            (false, _) => rec_rev,
                            (true, true) => revision,
                            (true, false) => revision - 1,
                        };
                        assert_eq!(got.revision, want_rev);
                        assert_eq!(got.phase, if adopts && same { phase } else { rec_phase });
                    }
                }
            }
        }
    }
}

/// The upgrade from a revision-0 hold (#3971 review): a legacy `SoftPaused`
/// hold at 4, a recovered engine at `SoftPaused/3`, and a replayed older
/// cycle `SoftPaused/1, Exporting/2, SoftPaused/3` at cursor 5. With the
/// revision reconstructed at boot the hold stays at 4 throughout; without it
/// the stale resume lifts it and the replayed pause reinstalls it at 5.
#[test]
fn legacy_hold_survives_a_replayed_older_cycle_once_the_revision_is_adopted() {
    let legacy = RecordedPhase {
        phase: ExportingPhase::SoftPaused,
        revision: 0,
        hold: Some(4),
    };
    let replay = [
        (ExportingPhase::SoftPaused, 1),
        (ExportingPhase::Exporting, 2),
        (ExportingPhase::SoftPaused, 3),
    ];
    let run = |mut rec: RecordedPhase| {
        for (phase, revision) in replay {
            if let PhaseRecord::Apply(next) = record_phase(rec, phase, revision, 5) {
                rec = next;
            }
            assert_eq!(rec.hold, Some(4), "{phase:?}/{revision}");
        }
        rec
    };
    let adopted = adopt_engine_revision(legacy, ExportingPhase::SoftPaused, 3);
    assert_eq!(adopted.revision, 3);
    assert_eq!(run(adopted).hold, Some(4));
    // Red without the adoption: the unordered replay moves the hold forward.
    let mut rec = legacy;
    let mut seen = Vec::new();
    for (phase, revision) in replay {
        if let PhaseRecord::Apply(next) = record_phase(rec, phase, revision, 5) {
            rec = next;
        }
        seen.push(rec.hold);
    }
    assert_eq!(seen, [Some(4), None, Some(5)]);
    // A later live resume (an ordered, newer revision) still lifts it.
    match record_phase(adopted, ExportingPhase::Exporting, 4, 5) {
        PhaseRecord::Apply(next) => assert_eq!(next.hold, None),
        PhaseRecord::Stale => panic!("a newer resume applies"),
    }
}

/// Review r5000937426: a legacy `SoftPaused/0` hold under a recovered engine
/// at `Paused/4` keeps its hold through the replayed
/// `SoftPaused/1, Exporting/2, SoftPaused/3, Paused/4` tail.
#[test]
fn legacy_pause_adopts_a_differing_engine_pause() {
    let legacy = RecordedPhase {
        phase: ExportingPhase::SoftPaused,
        revision: 0,
        hold: Some(4),
    };
    let mut r = adopt_engine_revision(legacy, ExportingPhase::Paused, 4);
    assert_eq!(r.phase, ExportingPhase::SoftPaused);
    assert_eq!(r.revision, 3);
    for (phase, rev) in [
        (ExportingPhase::SoftPaused, 1),
        (ExportingPhase::Exporting, 2),
        (ExportingPhase::SoftPaused, 3),
        (ExportingPhase::Paused, 4),
    ] {
        if let PhaseRecord::Apply(next) = record_phase(r, phase, rev, 5) {
            r = next;
        }
        assert_eq!(r.hold, Some(4));
    }
    assert_eq!((r.phase, r.revision), (ExportingPhase::Paused, 4));
}

/// Review r5001294826: a legacy `SoftPaused/0` record under a recovered
/// engine `Paused/4` keeps its soft phase (the gate must not start
/// hard-paused ahead of the queued data before the pause event), stays
/// ordered (older replays are stale), and the tail's `Paused/4` still
/// applies at its own event while keeping the legacy hold.
#[test]
fn differing_pause_kind_keeps_the_recorded_phase_until_the_engine_change_replays() {
    let legacy = RecordedPhase {
        phase: ExportingPhase::SoftPaused,
        revision: 0,
        hold: Some(4),
    };
    let rec = adopt_engine_revision(legacy, ExportingPhase::Paused, 4);
    assert_eq!(rec.phase, ExportingPhase::SoftPaused);
    assert_eq!(rec.revision, 3);
    assert_eq!(rec.hold, Some(4));
    assert_eq!(
        record_phase(rec, ExportingPhase::Exporting, 2, 5),
        PhaseRecord::Stale
    );
    match record_phase(rec, ExportingPhase::Paused, 4, 5) {
        PhaseRecord::Apply(next) => {
            assert_eq!(next.phase, ExportingPhase::Paused);
            assert_eq!(next.revision, 4);
            assert_eq!(next.hold, Some(4));
        }
        other => panic!("Paused/4 must apply, got {other:?}"),
    }
}

/// Review r5002704875: a resume committed before the upgrade but not yet
/// exported. The store holds a legacy `SoftPaused/0, hold=4` (the pause in
/// the acknowledged prefix), the recovered engine is `Exporting/4`, and the
/// tail holds only that resume. Replaying it must release the hold, and a
/// later pause/resume cycle must behave normally (no pinned compaction).
#[test]
fn resume_only_tail_releases_a_legacy_hold_after_adoption() {
    let legacy = RecordedPhase {
        phase: ExportingPhase::SoftPaused,
        revision: 0,
        hold: Some(4),
    };
    // Red without the adoption: the resume keeps the unordered legacy hold.
    match record_phase(legacy, ExportingPhase::Exporting, 4, 5) {
        PhaseRecord::Apply(next) => assert_eq!(next.hold, Some(4)),
        PhaseRecord::Stale => panic!("a revisioned change over legacy applies"),
    }
    let rec = adopt_engine_revision(legacy, ExportingPhase::Exporting, 4);
    assert_eq!(rec.phase, ExportingPhase::SoftPaused);
    assert_eq!(rec.revision, 3);
    assert_eq!(rec.hold, Some(4));
    // Older replays are still stale.
    assert_eq!(
        record_phase(rec, ExportingPhase::Exporting, 2, 5),
        PhaseRecord::Stale
    );
    let rec = match record_phase(rec, ExportingPhase::Exporting, 4, 5) {
        PhaseRecord::Apply(next) => next,
        PhaseRecord::Stale => panic!("the tail's resume must apply"),
    };
    assert_eq!(
        (rec.phase, rec.revision, rec.hold),
        (ExportingPhase::Exporting, 4, None)
    );
}
