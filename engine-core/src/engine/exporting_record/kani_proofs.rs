//! Kani harnesses for the exporting-record kernels (#3971). See
//! `formal/kani/README.md`.
use super::*;

fn any_phase() -> ExportingPhase {
    match kani::any::<u8>() % 3 {
        0 => ExportingPhase::Exporting,
        1 => ExportingPhase::Paused,
        _ => ExportingPhase::SoftPaused,
    }
}

/// `record_phase` never panics, never lowers the recorded revision, rejects
/// every strictly older revision, and never moves an existing pause hold
/// forward, never lifts a legacy (revision 0) hold on a revisioned
/// change, and keeps the recorded hold on an equal-revision replay. `cover!`s keep the stale and held-apply branches non-vacuous.
#[kani::proof]
fn exporting_record_is_ordered() {
    let held: bool = kani::any();
    let h: u64 = kani::any();
    let recorded = RecordedPhase {
        phase: any_phase(),
        revision: kani::any(),
        hold: if held { Some(h) } else { None },
    };
    let phase = any_phase();
    let revision: u64 = kani::any();
    let exported: u64 = kani::any();
    match record_phase(recorded, phase, revision, exported) {
        PhaseRecord::Stale => {
            assert!(revision <= recorded.revision);
            kani::cover!(revision < recorded.revision);
        }
        PhaseRecord::Apply(next) => {
            assert!(revision >= recorded.revision);
            assert!(next.revision == revision);
            if revision > 0 && revision == recorded.revision {
                // A replay of the recorded request keeps its hold verbatim.
                assert!(next.hold == recorded.hold);
                kani::cover!(held && phase == ExportingPhase::Exporting);
            } else if held
                && revision > 0
                && (recorded.revision == 0 || recorded.phase == ExportingPhase::Exporting)
            {
                // An unordered (or carried) legacy hold is never lifted or moved.
                assert!(next.hold == Some(h));
                kani::cover!(phase == ExportingPhase::Exporting);
            } else if phase == ExportingPhase::Exporting {
                assert!(next.hold.is_none());
            } else if held {
                assert!(next.hold == Some(h));
                kani::cover!(exported > h);
            } else {
                assert!(next.hold == Some(exported));
            }
        }
    }
}

/// `finish_reseeds` never clears a local marker without a reconcile while
/// the tail is gated or the newest adoption is unbased. A `cover!` keeps the
/// gated deferral non-vacuous.
#[kani::proof]
fn reseed_finish_never_reconciles_ahead_of_the_gate() {
    let pending: bool = kani::any();
    let route = if kani::any() {
        FinishRoute::Local
    } else {
        FinishRoute::Redeliver
    };
    let based: bool = kani::any();
    let gated: bool = kani::any();
    let state: bool = kani::any();
    let got = finish_reseeds(pending, route, based, gated, state);
    if route == FinishRoute::Local && pending && (gated || !based) {
        assert!(got == ReseedFinish::DeferGatedTail || got == ReseedFinish::DeferUnbased);
    }
    kani::cover!(got == ReseedFinish::DeferGatedTail);
}

/// `adopt_engine_revision` never panics, never changes the hold, never lowers
/// the revision, and only adopts (phase and revision) over a legacy
/// (revision 0) pause under a paused engine (keeping a differing recorded
/// pause kind just below the engine's change). A `cover!` keeps adoption non-vacuous.
#[kani::proof]
fn exporting_record_adopts_only_legacy_pauses() {
    let held: bool = kani::any();
    let h: u64 = kani::any();
    let recorded = RecordedPhase {
        phase: any_phase(),
        revision: kani::any(),
        hold: if held { Some(h) } else { None },
    };
    let phase = any_phase();
    let revision: u64 = kani::any();
    let got = adopt_engine_revision(recorded, phase, revision);
    assert!(got.hold == recorded.hold);
    assert!(got.revision >= recorded.revision);
    if got.revision == recorded.revision {
        assert!(got.phase == recorded.phase);
    } else {
        assert!(recorded.revision == 0);
        assert!(recorded.phase != ExportingPhase::Exporting);
        assert!(phase != ExportingPhase::Exporting);
        // A differing pause kind keeps the recorded phase, one below the
        // engine's change, so that change still applies at its event.
        if phase == recorded.phase {
            assert!(got.revision == revision);
        } else {
            assert!(got.phase == recorded.phase && got.revision < revision);
        }
        kani::cover!(held);
    }
}
