//! Kani harness for the pure exporting-phase kernel (#3276). See
//! `formal/kani/README.md`.
use super::*;

fn any_phase() -> ExportingPhase {
    match kani::any::<u8>() % 3 {
        0 => ExportingPhase::Exporting,
        1 => ExportingPhase::Paused,
        _ => ExportingPhase::SoftPaused,
    }
}

/// `compaction_watermark` never panics, never exceeds the exported position,
/// and never exceeds a recorded hold. `cover!`s keep the held and unheld
/// branches non-vacuous.
#[kani::proof]
fn exporting_phase_watermark_respects_hold() {
    let exported: u64 = kani::any();
    let held: bool = kani::any();
    let h: u64 = kani::any();
    let hold = if held { Some(h) } else { None };
    let w = compaction_watermark(exported, hold);
    assert!(w <= exported);
    if held {
        assert!(w <= h);
    } else {
        assert!(w == exported);
    }
    kani::cover!(held && h < exported);
    kani::cover!(!held);
}

/// `aggregate` over up to three partitions is a single phase exactly when
/// they are unanimous, else `Mixed`; a pause is never reported unless every
/// partition is paused. `cover!`s keep the unanimous and mixed branches
/// non-vacuous.
#[kani::proof]
#[kani::unwind(4)]
fn exporting_phase_aggregate_is_unanimous() {
    let phases = [any_phase(), any_phase(), any_phase()];
    let n: usize = kani::any();
    kani::assume(n <= 3);
    let got = aggregate(&phases[..n]);
    let mut unanimous = true;
    let mut i = 1;
    while i < n {
        if phases[i] != phases[0] {
            unanimous = false;
        }
        i += 1;
    }
    if !unanimous {
        assert!(got == AggregatedExportingPhase::Mixed);
    } else {
        assert!(got != AggregatedExportingPhase::Mixed);
    }
    if got == AggregatedExportingPhase::Paused {
        assert!(n > 0 && phases[0] == ExportingPhase::Paused);
    }
    kani::cover!(unanimous && n == 3 && phases[0] == ExportingPhase::Paused);
    kani::cover!(!unanimous);
}

/// #3427: `applies` never accepts a revision older than the applied one and
/// always accepts a newer one, over the full `u64` range. `cover!`s keep the
/// stale, newer and equal branches non-vacuous.
#[kani::proof]
fn exporting_phase_revision_is_monotonic() {
    let current = any_phase();
    let requested = any_phase();
    let cur: u64 = kani::any();
    let rev: u64 = kani::any();
    let ok = applies(current, cur, requested, rev);
    if rev < cur {
        assert!(!ok);
    }
    if rev > cur {
        assert!(ok);
    }
    if rev == cur {
        assert!(ok == (rev == 0 && current != requested));
    }
    kani::cover!(rev < cur);
    kani::cover!(rev > cur && current == requested);
    kani::cover!(rev == cur && ok);
    kani::cover!(rev == cur && rev != 0 && current != requested);
}
