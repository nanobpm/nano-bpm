use super::*;

const ALL: [ExportingPhase; 3] = [
    ExportingPhase::Exporting,
    ExportingPhase::Paused,
    ExportingPhase::SoftPaused,
];

#[test]
fn only_exporting_acknowledges_and_only_paused_stops() {
    assert!(ExportingPhase::Exporting.exports() && ExportingPhase::Exporting.acknowledges());
    assert!(!ExportingPhase::Paused.exports() && !ExportingPhase::Paused.acknowledges());
    assert!(ExportingPhase::SoftPaused.exports() && !ExportingPhase::SoftPaused.acknowledges());
}

#[test]
fn phase_changes_iff_different() {
    for a in ALL {
        for b in ALL {
            assert_eq!(phase_changes(a, b), a != b);
        }
    }
}

#[test]
fn aggregate_is_single_phase_only_when_unanimous() {
    assert_eq!(aggregate(&[]), AggregatedExportingPhase::Exporting);
    // Exhaustive over every assignment of up to three partitions.
    for a in ALL {
        for b in ALL {
            for c in ALL {
                let got = aggregate(&[a, b, c]);
                if a == b && b == c {
                    let want = match a {
                        ExportingPhase::Exporting => AggregatedExportingPhase::Exporting,
                        ExportingPhase::Paused => AggregatedExportingPhase::Paused,
                        ExportingPhase::SoftPaused => AggregatedExportingPhase::SoftPaused,
                    };
                    assert_eq!(got, want);
                } else {
                    assert_eq!(got, AggregatedExportingPhase::Mixed);
                }
            }
        }
    }
}

#[test]
fn next_hold_lifts_on_resume_and_never_moves_forward_while_paused() {
    assert_eq!(next_hold(ExportingPhase::Exporting, Some(3), 9), None);
    assert_eq!(next_hold(ExportingPhase::Paused, None, 9), Some(9));
    assert_eq!(next_hold(ExportingPhase::SoftPaused, None, 9), Some(9));
    assert_eq!(next_hold(ExportingPhase::Paused, Some(3), 9), Some(3));
    assert_eq!(next_hold(ExportingPhase::SoftPaused, Some(3), 9), Some(3));
}

#[test]
fn compaction_watermark_never_exceeds_hold() {
    assert_eq!(compaction_watermark(10, None), 10);
    assert_eq!(compaction_watermark(10, Some(4)), 4);
    assert_eq!(compaction_watermark(3, Some(4)), 3);
}

/// #3427: `applies` ignores an older revision, always records a newer one,
/// never re-applies an equal nonzero revision, and falls back to
/// `phase_changes` only at the legacy revision 0.
#[test]
fn applies_orders_by_revision() {
    let all = [
        ExportingPhase::Exporting,
        ExportingPhase::Paused,
        ExportingPhase::SoftPaused,
    ];
    for a in all {
        for b in all {
            for cur in 0..4u64 {
                for rev in 0..4u64 {
                    let expected = if rev == cur {
                        rev == 0 && a != b
                    } else {
                        rev > cur
                    };
                    assert_eq!(applies(a, cur, b, rev), expected, "{a:?}@{cur} {b:?}@{rev}");
                }
            }
        }
    }
}
