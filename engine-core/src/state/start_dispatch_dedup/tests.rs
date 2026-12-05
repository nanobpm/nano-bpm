//! Exhaustive tests of the start-dispatch dedup kernel (#2501) and of its
//! protocol model (the Kani harness's subject).
use super::model::{key, Model, Op, N};
use super::*;

#[test]
fn gate_is_exact_over_a_small_domain() {
    for dk in 0..5u64 {
        for ack in [false, true] {
            for recorded in [false, true] {
                for wm in 0..5u64 {
                    let dup = dk != 0 && (recorded || (ack && dk < wm));
                    let expected = if dup {
                        DispatchGate::Duplicate
                    } else {
                        DispatchGate::Fresh
                    };
                    assert_eq!(dispatch_gate(dk, ack, recorded, wm), expected);
                }
            }
        }
    }
}

#[test]
fn low_watermark_is_the_smallest_other_pending_or_next() {
    assert_eq!(low_watermark(&[], 3, 9), 9);
    assert_eq!(low_watermark(&[3], 3, 9), 9);
    assert_eq!(low_watermark(&[2, 3, 5], 3, 9), 2);
    assert_eq!(low_watermark(&[5, 3], 3, 9), 5);
}

#[test]
fn legacy_settlement_unpins_and_watermarks_only_rise() {
    assert!(settles(7, 0, 0));
    assert!(!settles(7, 7, 7));
    assert!(settles(7, 8, 8));
    assert_eq!(raise(5, 3), 5);
    assert_eq!(raise(3, 5), 5);
    assert!(!settlement_changes(false, 1, 9, 0));
    assert!(settlement_changes(true, 5, 3, 0), "raises the watermark");
    assert!(
        !settlement_changes(true, 5, 3, 3),
        "neither unpins nor raises"
    );
}

/// The Kani property, checked over every op sequence up to a longer bound
/// than the harness's.
#[test]
fn model_starts_each_dispatch_at_most_once() {
    fn walk(m: Model, depth: usize, covered_late: &mut bool) {
        for i in 0..N {
            assert!(m.starts[i] <= 1, "{m:?}");
            if m.starts[i] == 1 && !m.recorded[i] {
                assert!(key(i) < m.watermark, "{m:?}");
            }
        }
        if depth == 0 {
            return;
        }
        for op in Op::ALL {
            let mut next = m;
            if next.step(op) {
                if let Op::Deliver(i) = op {
                    *covered_late |= m.acked[i] != 0 && !m.recorded[i];
                }
                walk(next, depth - 1, covered_late);
            }
        }
    }
    let mut late = false;
    walk(Model::new(), 8, &mut late);
    assert!(late, "a late duplicate after eviction was explored");
}
