//! Kani harnesses for the start-dispatch dedup kernel (#2501). See
//! `formal/kani/README.md`.
use super::model::{Model, Op, N};
use super::*;

/// Exactly-once start under in-flight copies: over every sequence of
/// `STEPS` protocol steps — a copy of any dispatch may land at any step,
/// including after its receipt, acknowledgement, settlement and eviction
/// (ledger cap 0) — no dispatch mints more than one instance, and an evicted
/// entry is always covered by the watermark. `cover!`s keep the late
/// duplicate after eviction and the pinned-behind-an-older-pending branches
/// non-vacuous.
#[kani::proof]
#[kani::unwind(6)]
fn start_dispatch_exactly_once_with_in_flight_copies() {
    const STEPS: usize = 5;
    let mut m = Model::new();
    let mut late_duplicate = false;
    let mut pinned_behind_older = false;
    let mut s = 0;
    while s < STEPS {
        let pick: usize = kani::any();
        kani::assume(pick < Op::ALL.len());
        let op = Op::ALL[pick];
        let before = m;
        m.step(op);
        if let Op::Deliver(i) = op {
            if before.acked[i] != 0 && !before.recorded[i] {
                late_duplicate = true;
            }
        }
        if m.acked[1] != 0 && m.pending[0] && m.recorded[1] {
            pinned_behind_older = true;
        }
        let mut i = 0;
        while i < N {
            assert!(m.starts[i] <= 1, "a dispatch minted twice");
            // Evicted after starting ⇒ the watermark rejects any copy.
            if m.starts[i] == 1 && !m.recorded[i] {
                assert!(model::key(i) < m.watermark);
            }
            i += 1;
        }
        s += 1;
    }
    kani::cover!(late_duplicate && m.starts[0] + m.starts[1] >= 1);
    kani::cover!(pinned_behind_older);
}

/// The kernels are total and the watermark is monotonic: `raise` never
/// lowers it, `low_watermark` never exceeds `next_key`, and the gate never
/// deduplicates an unkeyed or (unrecorded) legacy dispatch.
#[kani::proof]
#[kani::unwind(4)]
fn start_dispatch_dedup_kernels_total() {
    let (a, b): (u64, u64) = (kani::any(), kani::any());
    assert!(raise(a, b) >= a && raise(a, b) >= b);
    let pending: [u64; 3] = kani::any();
    let acked: u64 = kani::any();
    let next: u64 = kani::any();
    let lw = low_watermark(&pending, acked, next);
    assert!(lw <= next);
    let wm: u64 = kani::any();
    assert_eq!(
        dispatch_gate(0, kani::any(), kani::any(), wm),
        DispatchGate::Fresh
    );
    let k: u64 = kani::any();
    assert_eq!(dispatch_gate(k, false, false, wm), DispatchGate::Fresh);
    kani::cover!(dispatch_gate(k, true, false, wm) == DispatchGate::Duplicate);
}
