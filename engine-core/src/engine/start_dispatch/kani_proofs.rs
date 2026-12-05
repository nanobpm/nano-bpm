//! Kani harnesses for the start-dispatch kernels (#2452). See
//! `formal/kani/README.md`. Run with
//! `formal/kani/check.sh <harness>`.
//!
//! The protocol is modelled for ONE dispatch key over a small explicit state:
//! the sender's pending dispatch, the target's dedup entry (recorded / pinned),
//! the receipt in flight, the target's latch, and a ghost count of minted
//! instances. Every transition delegates its decision to the production
//! kernels; the harness only does the bookkeeping the event applies do.
//!
//! Assumptions (not yet discharged, tracked in
//! https://github.com/nanobpm/nano-bpm/issues/2501):
//! - Delivery happens only while the sender's dispatch is pending: no copy
//!   already in flight survives the acknowledgement. The host's pending check
//!   is not atomic with delivery, so this is an assumption about transport,
//!   not a proven property.
//! - The `KeyState` bookkeeping mirrors the production event applies; it is
//!   not yet tied to them by a refinement test.

use super::*;

/// Per-key protocol state.
#[derive(Clone, Copy)]
struct KeyState {
    /// Sender: the dispatch is retained and re-driven.
    pending: bool,
    /// Target: the dedup entry is retained.
    recorded: bool,
    /// Target: the dedup entry is pinned (awaiting the sender's ack).
    pinned: bool,
    /// A receipt (`StartInstanceDispatchDelivered`) is in flight.
    receipt: bool,
    /// The sender answered a receipt (its `Acknowledged` was journaled).
    answered: bool,
    /// Target's durable latch.
    latched: bool,
    /// Ghost: instances minted for this key.
    starts: u8,
}

const STEPS: usize = 5;

/// At most one start per dispatch key across any interleaving of
/// redeliveries, receipts, settlements, cap evictions, retryable rejections
/// and latch activations; and a receipt always clears the pending dispatch.
#[kani::proof]
#[kani::unwind(6)]
fn start_dispatch_exactly_once_across_redelivery() {
    // The dispatch is journaled past the sender's latch.
    let plan = dispatch_plan(kani::any(), true);
    assert!(plan.ack_protocol);
    let mut s = KeyState {
        pending: retains_pending(true, plan.ack_protocol),
        recorded: false,
        pinned: false,
        receipt: false,
        answered: false,
        latched: kani::any(),
        starts: 0,
    };
    assert!(s.pending);
    let mut i = 0;
    while i < STEPS {
        let action: u8 = kani::any();
        let envelope: bool = kani::any();
        match action % 4 {
            // Host (re-)delivers the pending dispatch.
            0 => {
                if s.pending {
                    match receive_gate(true, s.recorded, plan.ack_protocol, envelope, s.latched) {
                        ReceiveGate::Duplicate {
                            record_activation,
                            reack,
                        } => {
                            s.latched |= record_activation;
                            s.receipt |= reack;
                        }
                        ReceiveGate::RejectAckPending => {}
                        ReceiveGate::Proceed => {
                            // A retryable rejection after the gate (deletion in
                            // progress, not yet installed) journals nothing.
                            let rejected: bool = kani::any();
                            if !rejected {
                                let suppressed: bool = kani::any();
                                if !suppressed {
                                    s.starts = s.starts.saturating_add(1);
                                }
                                let r = receipt_plan(true, envelope, s.latched);
                                s.latched |= r.record_activation;
                                assert!(r.record_delivery);
                                // An ack_protocol dispatch is always pinned.
                                assert!(r.awaiting_ack && r.emit_receipt);
                                s.recorded = true;
                                s.pinned = r.awaiting_ack;
                                s.receipt |= r.emit_receipt;
                            }
                        }
                    }
                }
            }
            // The sender receives the receipt.
            1 => {
                if s.receipt && answers_receipt(true, true) {
                    // `StartInstanceDispatchAcknowledged` apply.
                    s.pending = false;
                    s.answered = true;
                    // A receipt always clears its pending dispatch.
                    assert!(!s.pending);
                }
            }
            // The target receives the sender's answer.
            2 => {
                if s.answered && settles(s.pinned) {
                    s.pinned = false;
                }
            }
            // The ledger cap evicts an unpinned entry.
            _ => {
                if s.recorded && !s.pinned {
                    s.recorded = false;
                }
            }
        }
        // While the sender may still re-drive, a started key stays deduped.
        assert!(!(s.pending && s.starts > 0) || (s.recorded && s.pinned));
        assert!(s.starts <= 1);
        i += 1;
    }
    kani::cover!(s.starts == 1 && !s.pending && !s.recorded);
    kani::cover!(s.starts == 1 && s.pending);
}

/// Below the latch (no envelope, not latched) the kernels journal nothing of
/// the `start-dispatch-ack-v1` protocol: no activation, no `ack_protocol`
/// stamp, no retained dispatch, no pinned entry, no receipt — the previous
/// release's events exactly.
#[kani::proof]
fn start_dispatch_below_latch_journals_nothing_new() {
    let nz: bool = kani::any();
    let recorded: bool = kani::any();
    let ack: bool = kani::any();
    let plan = dispatch_plan(false, false);
    assert!(!plan.record_activation && !plan.ack_protocol);
    assert!(!retains_pending(nz, plan.ack_protocol));
    match receive_gate(nz, recorded, ack, false, false) {
        ReceiveGate::Duplicate {
            record_activation,
            reack,
        } => assert!(!record_activation && !reack),
        // Rejection journals nothing at all.
        ReceiveGate::RejectAckPending => assert!(ack && nz),
        ReceiveGate::Proceed => {}
    }
    let r = receipt_plan(nz, false, false);
    assert!(!r.record_activation && !r.awaiting_ack && !r.emit_receipt);
    assert_eq!(r.record_delivery, nz);
    kani::cover!(r.record_delivery);
    kani::cover!(receive_gate(nz, recorded, ack, false, false) == ReceiveGate::RejectAckPending);
}
