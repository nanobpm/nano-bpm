//! Exhaustive equivalence of the start-dispatch kernels (#2452) against the
//! inline engine predicates they replaced (#2404), over every boolean input.

use super::*;

const B: [bool; 2] = [false, true];

#[test]
fn latch_step_matches_legacy_start_dispatch_ack_active() {
    for envelope in B {
        for latched in B {
            let step = latch_step(envelope, latched);
            // Legacy: emit when `envelope && !latched`, then return the
            // (now applied) durable latch.
            let legacy_emit = envelope && !latched;
            let legacy_active = latched || legacy_emit;
            assert_eq!(step.record_activation, legacy_emit);
            assert_eq!(step.active, legacy_active);
            let plan = dispatch_plan(envelope, latched);
            assert_eq!(plan.record_activation, legacy_emit);
            assert_eq!(plan.ack_protocol, legacy_active);
        }
    }
}

#[test]
fn receive_gate_matches_legacy_inline_gate() {
    for nz in B {
        for recorded in B {
            for ack in B {
                for envelope in B {
                    for latched in B {
                        let gate = receive_gate(nz, recorded, ack, envelope, latched);
                        let legacy = if nz && recorded {
                            ReceiveGate::Duplicate {
                                record_activation: envelope && !latched,
                                reack: latched || envelope,
                            }
                        } else if ack && nz && !(envelope || latched) {
                            ReceiveGate::RejectAckPending
                        } else {
                            ReceiveGate::Proceed
                        };
                        assert_eq!(gate, legacy, "{nz} {recorded} {ack} {envelope} {latched}");
                    }
                }
            }
        }
    }
}

#[test]
fn receipt_plan_matches_legacy_inline_journaling() {
    for nz in B {
        for envelope in B {
            for latched in B {
                let plan = receipt_plan(nz, envelope, latched);
                let active = envelope || latched;
                assert_eq!(plan.record_activation, nz && envelope && !latched);
                assert_eq!(plan.record_delivery, nz);
                assert_eq!(plan.awaiting_ack, nz && active);
                assert_eq!(plan.emit_receipt, nz && active);
            }
        }
    }
}

#[test]
fn sender_side_predicates_match_legacy() {
    for a in B {
        for b in B {
            assert_eq!(retains_pending(a, b), a && b);
            assert_eq!(answers_receipt(a, b), a && b);
        }
        assert_eq!(settles(a), a);
    }
}
