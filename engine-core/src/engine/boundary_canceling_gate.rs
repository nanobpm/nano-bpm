//! The pure `canceling` task-listener gate of an interrupting timer boundary
//! (#3464). When an interrupting timer boundary fires on an element that
//! holds resting user tasks (the user task itself, or tasks nested in a
//! sub-process or multi-instance body), the boundary first runs the tasks'
//! `canceling` listener chains and takes its flow once the last chain
//! drains, like instance cancellation and the early multi-instance body
//! completion. The behaviour changes the replicated event output, so it runs
//! only once the `boundary-canceling-listeners-v1` latch is recorded (or is
//! recorded now, under an enabling replicated envelope).
//!
//! The collectors (`Engine::defer_boundary_for_canceling_listeners` and the
//! canceling-chain drain in `user_task.rs`) read the engine state; these
//! kernels only decide, from plain scalars and slices.

/// What an interrupting timer boundary does when it fires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BoundaryGateDecision {
    /// Interrupt the element and take the boundary flow now (the behaviour
    /// before #3464, byte-identical).
    Synchronous,
    /// Start the `canceling` chains and take the flow when the last drains.
    /// `record_latch` asks the collector to journal the one-way activation
    /// latch first.
    Defer { record_latch: bool },
}

/// Decides an interrupting timer boundary from whether the latch is recorded,
/// whether the current replicated envelope enables the capability, and how
/// many resting user tasks under the element have `canceling` listeners.
pub(crate) fn boundary_gate_decision(
    latched: bool,
    envelope: bool,
    chains_to_start: usize,
) -> BoundaryGateDecision {
    if chains_to_start == 0 {
        BoundaryGateDecision::Synchronous
    } else if latched {
        BoundaryGateDecision::Defer {
            record_latch: false,
        }
    } else if envelope {
        BoundaryGateDecision::Defer { record_latch: true }
    } else {
        BoundaryGateDecision::Synchronous
    }
}

/// Whether the drained chain is the last one the boundary waits on, given,
/// for every OTHER user task of the instance, whether it still runs a
/// `canceling` chain deferred on the same boundary interruption.
pub(crate) fn last_deferred_chain(others_deferring: &[bool]) -> bool {
    let mut i: usize = 0;
    while i < others_deferring.len() {
        if others_deferring[i] {
            return false;
        }
        i = i.saturating_add(1);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exhaustive over the decision inputs.
    #[test]
    fn boundary_gate_decision_is_exhaustively_correct() {
        for latched in [false, true] {
            for envelope in [false, true] {
                for chains in [0usize, 1, 2, usize::MAX] {
                    let expected = match (latched, envelope, chains) {
                        (_, _, 0) => BoundaryGateDecision::Synchronous,
                        (true, _, _) => BoundaryGateDecision::Defer {
                            record_latch: false,
                        },
                        (false, true, _) => BoundaryGateDecision::Defer { record_latch: true },
                        (false, false, _) => BoundaryGateDecision::Synchronous,
                    };
                    assert_eq!(boundary_gate_decision(latched, envelope, chains), expected);
                }
            }
        }
    }

    /// Exhaustive over every flag vector of length ≤ 4.
    #[test]
    fn last_deferred_chain_is_none_deferring() {
        for len in 0..=4usize {
            for bits in 0..(1u32 << len) {
                let flags: Vec<bool> = (0..len).map(|i| bits & (1 << i) != 0).collect();
                assert_eq!(last_deferred_chain(&flags), !flags.contains(&true));
            }
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// The gate is total; it defers exactly when a chain must run and the
    /// capability is latched or enabled, and records the latch exactly on the
    /// first enabled deferral.
    #[kani::proof]
    fn boundary_canceling_gate_decision_total_and_sound() {
        let latched: bool = kani::any();
        let envelope: bool = kani::any();
        let chains: usize = kani::any();
        let d = boundary_gate_decision(latched, envelope, chains);
        kani::cover!(d == BoundaryGateDecision::Defer { record_latch: true });
        kani::cover!(
            d == BoundaryGateDecision::Defer {
                record_latch: false
            }
        );
        let defers = chains > 0 && (latched || envelope);
        assert!((d != BoundaryGateDecision::Synchronous) == defers);
        assert!(
            (d == BoundaryGateDecision::Defer { record_latch: true })
                == (chains > 0 && !latched && envelope)
        );
    }

    /// The last-chain check is total and true exactly when no other task
    /// still defers on the boundary.
    #[kani::proof]
    #[kani::unwind(5)]
    fn boundary_canceling_last_deferred_chain_is_none_deferring() {
        let flags: [bool; 4] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let slice = &flags[..len];
        let last = last_deferred_chain(slice);
        kani::cover!(!last);
        let mut any = false;
        let mut i = 0;
        while i < len {
            any = any || flags[i];
            i += 1;
        }
        assert!(last == !any);
    }
}
