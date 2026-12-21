//! Pure kernel (#3611): whether one signal recipient's worst-case output
//! fits a single command's fan-out byte budget.
//!
//! A byte-bounded `BroadcastSignal` delivers recipients one at a time, but a
//! single recipient's completion is atomic: its payload merge and its output
//! mappings land in one command. When that alone could exceed
//! [`super::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND`], the broadcast is refused
//! at the proposer with [`super::EngineError::SignalOutputTooLarge`].
//!
//! The bound: the payload is journaled once when merged, and each output
//! mapping can write at most one copy of it, so a recipient with `m` output
//! mappings emits at most `(m + 1) * payload_bytes` of variable data.
//! Saturating arithmetic only, no panics, no allocation.

/// The worst-case variable bytes one recipient emits for a payload of
/// `payload_bytes` with `output_mappings` output mappings (saturating).
pub(super) fn recipient_output_bound(payload_bytes: u64, output_mappings: u64) -> u64 {
    payload_bytes.saturating_mul(output_mappings.saturating_add(1))
}

/// Whether that bound fits `budget` (at the budget passes).
pub(super) fn fits(payload_bytes: u64, output_mappings: u64, budget: u64) -> bool {
    recipient_output_bound(payload_bytes, output_mappings) <= budget
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bound_counts_the_merge_plus_each_mapping() {
        assert_eq!(recipient_output_bound(10, 0), 10);
        assert_eq!(recipient_output_bound(10, 3), 40);
        assert_eq!(recipient_output_bound(u64::MAX, 2), u64::MAX);
        assert_eq!(recipient_output_bound(2, u64::MAX), u64::MAX);
    }

    #[test]
    fn at_budget_passes_one_over_rejects() {
        assert!(fits(25, 3, 100));
        assert!(!fits(26, 3, 100));
        assert!(fits(0, u64::MAX, 0));
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn signal_recipient_output_bound_is_total_and_monotone() {
        let p: u64 = kani::any();
        let m: u64 = kani::any();
        let b: u64 = kani::any();
        let ok = fits(p, m, b);
        kani::cover!(ok && m > 0);
        if ok && p > 0 {
            assert!(fits(p - 1, m, b));
        }
    }
}
