//! Pure kernel for the scope-teardown announcement index (#3699).
//!
//! [`crate::state::State::scope_teardown_announced`] counts, per
//! `(instance_key, element_instance_key)`, how many entries of the pending
//! [`crate::state::FanoutContinuation::ScopeTeardown`] `announced` vectors
//! name that container. The collector (the `FanoutContinuationRecorded` /
//! `FanoutContinuationCleared` appliers) resolves the keys; this kernel only
//! decides the next count. Total: saturating, no panics.

/// The count after one occurrence is added (`add`) or removed. `None` means
/// the entry is to be dropped from the index (the count reached zero).
pub(crate) fn next_count(current: u32, add: bool) -> Option<u32> {
    let next = if add {
        current.saturating_add(1)
    } else {
        current.saturating_sub(1)
    };
    if next == 0 {
        None
    } else {
        Some(next)
    }
}

#[cfg(test)]
mod tests {
    use super::next_count;

    #[test]
    fn counts_up_and_drops_at_zero() {
        assert_eq!(next_count(0, true), Some(1));
        assert_eq!(next_count(1, true), Some(2));
        assert_eq!(next_count(2, false), Some(1));
        assert_eq!(next_count(1, false), None);
        assert_eq!(next_count(0, false), None);
        assert_eq!(next_count(u32::MAX, true), Some(u32::MAX));
    }
}

#[cfg(kani)]
mod kani_harness {
    use super::next_count;

    #[kani::proof]
    fn next_count_is_total_and_inverse() {
        let c: u32 = kani::any();
        kani::assume(c < u32::MAX);
        let up = next_count(c, true);
        kani::cover!(c > 0);
        assert_eq!(up, Some(c + 1));
        let back = next_count(c + 1, false);
        assert_eq!(back, if c == 0 { None } else { Some(c) });
    }
}
