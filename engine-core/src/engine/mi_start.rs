//! The pure multi-instance start kernel (#2108): which step a multi-instance
//! body queues once it is activated. The collector (`first_mi_step` in
//! `engine/mod.rs`) reads the body record and builds the keyed `Step`; this
//! kernel only decides, from the loop's item count and mode.

/// What an activated multi-instance body does first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MiStart {
    /// An empty loop completes the body.
    Complete,
    /// A sequential loop activates its first child directly (Zeebe's
    /// `activateChildInstance`).
    FirstChild,
    /// A parallel loop goes through one batch hop (Zeebe's
    /// `ProcessInstanceBatch ACTIVATE`) before its first child.
    Batch,
}

/// Decides the first step of a multi-instance body with `total` items.
pub(crate) fn mi_start(total: usize, sequential: bool) -> MiStart {
    if total == 0 {
        MiStart::Complete
    } else if sequential {
        MiStart::FirstChild
    } else {
        MiStart::Batch
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exhaustive over a small bound: an empty loop completes whatever its
    /// mode, a non-empty sequential loop starts its first child, a non-empty
    /// parallel loop batches.
    #[test]
    fn mi_start_is_exhaustively_correct() {
        for total in [0usize, 1, 2, 3, usize::MAX] {
            for sequential in [false, true] {
                let expected = match (total, sequential) {
                    (0, _) => MiStart::Complete,
                    (_, true) => MiStart::FirstChild,
                    (_, false) => MiStart::Batch,
                };
                assert_eq!(
                    mi_start(total, sequential),
                    expected,
                    "total={total} sequential={sequential}"
                );
            }
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// The kernel is total; it completes exactly the empty loop and batches
    /// exactly the non-empty parallel loop.
    #[kani::proof]
    fn mi_start_total_and_sound() {
        let total: usize = kani::any();
        let sequential: bool = kani::any();
        let start = mi_start(total, sequential);
        kani::cover!(start == MiStart::Complete);
        kani::cover!(start == MiStart::FirstChild);
        kani::cover!(start == MiStart::Batch);
        assert!((start == MiStart::Complete) == (total == 0));
        assert!((start == MiStart::Batch) == (total > 0 && !sequential));
        assert!((start == MiStart::FirstChild) == (total > 0 && sequential));
    }
}
