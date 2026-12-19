//! Incremental off-heap validation for the streaming snapshot capture (#3579).
//!
//! The streaming capture (`Journal::streaming_snapshot_and_rotate`) must prove,
//! before it seals, that every off-heap row it is about to reference is
//! readable: an unreadable row aborts the capture, and a definitively absent
//! row is quarantined (its `VariablesLost` incident journaled before the seal).
//! Doing that by peeking **every** spilled and cold row on each capture costs
//! O(backlog) store reads on the engine actor — minutes at a 700k backlog
//! (#3579). A row the journal itself wrote and has not since removed stays
//! present, so a row validated by an earlier capture need not be read again;
//! only rows that are new since the last validation are.
//!
//! A row that vanishes **after** it was validated (external loss) is still
//! caught fail-closed: the off-actor streaming writer reads every captured row
//! and aborts on a missing or unreadable one, and that failure raises the
//! [`RevalidateSignal`] so the next capture validates every row again (and
//! quarantines the lost one).
//!
//! This module holds the pure decision kernel ([`rows_to_check`]), shaped per
//! AGENTS.md "Write Provable Code": plain borrowed slices and a bool in, row
//! indices out, total and panic-free. The collector (the journal) gathers the
//! keys, maps them onto the `validated` slice, and does the store I/O.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Which rows of the capture's off-heap set must be peeked this capture.
///
/// `validated[i]` says whether row `i` was proven present by an earlier capture
/// and has stayed in the off-heap set since. With `revalidate_all` (a streaming
/// write failed on a row, or the store wiring changed) every row is checked.
/// Returns the indices to check, ascending.
pub fn rows_to_check(validated: &[bool], revalidate_all: bool) -> Vec<usize> {
    // Sized up front: at most one index per row, so `push` never reallocates
    // (and the Kani harness need not model reallocation, #3579).
    let mut out = Vec::with_capacity(validated.len());
    let mut i = 0usize;
    while i < validated.len() {
        let known_present = match validated.get(i) {
            Some(v) => *v,
            None => false,
        };
        if revalidate_all || !known_present {
            out.push(i);
        }
        i = i.saturating_add(1);
    }
    out
}

/// Raised by the off-actor streaming writer when it could not resolve a
/// captured off-heap row (missing or unreadable), so the next capture
/// re-validates every row instead of trusting the incremental cache.
#[derive(Clone, Debug, Default)]
pub struct RevalidateSignal(Arc<AtomicBool>);

impl RevalidateSignal {
    /// Requests a full revalidation on the next capture.
    pub fn raise(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    /// Consumes a pending request: `true` if one was raised since the last take.
    pub fn take(&self) -> bool {
        self.0.swap(false, Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exhaustive up to 8 rows: the kernel checks exactly the rows not known
    /// present, or all rows under a revalidation request.
    #[test]
    fn rows_to_check_is_exactly_the_unvalidated_rows() {
        for n in 0usize..=8 {
            for mask in 0u32..(1u32 << n) {
                let validated: Vec<bool> = (0..n).map(|i| mask & (1 << i) != 0).collect();
                let expect: Vec<usize> = (0..n).filter(|i| !validated[*i]).collect();
                assert_eq!(rows_to_check(&validated, false), expect);
                assert_eq!(rows_to_check(&validated, true), (0..n).collect::<Vec<_>>());
            }
        }
    }

    #[test]
    fn revalidate_signal_is_consumed_once() {
        let s = RevalidateSignal::default();
        assert!(!s.take());
        s.clone().raise();
        assert!(s.take());
        assert!(!s.take());
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// No panic, and exactly the unvalidated rows are checked, ascending
    /// (bound: 4 rows). Checked by walking `out` in lock-step with the rows,
    /// not with `contains`, so the formula stays linear in the bound.
    #[kani::proof]
    #[kani::unwind(6)]
    fn offheap_rows_to_check_covers_unvalidated() {
        let validated: [bool; 4] = kani::any();
        let all: bool = kani::any();
        let out = rows_to_check(&validated, all);
        let mut i = 0;
        let mut j = 0;
        while i < 4 {
            if all || !validated[i] {
                assert!(j < out.len() && out[j] == i);
                j += 1;
            }
            i += 1;
        }
        assert!(j == out.len());
        kani::cover!(!all && out.len() == 2);
    }
}
