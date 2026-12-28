//! Equivalence of the extracted kernels with the pre-extraction inline
//! derivations of `Engine::adhoc_path_drained` / `adhoc_completion_due` and
//! `Engine::adhoc_waits_for_tools`, over every input.
use super::*;

/// The `N` lowest bits of `bits` as booleans.
fn flags<const N: usize>(bits: u32) -> [bool; N] {
    std::array::from_fn(|i| bits & (1 << i) != 0)
}

#[test]
fn drained_step_matches_pre_extraction_exhaustively() {
    // The pre-extraction `adhoc_completion_due`, verbatim over the same facts.
    let completion_due =
        |marked: bool, wait: bool, listener: bool| -> bool { marked || (wait && listener) };
    let mut completes = 0;
    for bits in 0..1 << 4 {
        let [declarative, marked, wait, listener] = flags(bits);
        let pre = if declarative || completion_due(marked, wait, listener) {
            DrainedStep::Complete
        } else {
            DrainedStep::NextTurn
        };
        let got = drained_step(declarative, marked, wait, listener);
        assert_eq!(got, pre, "{bits:04b}");
        completes += u32::from(got == DrainedStep::Complete);
    }
    // Only an unmarked agent container without a counting listener continues.
    assert_eq!(completes, 13);
}

#[test]
fn waits_for_tools_matches_pre_extraction_exhaustively() {
    let mut waits = 0;
    for bits in 0..1 << 5 {
        let [paths_empty, wait, active_empty, tracked, blocked] = flags(bits);
        // The pre-extraction guard, verbatim over the same facts.
        #[allow(
            clippy::nonminimal_bool,
            reason = "kept in the shape of the replaced code"
        )]
        let pre = !paths_empty || (wait && !active_empty) || (tracked && blocked);
        let got = waits_for_tools(!paths_empty, wait, !active_empty, tracked, blocked);
        assert_eq!(got, pre, "{bits:05b}");
        waits += u32::from(got);
    }
    // 16 with an open path; without one, 7 of 16 (3 x 3 do not wait).
    assert_eq!(waits, 16 + 7);
}
