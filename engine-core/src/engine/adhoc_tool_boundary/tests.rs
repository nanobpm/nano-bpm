//! Equivalence of the extracted kernels with the pre-extraction inline
//! derivations of `Engine::complete_adhoc_tool_boundary`, exhaustively up to a
//! bound.
use super::*;

/// The pre-extraction member selection, verbatim over the same facts.
fn pre_extraction(members: &[u64], live: &[bool], inner_key: u64) -> Option<u64> {
    members
        .iter()
        .copied()
        .zip(live.iter().copied())
        .filter(|(k, l)| *k < inner_key && !l)
        .map(|(k, _)| k)
        .max()
}

#[test]
fn interrupted_tool_matches_pre_extraction_exhaustively() {
    // Every set of distinct keys drawn from 0..6 (an active set is a set),
    // every liveness mask, every inner key in 0..7.
    for set in 0u32..(1 << 6) {
        let members: Vec<u64> = (0..6u64).filter(|k| set & (1 << k) != 0).collect();
        for mask in 0u32..(1 << members.len()) {
            let live: Vec<bool> = (0..members.len()).map(|i| mask & (1 << i) != 0).collect();
            for inner in 0..7u64 {
                let got = interrupted_tool(&members, &live, inner).map(|i| members[i]);
                assert_eq!(got, pre_extraction(&members, &live, inner));
            }
        }
    }
}

#[test]
fn interrupted_tool_tolerates_mismatched_lengths() {
    assert_eq!(interrupted_tool(&[1, 2], &[false], 5), Some(0));
    assert_eq!(interrupted_tool(&[1], &[true, false], 5), None);
}

#[test]
fn dead_tool_release_matches_pre_extraction() {
    for blocking in [false, true] {
        for pending in [false, true] {
            for continues in [false, true] {
                // The pre-extraction derivation (no pending sibling), plus the
                // #632 review rule: a pending sibling path always retains.
                let pre = if blocking || pending {
                    DeadToolRelease::Retain
                } else if continues {
                    DeadToolRelease::AfterReplacements
                } else {
                    DeadToolRelease::Now
                };
                assert_eq!(dead_tool_release(blocking, pending, continues), pre);
            }
        }
    }
}
