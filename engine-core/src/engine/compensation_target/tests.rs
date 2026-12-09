//! Equivalence and exhaustive tests for the compensation-target kernel.

use super::{select_targets, Selection};

/// The pre-#2709 path triggered every direct subscription of the throw scope.
/// A whole-scope throw through the kernel must reproduce that exactly, for
/// every flag combination up to 4 subscriptions.
#[test]
fn whole_scope_selection_is_equivalent_to_the_untargeted_path() {
    for n in 0..=4usize {
        for bits in 0..(1u32 << (2 * n)) {
            let matches: Vec<bool> = (0..n).map(|i| bits & (1 << i) != 0).collect();
            let inst: Vec<bool> = (0..n).map(|i| bits & (1 << (n + i)) != 0).collect();
            let old: Vec<Selection> = matches.iter().map(|_| Selection::Trigger).collect();
            assert_eq!(select_targets(false, &matches, &inst), old);
        }
    }
}

/// Exhaustive up to 4 subscriptions: a targeted throw never triggers a
/// non-matching subscription, and triggers every matching one (expanded
/// exactly when it holds per-instance subscriptions).
#[test]
fn targeted_selection_is_exact() {
    for n in 0..=4usize {
        for bits in 0..(1u32 << (2 * n)) {
            let matches: Vec<bool> = (0..n).map(|i| bits & (1 << i) != 0).collect();
            let inst: Vec<bool> = (0..n).map(|i| bits & (1 << (n + i)) != 0).collect();
            let got = select_targets(true, &matches, &inst);
            assert_eq!(got.len(), n);
            for i in 0..n {
                let want = match (matches[i], inst[i]) {
                    (false, _) => Selection::Skip,
                    (true, true) => Selection::ExpandInstances,
                    (true, false) => Selection::Trigger,
                };
                assert_eq!(got[i], want);
            }
        }
    }
}

#[test]
fn short_instance_flags_read_as_false() {
    assert_eq!(
        select_targets(true, &[true, true], &[]),
        vec![Selection::Trigger, Selection::Trigger]
    );
}
