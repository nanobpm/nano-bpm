//! Exhaustive test of the starting-message kernel over a bounded key domain,
//! against the inline predicate it replaced in both engine paths.

use super::is_starting_message;

#[test]
fn exhaustive_matches_replaced_predicate() {
    let keys = [0u64, 1, 2, 3, u64::MAX];
    let mut starts: Vec<Option<u64>> = vec![None];
    starts.extend(keys.iter().copied().map(Some));
    for start in &starts {
        for &m in &keys {
            // The pre-extraction inline form: `start_message_key != Some(key)`
            // gated eligibility.
            let old_eligible = *start != Some(m);
            assert_eq!(
                !is_starting_message(*start, m),
                old_eligible,
                "{start:?} {m}"
            );
        }
    }
}

#[test]
fn instance_without_starting_message_excludes_nothing() {
    assert!(!is_starting_message(None, 0));
    assert!(!is_starting_message(None, u64::MAX));
}
