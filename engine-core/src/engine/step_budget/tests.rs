use super::{admit, message_start_root, Admission, BudgetScope};

/// #2391: under the call-tree scope every message-start instance of a drain
/// shares the first one's root; under the instance scope each is its own.
#[test]
fn message_start_instances_share_the_first_root_of_the_drain() {
    let mut shared = None;
    for created in 1u64..=5 {
        let (root, next) = message_start_root(BudgetScope::CallTree, shared, created);
        assert_eq!(root, 1);
        assert_eq!(next, Some(1));
        shared = next;
    }
    for shared in [None, Some(7)] {
        for created in 1u64..=5 {
            assert_eq!(
                message_start_root(BudgetScope::Instance, shared, created),
                (created, shared)
            );
        }
    }
}

/// Exhaustive up to a bound: over any number of attempts, exactly `max` run
/// and every later one parks, and the count never exceeds `max`.
#[test]
fn admits_exactly_the_budget_then_parks() {
    for max in 0u32..=8 {
        let mut used = 0;
        let mut runs = 0;
        for attempt in 0u32..20 {
            let (decision, next) = admit(used, max);
            assert!(next <= max);
            match decision {
                Admission::Run => {
                    assert!(attempt < max);
                    runs += 1;
                }
                Admission::Park => assert!(attempt >= max),
            }
            used = next;
        }
        assert_eq!(runs, max);
    }
    assert_eq!(admit(u32::MAX, u32::MAX), (Admission::Park, u32::MAX));
}
