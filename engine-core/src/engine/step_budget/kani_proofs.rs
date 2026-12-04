//! Kani harness for the step-budget kernel (#2301). Run with
//! `formal/kani/check.sh step_budget_bounds_activations`.

use super::{admit, message_start_root, Admission, BudgetScope};

/// For any budget and any starting count, `admit` is total, never charges past
/// the budget, and runs exactly when budget remains. Iterated over a bounded
/// sequence of attempts, the number of admitted activations never exceeds the
/// budget — the property that makes every command's drain finite.
#[kani::proof]
#[kani::unwind(6)]
fn step_budget_bounds_activations() {
    let max: u32 = kani::any();
    let start: u32 = kani::any();
    kani::assume(start <= max);
    let mut used = start;
    let mut runs: u32 = 0;
    let mut i = 0;
    while i < 5 {
        let (decision, next) = admit(used, max);
        assert!(next <= max);
        match decision {
            Admission::Run => {
                assert!(used < max);
                assert_eq!(next, used + 1);
                runs += 1;
            }
            Admission::Park => {
                assert_eq!(used, max);
                assert_eq!(next, used);
            }
        }
        used = next;
        i += 1;
    }
    assert!(runs <= max - start);
    kani::cover!(runs > 0 && used == max);
}

/// #2391: `message_start_root` is total; under the call-tree scope a sequence
/// of message-start instances in one drain all charge the first one's root
/// (so they share one budget), and under the instance scope each charges its
/// own key and the shared root is untouched.
#[kani::proof]
#[kani::unwind(5)]
fn message_start_instances_share_one_root() {
    let call_tree: bool = kani::any();
    let scope = if call_tree {
        BudgetScope::CallTree
    } else {
        BudgetScope::Instance
    };
    let initial: Option<u64> = kani::any();
    let mut shared = initial;
    let mut first: Option<u64> = None;
    let mut i = 0;
    while i < 4 {
        let created: u64 = kani::any();
        let (root, next) = message_start_root(scope, shared, created);
        if call_tree {
            let expected = match initial.or(first) {
                Some(r) => r,
                None => created,
            };
            assert_eq!(root, expected);
            assert_eq!(next, Some(root));
            if first.is_none() {
                first = Some(root);
            }
        } else {
            assert_eq!(root, created);
            assert_eq!(next, initial);
        }
        shared = next;
        i += 1;
    }
    kani::cover!(call_tree && initial.is_none());
}
