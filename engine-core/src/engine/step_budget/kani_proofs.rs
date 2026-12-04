//! Kani harness for the step-budget kernel (#2301). Run with
//! `formal/kani/check.sh step_budget_bounds_activations`.

use super::{admit, Admission};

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
