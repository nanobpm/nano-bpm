//! Kani harness for the stranded-completion kernel (#2087).
//!
//! Compiled only under `cargo kani` (`cfg(kani)`). See `formal/kani/README.md`
//! (`formal/kani/check.sh stranded_completion_total_and_sound`).

use super::{decide, Facts, Lifecycle, Repair};

#[kani::proof]
fn stranded_completion_total_and_sound() {
    let lifecycle = match kani::any::<u8>() % 3 {
        0 => Lifecycle::Active,
        1 => Lifecycle::Completed,
        _ => Lifecycle::Other,
    };
    let f = Facts {
        lifecycle,
        tokens: kani::any(),
        plain_end_tokens: kani::any(),
        owns_work: kani::any(),
        parent_call_parked: kani::any(),
        live_children_on_call: kani::any(),
        parent_call_owns_work: kani::any(),
        last_step_completed_end: kani::any(),
    };
    match decide(f) {
        Repair::CompleteEndEvents => {
            // Only a running instance whose every token rests on a plain end
            // event, with nothing pending, is ever completed by the net.
            assert!(f.lifecycle == Lifecycle::Active);
            assert!(f.tokens > 0 && f.plain_end_tokens == f.tokens && !f.owns_work);
            kani::cover!(true, "complete end events reachable");
        }
        Repair::CompleteInstance => {
            // Only a drained running instance whose last step completed a
            // plain end event, with nothing pending (#2165).
            assert!(f.lifecycle == Lifecycle::Active);
            assert!(f.tokens == 0 && f.last_step_completed_end && !f.owns_work);
            kani::cover!(true, "complete instance reachable");
        }
        Repair::ReleaseParent => {
            // Only a completed child, never while a sibling is still live or
            // the call activity is legitimately parked on its own work.
            assert!(f.lifecycle == Lifecycle::Completed);
            assert!(f.parent_call_parked && f.live_children_on_call == 0);
            assert!(!f.parent_call_owns_work);
            kani::cover!(true, "release parent reachable");
        }
        Repair::None => {}
    }
}
