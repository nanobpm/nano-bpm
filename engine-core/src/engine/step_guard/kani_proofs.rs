//! Kani harness for the step-liveness kernel (#2107). Run with
//! `formal/kani/check.sh step_guard_total_and_exact`.

use super::{step_is_stale, StepLiveness, Target};

fn any_target() -> Target {
    let t: u8 = kani::any();
    kani::assume(t < 3);
    match t {
        0 => Target::Unchecked,
        1 => Target::Live,
        _ => Target::Dead,
    }
}

#[kani::proof]
fn step_guard_total_and_exact() {
    let s = StepLiveness {
        instance_present: kani::any(),
        instance_terminated: kani::any(),
        scope: any_target(),
        element_instance: any_target(),
        owner: any_target(),
    };
    let stale = step_is_stale(s);
    let instance_live = s.instance_present && !s.instance_terminated;
    // Kept exactly when the instance is live and no checked target is dead.
    let keep = instance_live
        && s.scope != Target::Dead
        && s.element_instance != Target::Dead
        && s.owner != Target::Dead;
    assert_eq!(stale, !keep);
    kani::cover!(!stale && s.scope == Target::Live && s.element_instance == Target::Live);
    kani::cover!(stale && instance_live);
}
