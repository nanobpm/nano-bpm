use super::*;

/// Exhaustive over every input: a step changes state iff the request differs
/// from the current state, and applying it lands on the requested state.
#[test]
fn suspension_step_is_exact() {
    for current in [false, true] {
        for suspend in [false, true] {
            let step = suspension_step(current, suspend);
            let after = match step {
                SuspensionStep::Change => !current,
                SuspensionStep::Unchanged => current,
            };
            assert_eq!(after, suspend, "current={current} suspend={suspend}");
            assert_eq!(step == SuspensionStep::Change, current != suspend);
        }
    }
}

#[test]
fn creation_allowed_iff_not_suspended() {
    assert!(creation_allowed(false));
    assert!(!creation_allowed(true));
}
