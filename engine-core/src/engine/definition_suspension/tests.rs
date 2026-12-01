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

#[test]
fn revision_ordering_is_strict_with_a_legacy_boundary() {
    assert_eq!(next_revision(0), 1);
    assert_eq!(next_revision(u64::MAX), u64::MAX);
    for stored in 0..4u64 {
        for incoming in 0..4u64 {
            let expected = incoming > stored || (incoming == 0 && stored == 0);
            assert_eq!(revision_applies(stored, incoming), expected);
        }
    }
    // Once a revisioned transition applied, a legacy (0) record never does.
    assert!(!revision_applies(1, 0));
    // A duplicate never re-applies.
    assert!(!revision_applies(5, 5));
}

#[test]
fn seed_carries_every_transitioned_or_suspended_version() {
    assert!(!seed_carries_suspension(false, false));
    assert!(seed_carries_suspension(true, false));
    assert!(seed_carries_suspension(false, true));
    assert!(seed_carries_suspension(true, true));
}
