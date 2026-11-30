//! Exhaustive test of the step-liveness kernel over its whole (finite) input
//! space, against an independent oracle.

use super::{step_is_stale, StepLiveness, Target};

const TARGETS: [Target; 3] = [Target::Unchecked, Target::Live, Target::Dead];

fn all_inputs() -> Vec<StepLiveness> {
    let mut v = Vec::new();
    for instance_present in [false, true] {
        for instance_terminated in [false, true] {
            for scope in TARGETS {
                for element_instance in TARGETS {
                    for owner in TARGETS {
                        v.push(StepLiveness {
                            instance_present,
                            instance_terminated,
                            scope,
                            element_instance,
                            owner,
                        });
                    }
                }
            }
        }
    }
    v
}

#[test]
fn exhaustive_matches_oracle() {
    let inputs = all_inputs();
    assert_eq!(inputs.len(), 108);
    for s in inputs {
        let any_dead = [s.scope, s.element_instance, s.owner].contains(&Target::Dead);
        let oracle = !s.instance_present || s.instance_terminated || any_dead;
        assert_eq!(step_is_stale(s), oracle, "{s:?}");
    }
}

/// #2107: a called child's queued activation runs only while its call
/// activity (checked as scope and element instance) is live.
#[test]
fn called_process_activation_requires_live_call_activity() {
    let live = StepLiveness {
        instance_present: true,
        instance_terminated: false,
        scope: Target::Live,
        element_instance: Target::Live,
        owner: Target::Unchecked,
    };
    assert!(!step_is_stale(live));
    assert!(step_is_stale(StepLiveness {
        scope: Target::Dead,
        ..live
    }));
    assert!(step_is_stale(StepLiveness {
        element_instance: Target::Dead,
        ..live
    }));
    assert!(step_is_stale(StepLiveness {
        instance_terminated: true,
        ..live
    }));
}
