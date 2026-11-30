//! Kani harness for the pure definition-suspension kernel (#2177). See
//! `formal/kani/README.md`.
use super::*;

/// Over every input: a step lands on the requested state, changes state only
/// when the request differs, and creation is allowed exactly when the
/// resulting state is not suspended. `cover!`s keep both steps non-vacuous.
#[kani::proof]
fn definition_suspension_step_total_and_exact() {
    let current: bool = kani::any();
    let suspend: bool = kani::any();
    let step = suspension_step(current, suspend);
    let after = match step {
        SuspensionStep::Change => !current,
        SuspensionStep::Unchanged => current,
    };
    assert!(after == suspend);
    assert!((step == SuspensionStep::Change) == (current != suspend));
    assert!(creation_allowed(after) == !suspend);
    kani::cover!(step == SuspensionStep::Change);
    kani::cover!(step == SuspensionStep::Unchanged);
}
