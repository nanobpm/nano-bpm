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

/// Revision ordering: a transition applies only when strictly newer (or both
/// sides are pre-revision legacy), and `next_revision` always produces a
/// revision that applies over the current one unless saturated.
#[kani::proof]
fn definition_suspension_revision_monotonic() {
    let stored: u64 = kani::any();
    let incoming: u64 = kani::any();
    let applies = revision_applies(stored, incoming);
    assert!(applies == (incoming > stored || (incoming == 0 && stored == 0)));
    let next = next_revision(stored);
    assert!(stored == u64::MAX || revision_applies(stored, next));
    kani::cover!(applies);
    kani::cover!(!applies);
}

/// The seed filter (#2186): a version's suspension state is seeded exactly
/// when it ever transitioned or is suspended, so a suspended version is never
/// dropped from a seed and a never-transitioned active one never added.
#[kani::proof]
fn definition_suspension_seed_never_drops_state() {
    let transitioned: bool = kani::any();
    let suspended: bool = kani::any();
    let carried = seed_carries_suspension(transitioned, suspended);
    assert!(!suspended || carried);
    assert!(carried == (transitioned || suspended));
    kani::cover!(carried);
    kani::cover!(!carried);
}
