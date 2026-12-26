//! Kani harnesses for the pure distribution guard (#3606). See
//! `formal/kani/README.md`.
use super::*;

/// Applying copies through [`accept_copy`] in ANY delivery order leaves the
/// partition at the newest revision: the stored revision never decreases, a
/// stale copy is never applied, and the newest copy is always applied unless
/// it was already held.
#[kani::proof]
fn accept_copy_converges_to_newest() {
    let stored: u64 = kani::any();
    let a: u64 = kani::any();
    let b: u64 = kani::any();
    kani::assume(a != LEGACY_REVISION && b != LEGACY_REVISION);
    // Deliver `a` then `b`.
    let mut held = stored;
    if accept_copy(a, held) {
        held = a;
    }
    let after_a = held;
    if accept_copy(b, held) {
        held = b;
    }
    assert!(after_a >= stored);
    assert!(held >= after_a);
    let newest = if a > b { a } else { b };
    let expected = if stored > newest { stored } else { newest };
    assert_eq!(held, expected);
    if let Some(n) = next_revision(stored) {
        assert!(n > stored);
        assert!(accept_copy(n, stored));
    }
    assert!(ack_clears(a, a));
    kani::cover!(a > b && held == a);
    kani::cover!(stored > a && stored > b && held == stored);
}

/// The recipient journal fence (#3606) is emitted exactly before the first
/// revisioned record: never for a legacy record, never once the partition
/// already depends on revisions.
#[kani::proof]
fn journal_fence_only_before_first_revisioned_record() {
    let revision: u64 = kani::any();
    let required: bool = kani::any();
    let fence = needs_journal_fence(revision, required);
    assert_eq!(fence, revision != LEGACY_REVISION && !required);
    kani::cover!(fence);
    kani::cover!(!fence && revision != LEGACY_REVISION);
}
