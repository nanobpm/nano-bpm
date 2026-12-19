use super::*;

#[test]
fn next_revision_is_strictly_monotonic_and_total() {
    assert_eq!(next_revision(0), Some(1));
    assert_eq!(next_revision(41), Some(42));
    assert_eq!(next_revision(u64::MAX), None);
}

#[test]
fn only_newer_copies_or_unrevisioned_legacy_copies_are_accepted() {
    for stored in 0..6u64 {
        for incoming in 0..6u64 {
            let expected = incoming > stored || (incoming == 0 && stored == 0);
            assert_eq!(
                accept_copy(incoming, stored),
                expected,
                "{incoming} vs {stored}"
            );
        }
    }
    // A re-delivery of the applied revision is a no-op.
    assert!(!accept_copy(3, 3));
}

#[test]
fn ack_clears_only_a_covered_revision() {
    assert!(ack_clears(3, 3));
    assert!(ack_clears(3, 4));
    assert!(!ack_clears(4, 3));
}

#[test]
fn journal_fence_precedes_only_the_first_revisioned_record() {
    assert!(needs_journal_fence(1, false));
    assert!(needs_journal_fence(u64::MAX, false));
    // Legacy (unrevisioned) records keep the previous release's shape.
    assert!(!needs_journal_fence(LEGACY_REVISION, false));
    // Once the partition depends on revisions the fence is already there.
    assert!(!needs_journal_fence(1, true));
    assert!(!needs_journal_fence(LEGACY_REVISION, true));
}
