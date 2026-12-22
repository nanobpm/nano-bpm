use super::seed_snapshot_admits_learners;

#[test]
fn a_delayed_seed_snapshot_defers_learners() {
    // The bounded compaction timed out (snapshot not yet published).
    assert!(!seed_snapshot_admits_learners(false, Some(false)));
    // No attempt on an unpurged log never admits.
    assert!(!seed_snapshot_admits_learners(false, None));
}

#[test]
fn a_published_seed_snapshot_admits_learners() {
    assert!(seed_snapshot_admits_learners(false, Some(true)));
    assert!(seed_snapshot_admits_learners(true, None));
}
