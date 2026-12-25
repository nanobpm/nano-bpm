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

/// Defect-class guard (#3689 review): every learner admission to a promoted
/// lineage — failover promotion, handoff to a returning owner, and pulling a
/// tie-loser back in — must pass the seed-snapshot gate before `add_learner`.
#[test]
fn every_promoted_lineage_admission_is_seed_gated() {
    let src = include_str!("main.rs");
    for (fn_sig, add_call) in [
        (
            "async fn add_learner_through_stepdown(",
            "part.add_learner(n as u64",
        ),
        (
            "async fn perform_handoff(",
            "part.add_learner(requester_node",
        ),
        ("async fn handle_promotion(", "part.add_learner(leader_node"),
    ] {
        let start = src
            .find(fn_sig)
            .unwrap_or_else(|| panic!("{fn_sig} missing"));
        let body = &src[start..];
        let add = body
            .find(add_call)
            .unwrap_or_else(|| panic!("{add_call} missing in {fn_sig}"));
        assert!(
            body[..add].contains("ensure_promotion_seed_snapshot("),
            "{fn_sig} admits a learner without the seed-snapshot gate"
        );
    }
}
