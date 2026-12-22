use super::*;

/// #1386: the admin report aggregates the per-partition snapshot blockers
/// and quarantined off-heap orphans into one sorted, deduplicated,
/// per-partition-attributed body an operator (or `c8ctl nano doctor`) can
/// read to learn exactly WHICH instances are blocking compaction and which
/// have already lost their spilled payload.
fn inputs(blockers: &[Key], observed: &[Key], lost: &[Key], live: &[Key]) -> PartitionOrphanInputs {
    PartitionOrphanInputs {
        snapshot_blockers: blockers.to_vec(),
        observed: observed.to_vec(),
        variables_lost: lost.to_vec(),
        live: live.to_vec(),
    }
}

#[test]
fn report_aggregates_blockers_and_orphans_across_partitions() {
    let parts = vec![
        (0u64, inputs(&[11, 12], &[101], &[], &[101])),
        (1u64, inputs(&[12, 13], &[101, 102], &[], &[101, 102])),
        (2u64, inputs(&[], &[], &[], &[])),
    ];
    let report = build_snapshot_blockers_report(&parts);
    assert_eq!(report.snapshot_blockers, vec![11, 12, 13]);
    assert_eq!(report.quarantined_orphans, vec![101, 102]);
    assert_eq!(
        report
            .partitions
            .iter()
            .map(|p| (
                p.partition,
                p.snapshot_blockers.clone(),
                p.quarantined_orphans.clone()
            ))
            .collect::<Vec<_>>(),
        vec![
            (0, vec![11, 12], vec![101]),
            (1, vec![12, 13], vec![101, 102]),
            (2, vec![], vec![]),
        ]
    );
}

/// #1386: a cancelled (no longer live) orphan drops out of the actionable
/// list but stays in the historical `observedOrphans`.
#[test]
fn cancelled_orphan_drops_out_of_pending_list() {
    let report = build_snapshot_blockers_report(&[(0u64, inputs(&[], &[101, 102], &[], &[102]))]);
    assert_eq!(report.quarantined_orphans, vec![102]);
    assert_eq!(report.partitions[0].observed_orphans, vec![101, 102]);
}

/// #1386: after a restart the process-local observation set is empty, but a
/// durable `VariablesLost` incident still surfaces the live orphan.
#[test]
fn durable_variables_lost_incident_surfaces_orphan_after_restart() {
    let report = build_snapshot_blockers_report(&[(0u64, inputs(&[], &[], &[55, 55], &[55]))]);
    assert_eq!(report.quarantined_orphans, vec![55]);
    assert!(report.partitions[0].observed_orphans.is_empty());
}

/// #1386: the report is empty (not an error) when nothing blocks snapshots
/// and no orphan has been quarantined — the steady healthy state.
#[test]
fn report_is_empty_when_healthy() {
    let report = build_snapshot_blockers_report(&[(0u64, PartitionOrphanInputs::default())]);
    assert!(report.snapshot_blockers.is_empty());
    assert!(report.quarantined_orphans.is_empty());
    assert_eq!(report.partitions.len(), 1);
}

/// #1386: the cancel outcome maps to an operator-meaningful HTTP status —
/// 200 when the orphan was cancelled, 404 when no such active instance,
/// 503 on a transient leader transition (retryable), 500 otherwise.
#[test]
fn cancel_outcome_maps_to_http_status() {
    assert_eq!(
        snapshot_blocker_cancel_status(&CancelInstanceOutcome::Canceled),
        StatusCode::OK
    );
    assert_eq!(
        snapshot_blocker_cancel_status(&CancelInstanceOutcome::NotFound("x".into())),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        snapshot_blocker_cancel_status(&CancelInstanceOutcome::Unavailable("x".into())),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        snapshot_blocker_cancel_status(&CancelInstanceOutcome::Forbidden("x".into())),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        snapshot_blocker_cancel_status(&CancelInstanceOutcome::Internal("x".into())),
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

/// #1386: the report serializes to the JSON shape the CLI/runbook document —
/// top-level `snapshotBlockers` / `quarantinedOrphans` plus a per-partition
/// breakdown — so the contract is pinned against drift.
#[test]
fn report_serializes_to_the_documented_json_shape() {
    // A key above 2^53 (JS safe-integer range) must survive exactly.
    let big: Key = 9_007_199_254_740_993;
    let report = build_snapshot_blockers_report(&[(0u64, inputs(&[7], &[big], &[], &[big]))]);
    let json = serde_json::to_value(&report).expect("serialize report");
    assert_eq!(json["snapshotBlockers"], serde_json::json!(["7"]));
    assert_eq!(
        json["quarantinedOrphans"],
        serde_json::json!(["9007199254740993"])
    );
    assert_eq!(
        json["partitions"],
        serde_json::json!([{
            "partition": 0,
            "snapshotBlockers": ["7"],
            "quarantinedOrphans": ["9007199254740993"],
            "observedOrphans": ["9007199254740993"],
        }])
    );
}

/// #1386: the async report reader runs against a real `ServerImpl` (every
/// owned partition's journal behind its engine actor) and returns a
/// well-formed report — empty in the healthy steady state, with one entry
/// per owned partition. Drives the same `handle.with(|journal| …)` path the
/// HTTP handler uses, so the read half is proven end-to-end, not just at
/// the pure-function level.
#[tokio::test]
async fn report_reader_fans_out_across_owned_partitions() {
    let server = build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        cluster::Topology::single(2),
    );
    let report = snapshot_blockers_report(&server).await;
    // Healthy: nothing blocks snapshots, no orphan quarantined.
    assert!(report.snapshot_blockers.is_empty(), "{report:?}");
    assert!(report.quarantined_orphans.is_empty(), "{report:?}");
    // One entry per owned partition, attributed by partition id.
    assert_eq!(
        report
            .partitions
            .iter()
            .map(|p| p.partition)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
}
