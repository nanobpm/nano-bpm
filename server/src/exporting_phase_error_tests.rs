use super::*;

/// #3276 review: an `EXPORTER:PAUSE` refusal stays `FORBIDDEN` (answered
/// `403` by `engine_forbidden`), never a retryable `503`.
#[test]
fn forbidden_stays_forbidden_and_only_unavailability_is_503() {
    let forbidden = exporting_phase_error((403, "no EXPORTER:PAUSE".into()))
        .expect("FORBIDDEN rides the 500 variant");
    let body = serde_json::to_vec(&forbidden).expect("problem json");
    assert!(engine_forbidden::is_forbidden_problem(&body));
    let internal = exporting_phase_error((500, "boom".into())).expect("500 variant");
    assert!(!engine_forbidden::is_forbidden_problem(
        &serde_json::to_vec(&internal).expect("problem json")
    ));
    assert!(exporting_phase_error((503, "busy".into())).is_err());
}

/// #3740: a follower still `EXPORTING` after the quorum committed `PAUSED`
/// makes the aggregated status `MIXED`, never `PAUSED`.
#[test]
fn lagging_follower_reads_mixed() {
    use nanobpmn_engine_core::{AggregatedExportingPhase as A, ExportingPhase as P};
    let phases =
        collect_replica_exporting_phases(vec![Ok(P::Paused), Ok(P::Paused), Ok(P::Exporting)])
            .expect("every replica answered");
    assert_eq!(phases.len(), 3, "every replica's phase is aggregated");
    assert!(matches!(
        nanobpmn_engine_core::aggregate_exporting_phases(&phases),
        A::Mixed
    ));
    let agreed = collect_replica_exporting_phases(vec![Ok(P::Paused), Ok(P::Paused)]).expect("ok");
    assert!(matches!(
        nanobpmn_engine_core::aggregate_exporting_phases(&agreed),
        A::Paused
    ));
}

/// #3740: a replica that cannot be checked is never skipped: the status is
/// a 503, even when every reachable replica agrees.
#[test]
fn unreachable_replica_is_503() {
    use nanobpmn_engine_core::ExportingPhase as P;
    let err = collect_replica_exporting_phases(vec![
        Ok(P::Paused),
        Err((503, "replica 2 unreachable".into())),
        Ok(P::Paused),
    ])
    .expect_err("an unchecked replica fails closed");
    assert_eq!(err.0, 503);
    assert!(exporting_phase_error(err).is_err(), "rendered as 503");
    assert_eq!(
        collect_replica_exporting_phases(Vec::new())
            .expect_err("empty")
            .0,
        503
    );
}

/// #3740 review: a local replica read is bounded like the remote one: a
/// stalled actor (never answers) and a dead one (`None`) are both 503.
#[tokio::test(start_paused = true)]
async fn stalled_or_dead_local_read_is_503() {
    let bound = std::time::Duration::from_millis(50);
    let stalled = bounded_exporting_read::<u8, _>(
        0,
        bound,
        std::future::pending::<Option<Result<u8, (u16, String)>>>(),
    )
    .await
    .expect_err("a stalled actor must not hang the read");
    assert_eq!(stalled.0, 503);
    let dead = bounded_exporting_read::<u8, _>(0, bound, async { None })
        .await
        .expect_err("dead actor");
    assert_eq!(dead.0, 503);
    let ok = bounded_exporting_read(0, bound, async { Some(Ok(7u8)) }).await;
    assert_eq!(ok, Ok(7));
}
