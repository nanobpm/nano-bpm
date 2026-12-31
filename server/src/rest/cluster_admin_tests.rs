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

fn at(ms: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp_millis(ms).expect("valid instant")
}

#[test]
fn a_wholly_pre_epoch_window_is_empty() {
    assert_eq!(usage_window_ms(&at(-120_000), &at(-1)), None);
}

#[test]
fn a_window_straddling_the_epoch_clamps_its_start() {
    assert_eq!(usage_window_ms(&at(-5), &at(0)), Some((0, 0)));
    assert_eq!(usage_window_ms(&at(10), &at(20)), Some((10, 20)));
}
