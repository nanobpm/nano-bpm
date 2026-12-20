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
