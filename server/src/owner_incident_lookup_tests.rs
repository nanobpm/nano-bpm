//! #4661: an owner's failed incident lookup must surface as its own outcome,
//! never be mistaken for a missing incident (which returns the engine's 409).

use super::*;

#[test]
fn owner_lookup_failures_propagate_instead_of_reading_as_absent() {
    use ResolveIncidentOutcome as Out;
    let classify = ServerImpl::classify_owner_incident_lookup;
    assert!(matches!(classify(503, None), Err(Out::Unavailable(_))));
    assert!(matches!(classify(500, None), Err(Out::Internal(_))));
    assert!(matches!(classify(502, None), Err(Out::Internal(_))));
    assert!(matches!(classify(403, None), Err(Out::Forbidden(_))));
    assert!(matches!(classify(200, None), Err(Out::Internal(_))));
    assert!(matches!(classify(404, None), Ok(None)));
    let job = serde_json::json!({ "errorType": "JOB_NO_RETRIES", "jobKey": "42" });
    assert!(matches!(classify(200, Some(&job)), Ok(Some(42))));
    let other = serde_json::json!({ "errorType": "IO_MAPPING_ERROR", "jobKey": "42" });
    assert!(matches!(classify(200, Some(&other)), Ok(None)));
}
