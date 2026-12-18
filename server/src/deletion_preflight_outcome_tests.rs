use nanobpmn_engine_core::EngineError;
use nanobpmn_engine_core::identity::authz::AuthorizationRejectionType;

use super::deletion_preflight_outcome;

/// #2828 review: an unauthorized caller fails fast with 403, and a
/// preflight that times out or cannot read the partition refuses (503)
/// instead of letting the deletion attempt and its fences — which block
/// instance creation for everyone — be committed.
#[test]
fn refuses_unauthorized_and_fails_closed_on_timeout() {
    let refused = deletion_preflight_outcome(Some(Err(EngineError::AuthorizationRejected {
        kind: AuthorizationRejectionType::Forbidden,
        message: "no DELETE_PROCESS".into(),
    })));
    assert_eq!(refused.map_err(|(s, _)| s), Err(403));
    let timed_out = deletion_preflight_outcome(None);
    assert_eq!(timed_out.map_err(|(s, _)| s), Err(503));
    assert_eq!(deletion_preflight_outcome(Some(Ok(()))), Ok(()));
}
