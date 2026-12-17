use super::*;

/// A `ProcessInstanceResult` exactly as a pre-8.11-spec peer serializes it.
fn old_peer_process_instance() -> serde_json::Value {
    serde_json::json!({
        "processDefinitionId": "demo",
        "processDefinitionName": null,
        "processDefinitionVersion": 1,
        "processDefinitionVersionTag": null,
        "startDate": "2026-12-01T00:00:00Z",
        "endDate": null,
        "state": "ACTIVE",
        "suspendedDate": null,
        "hasIncident": false,
        "tenantId": "<default>",
        "processInstanceKey": "2251799813685249",
        "processDefinitionKey": "1",
        "parentProcessInstanceKey": null,
        "parentElementInstanceKey": null,
        "rootProcessInstanceKey": null,
        "tags": [],
        "businessId": null
    })
}

#[test]
fn old_peer_body_without_a_newly_required_nullable_field_decodes() {
    // The strict decode is what turned forwarded reads into 500s.
    assert!(
        serde_json::from_value::<models::ProcessInstanceResult>(old_peer_process_instance())
            .is_err()
    );
    let r: models::ProcessInstanceResult =
        decode_peer_body(old_peer_process_instance()).expect("old peer shape decodes");
    assert!(matches!(r.storage_ordinal, types::Nullable::Null));
    let v: Vec<models::ProcessInstanceResult> = decode_peer_vec(serde_json::Value::Array(vec![
        old_peer_process_instance(),
        old_peer_process_instance(),
    ]))
    .expect("old peer array decodes");
    assert_eq!(v.len(), 2);
}

#[test]
fn a_missing_non_nullable_field_is_still_rejected() {
    let mut body = old_peer_process_instance();
    body.as_object_mut()
        .map(|o| o.remove("processDefinitionId"));
    assert!(decode_peer_body::<models::ProcessInstanceResult>(body).is_err());
}
