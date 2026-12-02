use super::*;

fn ev(id: &str, key: &str, dup: bool) -> (String, String, bool) {
    (id.to_string(), key.to_string(), dup)
}

#[test]
fn matches_each_submitted_id_to_its_event() {
    let out = correlate_created_history(
        vec!["a".into(), "b".into()],
        vec![ev("a", "10", false), ev("b", "11", true)],
    )
    .expect("all ids correlate");
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].history_item_id, "a");
    assert_eq!(out[0].history_item_key.0, "10");
    assert!(!out[0].is_duplicate);
    assert_eq!(out[1].history_item_id, "b");
    assert_eq!(out[1].history_item_key.0, "11");
    assert!(out[1].is_duplicate);
}

#[test]
fn matches_by_id_out_of_emission_order() {
    let out = correlate_created_history(
        vec!["a".into(), "b".into()],
        vec![ev("b", "11", false), ev("a", "10", false)],
    )
    .expect("all ids correlate");
    assert_eq!(out[0].history_item_key.0, "10");
    assert_eq!(out[1].history_item_key.0, "11");
}

#[test]
fn two_blank_ids_consume_events_in_request_order() {
    // Regression: an index-based positional fallback used to 500 on the second
    // blank-id item because `created` shrinks while the index grows.
    let out = correlate_created_history(
        vec![String::new(), String::new()],
        vec![ev("", "10", false), ev("", "11", true)],
    )
    .expect("blank ids correlate positionally");
    assert_eq!(out[0].history_item_key.0, "10");
    assert!(!out[0].is_duplicate);
    assert_eq!(out[1].history_item_key.0, "11");
    assert!(out[1].is_duplicate);
}

#[test]
fn blank_id_falls_back_after_id_match_consumed() {
    let out = correlate_created_history(
        vec!["a".into(), String::new()],
        vec![ev("a", "10", false), ev("", "11", false)],
    )
    .expect("mixed ids correlate");
    assert_eq!(out[0].history_item_key.0, "10");
    assert_eq!(out[1].history_item_key.0, "11");
}

#[test]
fn fewer_events_than_submitted_fails() {
    assert!(
        correlate_created_history(vec!["a".into(), "b".into()], vec![ev("a", "10", false)])
            .is_none()
    );
}

#[test]
fn lease_token_resolution() {
    let s = |v: &str| Some(v.to_string());
    assert_eq!(resolve_lease_token(s("c"), None), Ok((s("c"), false)));
    assert_eq!(resolve_lease_token(None, s("l")), Ok((s("l"), true)));
    assert_eq!(resolve_lease_token(s("x"), s("x")), Ok((s("x"), true)));
    assert_eq!(resolve_lease_token(None, None), Ok((None, false)));
    assert_eq!(
        resolve_lease_token(s("a"), s("b")),
        Err(ConflictingLeaseTokens)
    );
}

fn create_body(history: serde_json::Value) -> String {
    serde_json::json!({
        "elementInstanceKey": "7",
        "jobKey": "9",
        "jobLeaseToken": "lease",
        "history": history,
    })
    .to_string()
}

fn turn(id: &str) -> serde_json::Value {
    serde_json::json!({
        "historyItemId": id,
        "loopIteration": 1,
        "producedAt": "2026-01-02T05:04:05.250+02:00",
        "role": "CONFIGURATION",
        "content": [{ "contentType": "TEXT", "text": "hi" }],
        "systemPrompt": [{ "contentType": "OBJECT", "object": { "a": 1 } }],
        "model": "m",
        "provider": "p",
        "limits": { "maxTokens": 10, "maxModelCalls": 2, "maxToolCalls": 3 },
        "tools": [{ "name": "t", "description": null, "elementId": "e" }],
        "toolCalls": [{ "toolCallId": "c1", "toolName": "t", "elementId": null, "arguments": { "x": true } }],
        "metrics": { "inputTokens": 4 },
    })
}

#[test]
fn create_converts_every_turn_field() {
    let body: models::AgentInstanceCreationRequest =
        decode_request(&create_body(serde_json::json!([turn("h1")]))).expect("decodes");
    let create = create_agent_instance(&body, Some("lease")).expect("valid");
    assert_eq!(create.element_instance_key, 7);
    assert_eq!(create.job_key, 9);
    assert_eq!(create.submitted_ids(), vec!["h1".to_string()]);
    let t = &create.history[0];
    assert_eq!(t.produced_at, 1_767_323_045_250);
    assert_eq!(t.role, AgentHistoryRole::Configuration);
    assert_eq!(
        t.changed_attributes,
        [
            "model",
            "provider",
            "systemPrompt",
            "tools",
            "maxTokens",
            "maxModelCalls",
            "maxToolCalls"
        ]
    );
    assert_eq!(t.limits.as_ref().map(|l| l.max_tool_calls), Some(3));
    assert_eq!(t.tools[0].description, None);
    assert_eq!(t.tools[0].element_id.as_deref(), Some("e"));
    assert_eq!(t.tool_calls[0].arguments.as_deref(), Some(r#"{"x":true}"#));
    assert_eq!(
        t.system_prompt.as_ref().map(|p| p[0].object.clone()),
        Some(Some(r#"{"a":1}"#.to_string()))
    );
    assert_eq!(t.metrics.as_ref().map(|m| m.input_tokens), Some(Some(4)));
    assert_eq!(t.job_lease, "lease");
    assert!(matches!(
        create.into_command(),
        Command::CreateAgentInstance { job_key: 9, .. }
    ));
}

#[test]
fn create_rejections() {
    let body: models::AgentInstanceCreationRequest =
        decode_request(&create_body(serde_json::json!([turn(" ")]))).expect("decodes");
    assert_eq!(
        create_agent_instance(&body, Some("l")).map(|_| ()),
        Err(Rejection::new("historyItemId must be nonblank."))
    );
    assert_eq!(
        create_agent_instance(&body, None)
            .map(|_| ())
            .unwrap_err()
            .detail,
        "A positive jobKey and a jobLease string are required."
    );
    // Empty history and an unknown property are rejected at decode.
    assert!(
        decode_request::<models::AgentInstanceCreationRequest>(&create_body(serde_json::json!([])))
            .is_err()
    );
    let mut unknown: serde_json::Value =
        serde_json::from_str(&create_body(serde_json::json!([turn("h")]))).expect("json");
    unknown["bogus"] = serde_json::json!(1);
    assert!(decode_request::<models::AgentInstanceCreationRequest>(&unknown.to_string()).is_err());
    assert!(decode_request::<models::AgentInstanceCreationRequest>("").is_err());
    // Whitespace is a JSON syntax error (as the gateway's `Json` extractor
    // answers it), never the absent-body rejection (#2173).
    let ws = decode_request::<models::AgentInstanceCreationRequest>(" \n ").expect_err("ws");
    assert_ne!(ws.detail, "request body is required");
    let syntax = serde_json::from_str::<serde_json::Value>(" \n ").expect_err("syntax");
    assert_eq!(
        Some(ws.detail),
        crate::json_syntax_detail(" \n ", Some(&syntax.to_string()))
    );
    let empty = decode_request::<models::AgentInstanceCreationRequest>("").expect_err("empty");
    assert_eq!(empty.detail, "request body is required");
}

#[test]
fn update_converts_and_rejects() {
    let raw = serde_json::json!({
        "elementInstanceKey": "7",
        "jobKey": "9",
        "jobLeaseToken": "lease",
        "status": "THINKING",
        "history": [turn("h1")],
    });
    let body: models::AgentInstanceUpdateRequest =
        decode_request(&raw.to_string()).expect("decodes");
    let update = update_agent_instance("5", &body, Some("lease")).expect("valid");
    assert_eq!(update.agent_instance_key, 5);
    assert_eq!(update.status, Some(AgentInstanceStatus::Thinking));
    assert_eq!(update.submitted_ids(), vec!["h1".to_string()]);
    assert_eq!(
        update_agent_instance("x", &body, Some("l"))
            .map(|_| ())
            .unwrap_err()
            .detail,
        "Agent instance key 'x' is not a valid key."
    );
    assert_eq!(
        update_agent_instance("0", &body, Some("l"))
            .map(|_| ())
            .unwrap_err()
            .detail,
        "Agent and element instance keys must be positive."
    );
    let mut completed = raw.clone();
    completed["status"] = serde_json::json!("COMPLETED");
    assert!(decode_request::<models::AgentInstanceUpdateRequest>(&completed.to_string()).is_err());
}

#[test]
fn pre_epoch_produced_at_is_rejected_on_create_and_update() {
    let expected = Err(Rejection::new(
        "producedAt must not precede the Unix epoch.",
    ));
    for at in ["1969-12-31T23:59:59Z", "1969-12-31T23:59:59.999Z"] {
        let mut item = turn("h1");
        item["producedAt"] = serde_json::json!(at);
        let body: models::AgentInstanceCreationRequest =
            decode_request(&create_body(serde_json::json!([item.clone()]))).expect("decodes");
        assert_eq!(
            create_agent_instance(&body, Some("lease")).map(|_| ()),
            expected
        );
        let raw = serde_json::json!({
            "elementInstanceKey": "7", "jobKey": "9", "jobLeaseToken": "lease",
            "status": "THINKING", "history": [item],
        });
        let body: models::AgentInstanceUpdateRequest =
            decode_request(&raw.to_string()).expect("decodes");
        assert_eq!(
            update_agent_instance("5", &body, Some("lease")).map(|_| ()),
            expected
        );
    }
    // The epoch itself is valid.
    let mut item = turn("h1");
    item["producedAt"] = serde_json::json!("1970-01-01T00:00:00Z");
    let body: models::AgentInstanceCreationRequest =
        decode_request(&create_body(serde_json::json!([item]))).expect("decodes");
    assert_eq!(
        create_agent_instance(&body, Some("lease"))
            .expect("valid")
            .history[0]
            .produced_at,
        0
    );
}

/// Every rejection carries the title the gateway's error-parity layer gives
/// it, so the WASM surface (no such layer) and REST answer the same
/// ProblemDetail title: unreadable input is `Bad Request`, a validation
/// failure `INVALID_ARGUMENT`, as on Camunda 8.10 (#2102).
#[test]
fn decode_rejections_are_bad_request_and_missing_fields_invalid_argument() {
    let mut unknown =
        serde_json::from_str::<serde_json::Value>(&create_body(serde_json::json!([turn("h")])))
            .expect("json");
    unknown["bogus"] = serde_json::json!(1);
    for raw in ["", "{", "null", &unknown.to_string()] {
        let r = decode_request::<models::AgentInstanceCreationRequest>(raw)
            .map(|_| ())
            .unwrap_err();
        assert_eq!(r.title, BAD_REQUEST_TITLE, "{raw}: {r:?}");
    }
    let r = decode_request::<models::AgentInstanceCreationRequest>("{}")
        .map(|_| ())
        .unwrap_err();
    assert_eq!(r.title, INVALID_ARGUMENT_TITLE, "{r:?}");
}

/// Every validation rejection carries `INVALID_ARGUMENT`.
#[test]
fn every_rejection_uses_the_invalid_argument_title() {
    let body: models::AgentInstanceCreationRequest =
        decode_request(&create_body(serde_json::json!([turn("h")]))).expect("decodes");
    let rejections = [
        create_agent_instance(&body, None).map(|_| ()).unwrap_err(),
        Rejection::from(ConflictingLeaseTokens),
    ];
    for r in rejections {
        assert_eq!(r.title, INVALID_ARGUMENT_TITLE, "{r:?}");
        assert_eq!(INVALID_ARGUMENT_TITLE, "INVALID_ARGUMENT");
    }
}
