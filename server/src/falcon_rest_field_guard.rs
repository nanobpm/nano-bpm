//! FALCON ↔ REST request-field parity guard (#2614).
//!
//! The FALCON client frames (`ClientFrame` in `nano-falcon-protocol`) are
//! hand-written outside the generated REST surface (docs/falcon-design.md
//! §13.8). Each public command frame stands in for a REST operation, so a
//! field the REST request accepts but the frame lacks is a silent gap:
//! `ClientFrame` does not deny unknown fields, so an SDK sending it over
//! FALCON has it ignored (the `failJob` `variables` gap, #2614).
//!
//! This guard derives both sides — the REST request fields from the served,
//! preprocessed spec (via [`request_field_guard`](crate::request_field_guard))
//! and the frame fields from the `schemars` schema derived from `ClientFrame`
//! — and fails when a REST field of a mapped operation is neither a frame
//! field (directly or through [`RENAMES`]) nor listed in [`EXCEPTIONS`] with a
//! reason or a tracking issue. Every public client frame (as documented in
//! `docs/falcon.asyncapi.yaml`, itself pinned to `ClientFrame::is_public`) must
//! be mapped in [`FRAME_OPERATIONS`] or listed in [`NO_REST_COUNTERPART`].
//! Stale entries in any table fail the guard too.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::request_field_guard::{repo_root, served_request_fields_by_operation};

/// Public command frame tag → (served REST operation, the request schemas
/// whose top-level properties the frame must cover).
const FRAME_OPERATIONS: &[(&str, &str, &[&str])] = &[
    ("subscribe", "activate_jobs", &["JobActivationRequest"]),
    (
        "createInstance",
        "create_process_instance",
        &[
            "ProcessInstanceCreationInstructionBase",
            "ProcessInstanceCreationInstructionById",
            "ProcessInstanceCreationInstructionByKey",
            "ProcessInstanceCreationInstructionByVersionTag",
        ],
    ),
    ("completeJob", "complete_job", &["JobCompletionRequest"]),
    ("failJob", "fail_job", &["JobFailRequest"]),
    ("throwError", "throw_job_error", &["JobErrorRequest"]),
];

/// Public frames with no REST request counterpart, and why.
const NO_REST_COUNTERPART: &[(&str, &str)] = &[
    (
        "jobCredits",
        "stream flow control: replenishes job-push demand; REST activation is pull",
    ),
    (
        "awaitInstance",
        "stream recovery: re-await a known instance's outcome after a reconnect",
    ),
    ("heartbeat", "stream liveness keep-alive"),
];

/// `(frame, REST field, frame field)`: the frame carries the REST field under
/// another name.
const RENAMES: &[(&str, &str, &str)] = &[("subscribe", "type", "jobType")];

/// `(frame, REST field, reason or tracking issue)`: a REST field the frame
/// deliberately does not carry.
const EXCEPTIONS: &[(&str, &str, &str)] = &[
    (
        "subscribe",
        "maxJobsToActivate",
        "push model: delivery is bounded by jobCredits, not a per-request batch size",
    ),
    (
        "subscribe",
        "requestTimeout",
        "push model: a subscription is open-ended, there is no long-poll to time out",
    ),
    ("subscribe", "tenantIds", "#2620"),
    ("subscribe", "tenantFilter", "#2620"),
    (
        "completeJob",
        "result",
        "the Camunda JobResult union is carried as the typed adhocResult / taskResult fields",
    ),
    ("createInstance", "businessId", "#2619"),
    ("createInstance", "operationReference", "#2619"),
    ("createInstance", "processDefinitionVersion", "#2619"),
    ("createInstance", "processDefinitionVersionTag", "#2619"),
    ("createInstance", "runtimeInstructions", "#2619"),
    ("createInstance", "startInstructions", "#2619"),
    ("createInstance", "tags", "#2619"),
    ("createInstance", "tenantId", "#2619"),
];

/// Frame tag → its field names, from the schema derived from `ClientFrame`.
fn frame_fields() -> BTreeMap<String, BTreeSet<String>> {
    let root = nano_falcon_protocol::client_frame_schema();
    let mut out = BTreeMap::new();
    for variant in root["oneOf"]
        .as_array()
        .expect("ClientFrame derives a oneOf")
    {
        let props = variant["properties"]
            .as_object()
            .expect("frame variant has properties");
        let tag = props["type"]
            .get("const")
            .or_else(|| props["type"]["enum"].get(0))
            .and_then(Value::as_str)
            .expect("frame variant has a const type tag")
            .to_string();
        out.insert(tag, props.keys().cloned().collect());
    }
    out
}

/// Public client frame tags, as documented in `docs/falcon.asyncapi.yaml`'s
/// `sendCommand` operation (pinned to `ClientFrame::is_public` by
/// `falcon::asyncapi_spec_guard`).
fn public_client_tags() -> BTreeSet<String> {
    let path = repo_root().join("docs/falcon.asyncapi.yaml");
    let text = std::fs::read_to_string(&path).expect("read falcon.asyncapi.yaml");
    let spec: Value = serde_yaml::from_str(&text).expect("falcon.asyncapi.yaml parses");
    let resolve = |r: &str| -> Value {
        let mut node = &spec;
        for seg in r.trim_start_matches("#/").split('/') {
            node = &node[seg];
        }
        node.clone()
    };
    spec["operations"]["sendCommand"]["messages"]
        .as_array()
        .expect("sendCommand lists its messages")
        .iter()
        .map(|m| {
            let channel_msg = resolve(m["$ref"].as_str().expect("message $ref"));
            let component = resolve(channel_msg["$ref"].as_str().expect("component $ref"));
            let payload = resolve(component["payload"]["$ref"].as_str().expect("payload $ref"));
            payload["properties"]["type"]["const"]
                .as_str()
                .expect("documented frame has a const type")
                .to_string()
        })
        .collect()
}

/// The `(frame, REST field)` gaps and stale table entries for the given
/// inputs. Pure, so the guard logic itself is unit-tested below.
fn violations(
    frames: &BTreeMap<String, BTreeSet<String>>,
    rest_by_op: &BTreeMap<String, BTreeSet<String>>,
    public: &BTreeSet<String>,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut classified = BTreeSet::new();
    let mut used_renames = BTreeSet::new();
    let mut used_exceptions = BTreeSet::new();
    for &(tag, op, schemas) in FRAME_OPERATIONS {
        classified.insert(tag.to_string());
        let Some(frame) = frames.get(tag) else {
            out.push(format!("{tag}: mapped but not a ClientFrame variant"));
            continue;
        };
        let Some(rest) = rest_by_op.get(op) else {
            out.push(format!("{tag}: REST operation {op} is not served"));
            continue;
        };
        let mut rest_fields = BTreeSet::new();
        for field in rest {
            let Some((schema, prop)) = field.split_once('.') else {
                continue;
            };
            if schemas.contains(&schema) && !prop.contains(['.', '=']) {
                rest_fields.insert(prop.to_string());
            }
        }
        if rest_fields.is_empty() {
            out.push(format!("{tag}: no REST fields found for {op} {schemas:?}"));
        }
        for field in &rest_fields {
            if let Some(&(_, _, to)) = RENAMES.iter().find(|(t, f, _)| *t == tag && f == field) {
                used_renames.insert((tag, field.clone()));
                if !frame.contains(to) {
                    out.push(format!(
                        "{tag}.{field}: renamed to `{to}`, not a frame field"
                    ));
                }
                continue;
            }
            if frame.contains(field) {
                continue;
            }
            if EXCEPTIONS.iter().any(|(t, f, _)| *t == tag && f == field) {
                used_exceptions.insert((tag, field.clone()));
                continue;
            }
            out.push(format!(
                "{tag}.{field}: REST {op} accepts it but the FALCON frame does not \
                 (add it to ClientFrame, or list it in EXCEPTIONS with a reason/issue)"
            ));
        }
        for (t, f, _) in RENAMES.iter().filter(|(t, _, _)| *t == tag) {
            if !used_renames.contains(&(*t, f.to_string())) {
                out.push(format!("{t}.{f}: stale RENAMES entry (not a REST field)"));
            }
        }
        for (t, f, _) in EXCEPTIONS.iter().filter(|(t, _, _)| *t == tag) {
            if frame.contains(*f) {
                out.push(format!(
                    "{t}.{f}: stale EXCEPTIONS entry (the frame carries it)"
                ));
            } else if !used_exceptions.contains(&(*t, f.to_string())) {
                out.push(format!(
                    "{t}.{f}: stale EXCEPTIONS entry (not a REST field)"
                ));
            }
        }
    }
    for &(tag, _) in NO_REST_COUNTERPART {
        if !classified.insert(tag.to_string()) {
            out.push(format!(
                "{tag}: both mapped and listed without a REST counterpart"
            ));
        }
    }
    for tag in public {
        if !classified.contains(tag) {
            out.push(format!(
                "{tag}: public FALCON frame neither mapped to a REST operation in \
                 FRAME_OPERATIONS nor listed in NO_REST_COUNTERPART"
            ));
        }
    }
    for tag in &classified {
        if !public.contains(tag) {
            out.push(format!("{tag}: classified but not a public FALCON frame"));
        }
    }
    for (tag, _, _) in RENAMES.iter().chain(EXCEPTIONS) {
        if !FRAME_OPERATIONS.iter().any(|(t, _, _)| t == tag) {
            out.push(format!("{tag}: table entry for an unmapped frame"));
        }
    }
    out
}

#[test]
fn falcon_command_frames_cover_their_rest_request_fields() {
    let (_, rest_by_op) = served_request_fields_by_operation();
    let problems = violations(&frame_fields(), &rest_by_op, &public_client_tags());
    assert!(
        problems.is_empty(),
        "FALCON frames drifted from their REST requests (server/src/falcon_rest_field_guard.rs):\n  {}",
        problems.join("\n  ")
    );
}

#[test]
fn every_exception_carries_a_reason_or_an_issue() {
    for (tag, field, why) in EXCEPTIONS {
        let issue = why
            .strip_prefix('#')
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
        assert!(
            issue || why.len() > 20,
            "{tag}.{field}: an exception needs a reason or a `#<issue>`"
        );
    }
}

/// The guard catches the #2614 defect class: a REST field missing from the
/// frame (the pre-fix `failJob` without `variables`).
#[test]
fn a_rest_field_missing_from_the_frame_is_reported() {
    let mut frames = frame_fields();
    frames
        .get_mut("failJob")
        .expect("failJob frame")
        .remove("variables");
    let (_, rest_by_op) = served_request_fields_by_operation();
    let problems = violations(&frames, &rest_by_op, &public_client_tags());
    assert!(
        problems.iter().any(|p| p.starts_with("failJob.variables:")),
        "{problems:?}"
    );
}

/// An unclassified public frame is reported, so a new command frame cannot
/// skip the mapping.
#[test]
fn an_unclassified_public_frame_is_reported() {
    let (_, rest_by_op) = served_request_fields_by_operation();
    let mut public = public_client_tags();
    public.insert("newCommand".to_string());
    let problems = violations(&frame_fields(), &rest_by_op, &public);
    assert!(
        problems.iter().any(|p| p.starts_with("newCommand:")),
        "{problems:?}"
    );
}
