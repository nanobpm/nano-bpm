//! Legacy `MiBodyCompletion` incident recovery (#1999).
//!
//! Since #1999 a multi-instance body no longer re-applies the activity's
//! output mappings at body completion (Zeebe applies `zeebe:output` per inner
//! instance only), so the current engine can no longer RAISE an
//! `IoMappingRedrive::MiBodyCompletion` incident. Journals and snapshots written
//! before #1999 can still carry one, though, and resolving it must still work.
//!
//! The fixture `tests/fixtures/legacy-mi-body-completion-incident.json` is the
//! event journal the PRE-#1999 engine (commit 5303034) produced for an EMPTY
//! multi-instance loop whose body-level output mapping failed: the body is
//! parked on an `IoMapping` incident with the `MiBodyCompletion` redrive. This
//! test replays it under the current build and resolves the incident.

#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::Path;

use nanobpmn_engine_core::{Command, Engine, Event, IncidentKind, IoMappingRedrive, Value};

fn legacy_journal() -> Vec<Event> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/legacy-mi-body-completion-incident.json");
    let raw = std::fs::read_to_string(&path).expect("read legacy fixture");
    serde_json::from_str(&raw).expect("legacy journal decodes under the current build")
}

#[test]
fn legacy_mi_body_completion_incident_replays_and_resolves_without_body_mappings() {
    let mut engine = Engine::replay(legacy_journal());

    // The replayed state carries the pre-#1999 incident, body still parked.
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "one legacy incident: {active:?}");
    assert_eq!(active[0].kind, IncidentKind::IoMapping);
    assert_eq!(active[0].redrive, Some(IoMappingRedrive::MiBodyCompletion));
    assert_eq!(active[0].element_id, "each");
    let incident_key = active[0].key;
    let inst = active[0].instance_key;
    assert!(!engine.is_completed(inst), "body parked on the incident");

    // Resolve WITHOUT fixing `badOut`: the redrive must not evaluate the
    // (now never-applied) body-level output mapping, so it cannot fail again.
    let events = engine
        .apply_command(Command::resolve_incident(incident_key))
        .expect("resolve the legacy incident");

    assert!(
        engine.active_incidents().is_empty(),
        "no incident remains after the redrive: {:?}",
        engine.active_incidents()
    );
    assert!(
        engine.is_completed(inst),
        "the body completes and the process finishes; events: {events:?}"
    );

    // Merge every variable write the redrive emitted (root and scoped).
    let mut written = std::collections::BTreeMap::new();
    for event in &events {
        match event {
            Event::VariablesUpdated { variables, .. }
            | Event::ScopedVariablesUpdated { variables, .. } => {
                written.extend(variables.clone());
            }
            _ => {}
        }
    }
    assert_eq!(
        written.get("results"),
        Some(&Value::List(Vec::new())),
        "the aggregated output collection propagates; events: {events:?}"
    );
    assert_eq!(
        written.get("summary"),
        None,
        "no body-level output mapping runs on the redrive; events: {events:?}"
    );
}
