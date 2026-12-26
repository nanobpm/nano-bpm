//! #632 rolling-upgrade boundary of the ad-hoc tool-boundary semantics
//! (`CLUSTER_VERSION` 8).
//!
//! Since #632 an interrupting boundary on an ad-hoc tool takes over the
//! tool's execution path: the interrupted tool leaves the container's active
//! set and the agent is re-driven. The previous release left the dead tool in
//! the set. Raft replicas re-plan every committed command, so the new routing
//! applies only to entries the leader marked (once every member supports it,
//! stamped `CLUSTER_VERSION` 8); an unmarked entry (version 7 and below) must
//! apply exactly as the previous release did.
//!
//! The fixture `tests/fixtures/legacy-adhoc-tool-interrupting-boundary.json`
//! is from the PREVIOUS release's engine (pre-#632 main, commit 1a3f1184):
//! the journal of an ad-hoc container whose embedded-subProcess tool carries
//! an interrupting timer boundary (`tests/fixtures/adhoc-tool-interrupting-boundary.bpmn`),
//! the `TriggerTimers` command that fires it, and the events that release
//! produced for it. Both replicas below replay that journal and apply the same
//! command: the version-7 replica must reproduce the recorded events
//! bit-for-bit, and the version-8 replica must run the new routing.
#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::Path;

use nanobpmn_engine_core::{Command, Engine, Event};

struct LegacyCase {
    journal: Vec<Event>,
    command: Command,
    events: Vec<Event>,
}

fn legacy_case() -> LegacyCase {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/legacy-adhoc-tool-interrupting-boundary.json");
    let raw = std::fs::read_to_string(&path).expect("read legacy fixture");
    let mut value: serde_json::Value = serde_json::from_str(&raw).expect("fixture is JSON");
    let mut take = |k: &str| value.get_mut(k).expect(k).take();
    LegacyCase {
        journal: serde_json::from_value(take("journal")).expect("journal decodes"),
        command: serde_json::from_value(take("command")).expect("command decodes"),
        events: serde_json::from_value(take("events")).expect("events decode"),
    }
}

/// A replica that replayed the legacy journal and applies commands at the
/// given cluster version (7: the previous semantics; 8: #632's).
fn replica(journal: &[Event], cluster_version: u32) -> Engine {
    let mut engine = Engine::replay(journal.to_vec());
    engine.set_adhoc_tool_boundaries(cluster_version >= 8);
    engine
}

fn container_active(engine: &Engine) -> (usize, u32) {
    let inst = engine
        .state()
        .instances
        .values()
        .next()
        .expect("the instance");
    let adhoc = inst
        .adhoc_instances
        .values()
        .next()
        .expect("the ad-hoc container");
    (adhoc.active.len(), adhoc.iterations)
}

#[test]
fn version_7_replays_the_previous_release_bit_for_bit() {
    let case = legacy_case();
    let mut engine = replica(&case.journal, 7);
    let events: Vec<Event> = engine
        .apply_command(case.command.clone())
        .expect("the timer fires")
        .to_vec();
    assert_eq!(
        events, case.events,
        "a version-7 entry must apply exactly as the previous release did"
    );
    // The previous release kept the interrupted tool in the active set.
    assert_eq!(container_active(&engine), (1, 0));
}

#[test]
fn version_8_routes_the_interrupting_boundary_and_redrives_the_agent() {
    let case = legacy_case();
    let mut engine = replica(&case.journal, 8);
    let events: Vec<Event> = engine
        .apply_command(case.command.clone())
        .expect("the timer fires")
        .to_vec();
    assert_ne!(events, case.events, "version 8 runs the new routing");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::AdHocToolCompleted { output: None, .. })),
        "the interrupted tool leaves the active set with no output: {events:?}"
    );
    assert_eq!(
        container_active(&engine),
        (0, 1),
        "the active set drained and the agent is re-driven"
    );
}

#[test]
fn the_same_command_diverges_only_by_cluster_version() {
    // Two replicas of each version stay in lockstep with their peers: the
    // outcome is a function of the entry's version, never of the replica.
    let case = legacy_case();
    for version in [7, 8] {
        let mut a = replica(&case.journal, version);
        let mut b = replica(&case.journal, version);
        let ea: Vec<Event> = a.apply_command(case.command.clone()).unwrap().to_vec();
        let eb: Vec<Event> = b.apply_command(case.command.clone()).unwrap().to_vec();
        assert_eq!(ea, eb, "version {version} replicas agree");
    }
}
