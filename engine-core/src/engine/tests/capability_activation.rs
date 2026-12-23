//! #4237: the generic one-way capability activation latch. The host passes
//! the capabilities a replicated envelope activates; the first command applied
//! under it records `CapabilitiesActivated` for the names not yet activated,
//! and the set survives later unmarked commands, replay and snapshots.

use super::*;

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| (*s).to_string()).collect()
}

fn activations(events: &[Event]) -> Vec<Vec<String>> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::CapabilitiesActivated { features, .. } => Some(features.clone()),
            _ => None,
        })
        .collect()
}

fn tick(engine: &mut Engine) -> Vec<Event> {
    engine
        .apply_command(Command::TriggerTimers { now: 1 })
        .unwrap()
}

#[test]
fn the_first_envelope_records_each_new_capability_once_sorted() {
    let mut engine = Engine::new();
    engine.set_capability_activation_envelope(names(&["b-v1", "a-v1", "b-v1"]));
    let first = tick(&mut engine);
    assert_eq!(activations(&first), vec![names(&["a-v1", "b-v1"])]);
    assert!(engine.capability_activated("a-v1"));
    assert!(engine.capability_activated("b-v1"));
    // The envelope is per command: the next command, unmarked, records
    // nothing and the latch stays.
    let second = tick(&mut engine);
    assert!(activations(&second).is_empty());
    assert!(engine.capability_activated("a-v1"));
    // A later envelope records only what is new.
    engine.set_capability_activation_envelope(names(&["a-v1", "c-v1"]));
    let third = tick(&mut engine);
    assert_eq!(activations(&third), vec![names(&["c-v1"])]);
    engine.set_capability_activation_envelope(names(&["a-v1"]));
    assert!(activations(&tick(&mut engine)).is_empty());
}

#[test]
fn an_empty_envelope_records_nothing_and_keeps_the_older_snapshot_format() {
    let mut engine = Engine::new();
    engine.set_capability_activation_envelope(Vec::new());
    assert!(activations(&tick(&mut engine)).is_empty());
    assert!(engine.activated_capabilities().is_empty());
    assert!(
        engine.state().snapshot_format_version()
            <= crate::PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION
    );
}

#[test]
fn the_latch_survives_replay_and_selects_the_new_snapshot_format() {
    let mut engine = Engine::new();
    engine.set_capability_activation_envelope(names(&["x-v1"]));
    let events = tick(&mut engine);
    assert_eq!(
        engine.state().snapshot_format_version(),
        crate::SNAPSHOT_FORMAT_VERSION
    );
    let mut replayed = crate::state::State::default();
    for event in &events {
        crate::state::apply(&mut replayed, event);
    }
    assert!(replayed.activated_capabilities.contains("x-v1"));
}

#[cfg(feature = "serde")]
#[test]
fn the_latch_survives_a_snapshot_round_trip() {
    let mut engine = Engine::new();
    engine.set_capability_activation_envelope(names(&["x-v1"]));
    tick(&mut engine);
    let json = serde_json::to_string(&engine.snapshot()).unwrap();
    let restored = Engine::from_snapshot(serde_json::from_str(&json).unwrap());
    assert!(restored.capability_activated("x-v1"));
}
