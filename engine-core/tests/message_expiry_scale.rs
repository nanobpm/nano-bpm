//! #2204 — message TTL expiry at scale. 100k buffered messages with mixed
//! TTLs are swept by `TriggerTimers` through the ordered deadline index
//! (`O(expired × log n)` per sweep, not a scan of the whole buffer), and the
//! journal replays to the same state the writer reached (replica-identical).
//!
//! An integration test on purpose: the in-crate test build re-checks every
//! state index after each command (`O(n)` per command), which would make a
//! 100k run quadratic by construction. Here the production build runs, so the
//! test's own cost is the bound: a sweep or replay path that regressed to a
//! per-sweep buffer scan (100k × sweeps) or a per-removal queue scan blows the
//! suite's time budget instead of passing quietly.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::BTreeMap;

use nanobpmn_engine_core::{Command, Engine, Event, Key, ProcessBuilder};

const MESSAGES: u64 = 100_000;
/// Every sweep is 1s apart; TTLs spread over this many sweeps.
const SWEEPS: u64 = 200;

fn publish(name: &str, key: &str, ttl: u64) -> Command {
    Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: name.into(),
        correlation_key: key.into(),
        variables: BTreeMap::new(),
        business_id: None,
        message_key: None,
        time_to_live: Some(ttl),
        message_id: None,
        deadline: None,
    }
}

/// Deterministic, scattered TTL in `1..=SWEEPS` seconds.
fn mixed_ttl(i: u64) -> u64 {
    (i.wrapping_mul(2_654_435_761) % SWEEPS + 1) * 1_000
}

fn expired_keys(events: &[Event]) -> Vec<Key> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::MessageExpired { message_key, .. } => Some(*message_key),
            Event::MessageStartDeferredRemoved { message_key, .. } => Some(*message_key),
            _ => None,
        })
        .collect()
}

/// Runs `SWEEPS` one-second sweeps, checking each removes exactly the
/// entries due at that instant; returns the journal of the sweeps.
fn sweep_all(engine: &mut Engine, due_per_sweep: &BTreeMap<u64, u64>) -> Vec<Event> {
    let mut log = Vec::new();
    for sweep in 1..=SWEEPS {
        let now = sweep * 1_000;
        let events = engine
            .apply_command_at(Command::TriggerTimers { now }, now)
            .unwrap();
        assert_eq!(
            expired_keys(&events).len() as u64,
            due_per_sweep.get(&now).copied().unwrap_or(0),
            "sweep at {now}"
        );
        log.extend(events);
    }
    log
}

#[test]
fn hundred_thousand_mixed_ttl_buffered_messages_expire_replica_identically() {
    let mut engine = Engine::new();
    let mut log = Vec::new();
    let mut due: BTreeMap<u64, u64> = BTreeMap::new();
    for i in 0..MESSAGES {
        let ttl = mixed_ttl(i);
        *due.entry(ttl).or_default() += 1;
        log.extend(
            engine
                .apply_command_at(publish("m", &format!("k{}", i % 1_009), ttl), 0)
                .unwrap(),
        );
    }
    assert_eq!(engine.state().buffered_messages.len() as u64, MESSAGES);

    // Replay at the high-water mark rebuilds the index in one pass.
    let replayed = Engine::replay(log.clone());
    assert_eq!(replayed.state(), engine.state());

    log.extend(sweep_all(&mut engine, &due));
    assert!(engine.state().buffered_messages.is_empty());
    assert!(engine.state().buffered_by_deadline.is_empty());

    let replayed = Engine::replay(log);
    assert_eq!(replayed.state(), engine.state(), "replica-identical");
}

#[test]
fn hundred_thousand_mixed_ttl_deferred_starts_expire_replica_identically() {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("p")
        .message_start_event("ms", "go")
        .service_task("work", "w")
        .end_event("end")
        .connect("ms", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut log = engine.apply_command(Command::DeployProcess(def)).unwrap();
    // The first publish starts the lock holder; every later one, on the same
    // correlation key, queues behind it with its own TTL.
    log.extend(engine.apply_command_at(publish("go", "k", 0), 0).unwrap());
    let mut due: BTreeMap<u64, u64> = BTreeMap::new();
    for i in 0..MESSAGES {
        let ttl = mixed_ttl(i);
        // A deferred start is also buffered (Zeebe parity): both expire.
        *due.entry(ttl).or_default() += 2;
        log.extend(engine.apply_command_at(publish("go", "k", ttl), 0).unwrap());
    }
    let queued: usize = engine.state().message_start_deferred["p"]["k"].len();
    assert_eq!(queued as u64, MESSAGES);

    log.extend(sweep_all(&mut engine, &due));
    assert!(engine.state().message_start_deferred.is_empty());
    assert!(engine.state().deferred_starts_by_deadline.is_empty());

    let replayed = Engine::replay(log);
    assert_eq!(replayed.state(), engine.state(), "replica-identical");
}
