//! #2700 — the authenticated caller of a command is recorded ONCE, as the
//! command's lead record (`Event::CallerAttributed`), never on the follow-up
//! records; it round-trips through the journal record encoding and folds as a
//! no-op on replay; journals written before #2700 decode with no caller.
#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::BTreeMap;

use nanobpmn_engine_core::{
    decode_record_json, encode_record_json, CallerClaims, Command, Engine, Event, ProcessBuilder,
};

fn engine_with_waiting_instance() -> (Engine, u64) {
    let def = ProcessBuilder::new("wait")
        .start_event("s")
        .service_task("t", "work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("wait"))
        .unwrap();
    let key = created.iter().find_map(Event::instance_key).unwrap();
    (engine, key)
}

fn alice() -> CallerClaims {
    CallerClaims {
        authorized_tenants: vec!["<default>".to_string()],
        user_groups_claims: vec!["ops".to_string()],
        user_token_claims: BTreeMap::from([("dept".to_string(), "\"eng\"".to_string())]),
        ..CallerClaims::user("oidc:corp:alice")
    }
}

#[test]
fn caller_is_recorded_once_as_the_lead_record() {
    let (mut engine, key) = engine_with_waiting_instance();
    let caller = alice();
    let records = engine
        .apply_command_records_attributed_at(
            Command::cancel_instance(key),
            5,
            Some(9),
            &BTreeMap::new(),
            Some(&caller),
        )
        .unwrap();
    assert!(records.len() > 2, "cancel cascades: {records:?}");
    assert_eq!(
        records[0].event,
        Event::CallerAttributed {
            command: "cancel_instance".to_string(),
            caller: caller.clone(),
            records: (records.len() - 1) as u64,
        }
    );
    let attributed = records
        .iter()
        .filter(|r| matches!(r.event, Event::CallerAttributed { .. }))
        .count();
    assert_eq!(attributed, 1, "only the command record carries the caller");
    // The operation reference still reaches every record, the lead included.
    assert!(records.iter().all(|r| r.operation_reference == Some(9)));
}

#[test]
fn no_caller_means_exactly_the_unattributed_output() {
    let (mut a, key) = engine_with_waiting_instance();
    let (mut b, _) = engine_with_waiting_instance();
    let attributed = a
        .apply_command_records_attributed_at(
            Command::cancel_instance(key),
            5,
            None,
            &BTreeMap::new(),
            None,
        )
        .unwrap();
    let plain = b
        .apply_command_records_at(Command::cancel_instance(key), 5, None)
        .unwrap();
    assert_eq!(attributed, plain);
}

#[test]
fn a_rejected_command_records_no_caller() {
    let (mut engine, key) = engine_with_waiting_instance();
    let caller = alice();
    assert!(engine
        .apply_command_records_attributed_at(
            Command::cancel_instance(key + 1_000),
            5,
            None,
            &BTreeMap::new(),
            Some(&caller),
        )
        .is_err());
}

/// Journal round trip and replay: the attributed records encode/decode
/// losslessly, and folding them rebuilds the same state as folding the
/// unattributed ones (the lead record changes no state).
#[test]
fn attributed_records_round_trip_the_journal_and_replay_identically() {
    let def = ProcessBuilder::new("wait")
        .start_event("s")
        .service_task("t", "work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    let caller = alice();
    let mut live = Engine::new();
    let mut journal: Vec<String> = Vec::new();
    let mut plain_events: Vec<Event> = Vec::new();
    for command in [
        Command::DeployProcess(def),
        Command::create_instance("wait"),
    ] {
        let records = live
            .apply_command_records_attributed_at(
                command,
                1,
                Some(3),
                &BTreeMap::new(),
                Some(&caller),
            )
            .unwrap();
        assert!(matches!(records[0].event, Event::CallerAttributed { .. }));
        for record in records {
            journal.push(encode_record_json(&record.event, record.operation_reference).unwrap());
            if !matches!(record.event, Event::CallerAttributed { .. }) {
                plain_events.push(record.event);
            }
        }
    }
    let decoded: Vec<_> = journal
        .iter()
        .map(|line| decode_record_json(line).unwrap())
        .collect();
    let lead = decoded
        .iter()
        .find_map(|r| match &r.event {
            Event::CallerAttributed { caller, .. } => Some(caller.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(lead, caller);
    let events: Vec<Event> = decoded.into_iter().map(|r| r.event).collect();
    let replayed = Engine::replay(events);
    let replayed_plain = Engine::replay(plain_events);
    assert_eq!(
        serde_json::to_value(replayed.snapshot()).unwrap(),
        serde_json::to_value(replayed_plain.snapshot()).unwrap()
    );
    assert_eq!(replayed.state(), live.state());
}

/// The wire form is the compact claims map: unset claims are omitted, and a
/// record written before #2700 (no attribution at all) still decodes.
#[test]
fn claims_wire_form_is_compact_and_old_records_decode() {
    let line = encode_record_json(
        &Event::CallerAttributed {
            command: "complete_job".to_string(),
            caller: CallerClaims::client("static:ci"),
            records: 2,
        },
        None,
    )
    .unwrap();
    assert_eq!(
        line,
        r#"{"CallerAttributed":{"command":"complete_job","caller":{"authorized_client_id":"static:ci"},"records":2}}"#
    );
    let back = decode_record_json(&line).unwrap();
    assert_eq!(
        back.event,
        Event::CallerAttributed {
            command: "complete_job".to_string(),
            caller: CallerClaims::client("static:ci"),
            records: 2,
        }
    );
    // An empty claims object decodes with every claim unset.
    let empty =
        decode_record_json(r#"{"CallerAttributed":{"command":"x","caller":{},"records":1}}"#)
            .unwrap();
    assert!(
        matches!(empty.event, Event::CallerAttributed { caller, .. } if caller == CallerClaims::default())
    );
    // A pre-#2700 line is untouched.
    let legacy =
        decode_record_json(r#"{"RemoteBufferedDeliveryActivated":{"partition":1}}"#).unwrap();
    assert_eq!(
        legacy.event,
        Event::RemoteBufferedDeliveryActivated { partition: 1 }
    );
}

#[test]
fn the_plain_apply_entry_point_attributes_like_the_record_path() {
    let (mut engine, key) = engine_with_waiting_instance();
    let caller = alice();
    let events = engine
        .apply_command_attributed(Command::cancel_instance(key), Some(&caller))
        .unwrap();
    assert!(
        matches!(events.first(), Some(Event::CallerAttributed { caller: c, .. }) if *c == caller)
    );
    let attributed = events
        .iter()
        .filter(|e| matches!(e, Event::CallerAttributed { .. }))
        .count();
    assert_eq!(attributed, 1, "recorded once, never on follow-up records");
}

/// The command-end boundary: a Raft batch flattens several commands into one
/// stream, so an attributed command followed by an unattributed one (a tick,
/// a second unscoped command) must still be separable. The lead record's
/// `records` count delimits exactly the caller's records, in a stream that
/// mixes attributed and unattributed commands.
#[test]
fn lead_record_bounds_the_attributed_command_in_a_mixed_batch() {
    let (mut engine, key) = engine_with_waiting_instance();
    let caller = alice();
    let attributed = engine
        .apply_command_records_attributed_at(
            Command::cancel_instance(key),
            5,
            None,
            &BTreeMap::new(),
            Some(&caller),
        )
        .unwrap();
    let mut unscoped = engine
        .apply_command_records_attributed_at(
            Command::create_instance("wait"),
            6,
            None,
            &BTreeMap::new(),
            None,
        )
        .unwrap();
    assert!(!unscoped.is_empty());
    let own = attributed.len() - 1;
    let mut stream: Vec<Event> = attributed.into_iter().map(|r| r.event).collect();
    stream.extend(unscoped.drain(..).map(|r| r.event));
    // A consumer splits the flattened stream with the boundary alone.
    let mut attributed_to_caller = 0usize;
    let mut i = 0usize;
    while i < stream.len() {
        if let Event::CallerAttributed {
            records, caller: c, ..
        } = &stream[i]
        {
            assert_eq!(c, &caller);
            let n = *records as usize;
            attributed_to_caller += n;
            i += 1 + n;
        } else {
            i += 1;
        }
    }
    assert_eq!(attributed_to_caller, own);
    assert!(stream.len() > own + 1, "the unscoped command follows");
}
