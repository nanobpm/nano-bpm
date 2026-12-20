//! #2390 rolling-upgrade boundary of the budget-audit bounds.
//!
//! The stored-depth check and the new FEEL limits change the outcome of
//! commands (a rejection, an incident instead of a result). Replicas re-plan
//! every committed command, so the bounds apply only to entries the Raft
//! leader marked `Bounded` (once every member supports them). An entry
//! without the mark, which is everything a previous release wrote, must apply
//! exactly as that release did.
//!
//! The "old replica" below is an engine pinned to [`InputBounds::Legacy`] for
//! every command: the legacy branches are the pre-#2390 code kept verbatim.
//! The "new replica" applies each entry under the entry's own mark. For every
//! limit there is one command just above it, and both replicas must produce
//! identical events and keys for legacy entries.
#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::BTreeMap;

use nanobpmn_engine_core::{
    Command, Engine, EngineError, Event, InputBounds, IoMapping, Mapping, ProcessBuilder, Value,
    MAX_STORED_VALUE_DEPTH,
};

const WORKER_STACK: usize = 8 * 1024 * 1024;

fn on_worker_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap()
}

fn value_of_depth(depth: usize) -> Value {
    let mut v = Value::Int(1);
    for _ in 1..depth {
        v = Value::List(vec![v]);
    }
    v
}

/// A process whose service task evaluates `source` into `target` on entry.
fn mapping_process(id: &str, source: String, target: String) -> Command {
    let def = ProcessBuilder::new(id)
        .start_event("s")
        .service_task("t", "work")
        .with_io(
            "t",
            IoMapping {
                inputs: vec![Mapping { source, target }],
                outputs: Vec::new(),
            },
        )
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    Command::DeployProcess(def)
}

/// One command just above each limit the audit added, after the deploys it
/// needs. Each command is paired with its expected legacy/bounded outcome.
fn boundary_log() -> Vec<Command> {
    let deep_list = format!(
        "={}1{}",
        "[".repeat(MAX_STORED_VALUE_DEPTH),
        "]".repeat(MAX_STORED_VALUE_DEPTH)
    );
    let long_target = vec!["a"; MAX_STORED_VALUE_DEPTH + 1].join(".");
    let user_task = ProcessBuilder::new("wait")
        .start_event("s")
        .user_task("u")
        .end_event("e")
        .connect("s", "u")
        .connect("u", "e")
        .build()
        .unwrap();
    vec![
        Command::DeployProcess(user_task),
        // FEEL result one level past the stored depth.
        mapping_process("feel-deep", deep_list, "r".to_string()),
        // Dotted IO target composing one level past the stored depth.
        mapping_process("io-deep", "=1".to_string(), long_target),
        // Default `sort` whose comparisons exceed the step budget once charged.
        mapping_process(
            "sort-steps",
            "=sort(for i in 1..1000 return s + string(i))".to_string(),
            "r".to_string(),
        ),
        Command::create_instance_with("feel-deep", BTreeMap::new()),
        Command::create_instance_with("io-deep", BTreeMap::new()),
        Command::create_instance_with(
            "sort-steps",
            BTreeMap::from([("s".to_string(), Value::Str("a".repeat(4_000)))]),
        ),
        // A command value one level past the stored depth.
        Command::create_instance_with(
            "wait",
            BTreeMap::from([("v".to_string(), value_of_depth(MAX_STORED_VALUE_DEPTH + 1))]),
        ),
    ]
}

/// Applies `log` (each command with its entry mark) and returns, per command,
/// the events or the rejection.
fn replay(
    log: &[(Command, InputBounds)],
    pin: Option<InputBounds>,
) -> Vec<Result<Vec<Event>, EngineError>> {
    let mut engine = Engine::new();
    log.iter()
        .map(|(command, mark)| {
            engine.set_input_bounds(pin.unwrap_or(*mark));
            engine.apply_command(command.clone())
        })
        .collect()
}

fn marked(mark: InputBounds) -> Vec<(Command, InputBounds)> {
    boundary_log().into_iter().map(|c| (c, mark)).collect()
}

fn incident_count(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::IncidentRaised { .. }))
        .count()
}

/// A legacy entry applies identically on an old replica and a new one: same
/// events, same keys, for one command just above each new limit.
#[test]
fn legacy_entries_apply_identically_on_old_and_new_replicas() {
    let (old, new) = on_worker_stack(|| {
        let log = marked(InputBounds::Legacy);
        (replay(&log, Some(InputBounds::Legacy)), replay(&log, None))
    });
    assert_eq!(old, new);
    // And they keep the previous release's outcomes: every command succeeds
    // and no limit raises an incident.
    for (i, r) in new.iter().enumerate() {
        let events = r.as_ref().unwrap_or_else(|e| panic!("entry {i}: {e}"));
        assert_eq!(incident_count(events), 0, "entry {i}: {events:?}");
    }
}

/// A bounded entry applies every new limit, identically on every replica
/// that applies it (only members advertising the bounds ever receive one).
#[test]
fn bounded_entries_apply_the_new_limits() {
    let (a, b) = on_worker_stack(|| {
        let log = marked(InputBounds::Bounded);
        (replay(&log, None), replay(&log, Some(InputBounds::Bounded)))
    });
    assert_eq!(a, b);
    let incidents: Vec<usize> = a[4..7]
        .iter()
        .map(|r| incident_count(r.as_ref().unwrap()))
        .collect();
    assert_eq!(incidents, [1, 1, 1], "{a:?}");
    assert_eq!(
        a[7],
        Err(EngineError::ValueTooDeep {
            max: MAX_STORED_VALUE_DEPTH
        })
    );
}

/// The mark is per entry, not a latch: a log that mixes legacy entries
/// (written before the transition) with bounded ones applies each under its
/// own mark, whatever the replica's build default.
#[test]
fn a_mixed_log_applies_each_entry_under_its_own_mark() {
    let log: Vec<(Command, InputBounds)> = boundary_log()
        .into_iter()
        .enumerate()
        .map(|(i, c)| {
            let mark = if i % 2 == 0 {
                InputBounds::Legacy
            } else {
                InputBounds::Bounded
            };
            (c, mark)
        })
        .collect();
    let (stamped, expected) = on_worker_stack(move || {
        let stamped = replay(&log, None);
        // Reference: the same engine, re-armed per entry by hand.
        let mut engine = Engine::new();
        let expected: Vec<_> = log
            .iter()
            .map(|(c, mark)| {
                engine.set_input_bounds(*mark);
                engine.apply_command(c.clone())
            })
            .collect();
        (stamped, expected)
    });
    assert_eq!(stamped, expected);
    // Entry 4 (a legacy-marked deep FEEL result) succeeds; entry 5 (a
    // bounded-marked dotted target) raises its incident; entry 7 (a
    // bounded-marked deep command value) is refused.
    assert_eq!(incident_count(stamped[4].as_ref().unwrap()), 0);
    assert_eq!(incident_count(stamped[5].as_ref().unwrap()), 1);
    assert_eq!(
        stamped[7],
        Err(EngineError::ValueTooDeep {
            max: MAX_STORED_VALUE_DEPTH
        })
    );
}

/// A fresh engine applies the current bounds: only a replicated legacy mark
/// relaxes them.
#[test]
fn the_engine_default_is_bounded() {
    assert_eq!(Engine::new().input_bounds(), InputBounds::SharedEvalBudget);
}

/// A routed continuation re-delivers a payload the cluster already accepted,
/// possibly under a `Legacy` entry before the bounds gate opened. Once the
/// gate is open its re-drive is `Bounded`; refusing it would strand the
/// durable reservation / pending dispatch the sender keeps re-driving
/// (#2390). Both routed-continuation commands are exempt from the ingress
/// depth bound, and a pre-upgrade deep payload still starts its instance.
#[test]
fn routed_continuations_keep_payloads_accepted_before_the_upgrade() {
    let deep: BTreeMap<String, Value> =
        [("v".to_string(), value_of_depth(MAX_STORED_VALUE_DEPTH + 1))].into();
    let correlate = Command::CorrelateMessageSubscription {
        subscription_key: 1,
        message_key: 2,
        instance_key: 3,
        element_instance_key: 4,
        element_id: "c".to_string(),
        kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
        variables: deep.clone(),
        delivery_key: 5,
        ack_partition: Some(0),
    };
    assert!(correlate.is_routed_continuation());
    assert!(!correlate.payload_value_too_deep());
    let dispatch = Command::DispatchStartInstance {
        process_id: "p".to_string(),
        start_element_id: "s".to_string(),
        variables: deep,
        tags: Vec::new(),
        business_id: None,
        message_start: None,
        delivery_key: 0,
        source_definition_key: 0,
        ack_protocol: false,
    };
    assert!(dispatch.is_routed_continuation());
    let events = on_worker_stack(move || {
        let mut engine = Engine::new();
        engine.set_input_bounds(InputBounds::Bounded);
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .user_task("u")
            .end_event("e")
            .connect("s", "u")
            .connect("u", "e")
            .build()
            .unwrap();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        engine.apply_command(dispatch)
    });
    let events = events.unwrap_or_else(|e| panic!("dispatch refused: {e}"));
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })),
        "{events:?}"
    );
}

/// A cluster-variable write committed under `Legacy` fans out as
/// `distributed` creates; if the gate opens before a copy applies, refusing
/// it would leave partitions divergent (#2390). Distributed copies are
/// exempt; the authoritative create and update keep the bound.
#[test]
fn distributed_cluster_variable_copies_keep_payloads_accepted_before_the_upgrade() {
    let create = |distributed| Command::CreateClusterVariable {
        tenant_id: None,
        name: "cv".to_string(),
        value: value_of_depth(MAX_STORED_VALUE_DEPTH + 1),
        kind: Default::default(),
        metadata: BTreeMap::new(),
        distributed,
        revision: 0,
    };
    assert!(create(true).is_routed_continuation());
    assert!(!create(true).payload_value_too_deep());
    assert!(!create(false).is_routed_continuation());
    assert!(create(false).payload_value_too_deep());
    let update = Command::UpdateClusterVariable {
        tenant_id: None,
        name: "cv".to_string(),
        value: value_of_depth(MAX_STORED_VALUE_DEPTH + 1),
        metadata: BTreeMap::new(),
    };
    assert!(update.payload_value_too_deep());
    let copy = create(true);
    let applied = on_worker_stack(move || {
        let mut engine = Engine::new();
        engine.set_input_bounds(InputBounds::Bounded);
        engine.apply_command(copy).map(|_| ())
    });
    assert!(applied.is_ok(), "{applied:?}");
}

/// A keyed fan-out continuation (#2390 review): a publish or signal broadcast
/// fans out one command per partition, and the first applied partition mints
/// the key the host carries onto the rest. If the first copy applied under
/// `Legacy` and the gate opens before a later partition applies its keyed
/// copy, refusing that copy would deliver the publication/broadcast to only
/// part of the cluster. Keyed copies are exempt; the keyless first copy (the
/// client ingress) keeps the bound.
#[test]
fn keyed_fanout_continuations_keep_payloads_accepted_before_the_upgrade() {
    let deep = || -> BTreeMap<String, Value> {
        [("v".to_string(), value_of_depth(MAX_STORED_VALUE_DEPTH + 1))].into()
    };
    let signal = |signal_key| Command::BroadcastSignal {
        signal_name: "s".to_string(),
        variables: deep(),
        signal_key,
    };
    let publish = |message_key| Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: "m".to_string(),
        correlation_key: "k".to_string(),
        variables: deep(),
        business_id: None,
        message_key,
        time_to_live: None,
        message_id: None,
        deadline: None,
    };
    for (keyed, first) in [
        (signal(Some(9)), signal(None)),
        (publish(Some(9)), publish(None)),
    ] {
        assert!(keyed.is_routed_continuation(), "{keyed:?}");
        assert!(!keyed.payload_value_too_deep(), "{keyed:?}");
        assert!(!first.is_routed_continuation(), "{first:?}");
        assert!(first.payload_value_too_deep(), "{first:?}");
        let applied = on_worker_stack(move || {
            let mut engine = Engine::new();
            engine.set_input_bounds(InputBounds::Bounded);
            engine.apply_command(keyed).map(|_| ())
        });
        assert!(applied.is_ok(), "{applied:?}");
    }
}
