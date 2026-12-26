//! #3278: the usage ledger behind `getUsageMetrics` — root instances (RPI),
//! evaluated decisions (EDI) and distinct assignees (TU), timestamped,
//! surviving history deletion and rebuilt identically by replay.

use super::*;
use crate::command::DecisionReference;
use crate::state::{UsageLedger, COVERAGE_UNKNOWN, USAGE_BUCKET_MS};

fn approval() -> ProcessDefinition {
    ProcessBuilder::new("approval")
        .start_event("start")
        .user_task("review")
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .build()
        .unwrap()
}

fn user_task_of(events: &[Event]) -> Key {
    events
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated { user_task_key, .. } => Some(*user_task_key),
            _ => None,
        })
        .expect("user task created")
}

#[test]
fn usage_is_recorded_per_interval_and_survives_history_deletion_and_replay() {
    let t0 = 10 * USAGE_BUCKET_MS;
    let t1 = 20 * USAGE_BUCKET_MS + 7;
    let mut engine = Engine::new();
    engine.now = t0;
    let mut journal = engine
        .apply_command(Command::DeployProcess(approval()))
        .unwrap();
    journal.extend(
        engine
            .apply_command(Command::DeployDecisionRequirements(vec![greeting_dmn()]))
            .unwrap(),
    );
    let created = engine
        .apply_command(Command::create_instance("approval"))
        .unwrap();
    let task = user_task_of(&created);
    let instance = created
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .unwrap();
    journal.extend(created);
    journal.extend(
        engine
            .apply_command(Command::assign_user_task(task, "ann"))
            .unwrap(),
    );
    engine.now = t1;
    journal.extend(
        engine
            .apply_command(Command::EvaluateDecision {
                decision: DecisionReference::Id("greeting".to_string()),
                variables: vars(&[("lang", Value::Str("en".to_string()))]),
            })
            .unwrap(),
    );
    journal.extend(
        engine
            .apply_command(Command::assign_user_task(task, "bob"))
            .unwrap(),
    );
    journal.extend(
        engine
            .apply_command(Command::cancel_instance(instance))
            .unwrap(),
    );
    journal.extend(
        engine
            .apply_command(Command::DeleteProcessInstanceHistory {
                instance_key: instance,
            })
            .unwrap(),
    );
    assert!(engine.instance(instance).is_none(), "history is gone");

    let ledger = &engine.state().usage;
    let all = ledger.totals(0, u64::MAX).overall();
    assert_eq!(
        all.process_instances, 1,
        "the deleted instance still counts"
    );
    assert_eq!(all.decision_instances, 1);
    let first = ledger.totals(t0, t0).overall();
    assert_eq!(first.process_instances, 1);
    assert_eq!(first.decision_instances, 0, "evaluated in a later interval");
    assert!(first.assignees.contains("ann"));
    let later = ledger.totals(UsageLedger::bucket_of(t1), t1).overall();
    assert_eq!(later.decision_instances, 1);
    assert_eq!(later.process_instances, 0);
    assert!(later.assignees.contains("bob") && !later.assignees.contains("ann"));

    let replayed = Engine::replay_partition(0, journal);
    assert_eq!(
        &replayed.state().usage,
        ledger,
        "replay rebuilds the ledger"
    );
}

#[test]
fn a_call_activity_child_is_not_a_root_instance() {
    let callee = ProcessBuilder::new("callee")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .unwrap();
    let caller = ProcessBuilder::new("caller")
        .start_event("s")
        .call_activity("call", "callee")
        .end_event("e")
        .connect("s", "call")
        .connect("call", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.now = USAGE_BUCKET_MS;
    engine
        .apply_command(Command::DeployProcess(callee))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(caller))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("caller"))
        .unwrap();
    let instances = created
        .iter()
        .filter(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
        .count();
    assert_eq!(instances, 2, "the call activity spawned a child");
    let usage = engine.state().usage.totals(0, u64::MAX).overall();
    assert_eq!(usage.process_instances, 1, "only the root is billable");
}

/// A legacy `UserTaskAssigned` (no `assigned_at`) must re-serialize
/// byte-identically, or the journal hash chain breaks on recovery (#3357).
#[cfg(feature = "serde")]
#[test]
fn legacy_assignment_reserializes_without_assigned_at() {
    let legacy = r#"{"UserTaskAssigned":{"user_task_key":1,"instance_key":2,"assignee":"a"}}"#;
    let ev: crate::Event = serde_json::from_str(legacy).expect("legacy decodes");
    assert_eq!(serde_json::to_string(&ev).expect("encodes"), legacy);
}

/// #3357 review: until every member advertises the capability, an assignment
/// is journalled in the legacy, timestamp-free shape (byte-identical to an
/// older replica's), and the ledger reports the window as incomplete instead
/// of placing the assignee in 1970 or dropping it silently.
#[test]
fn ungated_assignment_keeps_the_legacy_shape_and_flags_the_ledger_incomplete() {
    let t0 = 3 * USAGE_BUCKET_MS + 5;
    let mut engine = Engine::new();
    engine.now = t0;
    engine
        .apply_command(Command::DeployProcess(approval()))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("approval"))
        .unwrap();
    let task = user_task_of(&created);

    engine.set_usage_assigned_at(false);
    let legacy = engine
        .apply_command(Command::assign_user_task(task, "ann"))
        .unwrap();
    assert!(legacy
        .iter()
        .any(|e| matches!(e, Event::UserTaskAssigned { assigned_at: 0, .. })));
    let window = engine.state().usage.totals(0, u64::MAX - 1);
    assert!(
        window.incomplete,
        "an untimed assignment is unaccounted usage"
    );
    assert!(window.overall().assignees.is_empty());

    engine.set_usage_assigned_at(true);
    engine.now = 7 * USAGE_BUCKET_MS + 1;
    let timed = engine
        .apply_command(Command::assign_user_task(task, "bob"))
        .unwrap();
    assert!(timed.iter().any(|e| matches!(
        e,
        Event::UserTaskAssigned { assigned_at, .. } if *assigned_at == 7 * USAGE_BUCKET_MS + 1
    )));
    let ledger = &engine.state().usage;
    // #3357 review: nothing bounds the untimed assignment's instant, so a
    // later timed record never re-establishes coverage.
    assert_eq!(ledger.coverage_starts_at, COVERAGE_UNKNOWN);
    let after = ledger.totals(8 * USAGE_BUCKET_MS, u64::MAX);
    assert!(after.incomplete);
    assert!(ledger
        .totals(0, u64::MAX)
        .overall()
        .assignees
        .contains("bob"));
}

/// #3357 review: a snapshot written before the ledger existed restores with
/// unknown coverage, so recovery never reports a suffix-only count as exact.
#[cfg(feature = "serde")]
#[test]
fn a_pre_ledger_snapshot_restores_incomplete() {
    let mut engine = Engine::new();
    engine.now = USAGE_BUCKET_MS;
    engine
        .apply_command(Command::DeployProcess(approval()))
        .unwrap();
    let mut state = serde_json::to_value(engine.state()).expect("state encodes");
    state
        .as_object_mut()
        .expect("state is an object")
        .remove("usage");
    let restored: crate::state::State = serde_json::from_value(state).expect("state decodes");
    assert!(restored.usage.totals(0, u64::MAX - 1).incomplete);
}

/// #3357 review: a task created with a model-provided assignee counts as TU
/// from `UserTaskCreated` alone (no assignment command), and the count
/// survives history deletion and is rebuilt identically by replay.
#[test]
fn an_initially_assigned_task_counts_without_an_assignment_command() {
    use crate::model::UserTaskProps;
    let def = ProcessBuilder::new("preassigned")
        .start_event("start")
        .user_task_with(
            "review",
            UserTaskProps {
                assignee: Some("carol".to_string()),
                candidate_groups: None,
                candidate_users: None,
                due_date: None,
                follow_up_date: None,
                priority: None,
                form_id: None,
                form_binding_type: crate::model::BindingType::Latest,
                form_version_tag: None,
                external_form_reference: None,
            },
        )
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .build()
        .unwrap();
    let t0 = 4 * USAGE_BUCKET_MS + 3;
    let mut engine = Engine::new();
    engine.now = t0;
    let mut journal = engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("preassigned"))
        .unwrap();
    assert!(created.iter().any(|e| matches!(
        e,
        Event::UserTaskCreated { assignee: Some(a), .. } if a == "carol"
    )));
    assert!(!created
        .iter()
        .any(|e| matches!(e, Event::UserTaskAssigned { .. })));
    let instance = created
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .unwrap();
    journal.extend(created);
    journal.extend(
        engine
            .apply_command(Command::cancel_instance(instance))
            .unwrap(),
    );
    journal.extend(
        engine
            .apply_command(Command::DeleteProcessInstanceHistory {
                instance_key: instance,
            })
            .unwrap(),
    );
    assert!(engine.instance(instance).is_none(), "history is gone");

    let ledger = &engine.state().usage;
    let window = ledger.totals(UsageLedger::bucket_of(t0), t0);
    assert!(window.overall().assignees.contains("carol"));
    let replayed = Engine::replay_partition(0, journal);
    assert_eq!(
        &replayed.state().usage,
        ledger,
        "replay rebuilds the ledger"
    );
}

/// #3357 review: logical instant 0 is a real timestamp (a fresh engine's
/// clock starts there). A root start and a decision evaluation at 0 must be
/// counted and must not mark the ledger's coverage unknown.
#[test]
fn zero_clock_starts_and_evaluations_are_counted_and_complete() {
    let mut engine = Engine::new();
    engine.now = 0;
    engine
        .apply_command(Command::DeployProcess(approval()))
        .unwrap();
    engine
        .apply_command(Command::DeployDecisionRequirements(vec![greeting_dmn()]))
        .unwrap();
    engine
        .apply_command(Command::create_instance("approval"))
        .unwrap();
    engine
        .apply_command(Command::EvaluateDecision {
            decision: DecisionReference::Id("greeting".to_string()),
            variables: vars(&[("lang", Value::Str("en".to_string()))]),
        })
        .unwrap();
    let totals = engine.state().usage.totals(0, u64::MAX - 1);
    assert!(!totals.incomplete, "zero-clock records marked incomplete");
    assert_ne!(engine.state().usage.coverage_starts_at, COVERAGE_UNKNOWN);
    let usage = totals.overall();
    assert_eq!(usage.process_instances, 1);
    assert!(usage.decision_instances >= 1);
}

/// #3357 closer look: an explicit assignment at engine clock 0 with the
/// capability gate on must not journal the legacy `0` "untimed" sentinel, so
/// the assignee counts and the ledger stays complete.
#[test]
fn zero_clock_explicit_assignment_is_counted_and_complete() {
    let mut engine = Engine::new();
    engine.now = 0;
    engine.set_usage_assigned_at(true);
    engine
        .apply_command(Command::DeployProcess(approval()))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("approval"))
        .unwrap();
    let task = user_task_of(&created);
    engine
        .apply_command(Command::assign_user_task(task, "erin"))
        .unwrap();
    let totals = engine.state().usage.totals(0, u64::MAX - 1);
    assert!(totals.overall().assignees.contains("erin"));
    assert!(!totals.incomplete, "a gated zero-clock assignment is timed");
}

/// #3357 review: `UserTaskCreated.created_at` is always a real timestamp, so a
/// model-assigned task created at engine clock 0 counts as TU and leaves the
/// ledger complete (only a legacy `UserTaskAssigned` with `assigned_at == 0`
/// is untimed).
#[test]
fn an_initially_assigned_task_at_clock_zero_counts_and_stays_complete() {
    use crate::model::UserTaskProps;
    let def = ProcessBuilder::new("preassigned")
        .start_event("start")
        .user_task_with(
            "review",
            UserTaskProps {
                assignee: Some("dave".to_string()),
                candidate_groups: None,
                candidate_users: None,
                due_date: None,
                follow_up_date: None,
                priority: None,
                form_id: None,
                form_binding_type: crate::model::BindingType::Latest,
                form_version_tag: None,
                external_form_reference: None,
            },
        )
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.now = 0;
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance("preassigned"))
        .unwrap();
    let window = engine.state().usage.totals(0, 0);
    assert!(window.overall().assignees.contains("dave"));
    assert!(
        !window.incomplete,
        "a timed creation must not mark the ledger incomplete"
    );
}

/// #3531: a journal holding a legacy `UserTaskAssigned` (written by a previous
/// release, without `assigned_at`) replays through the journal decoder into
/// the same ledger the live engine built: the untimed assignee is flagged
/// unaccounted (incomplete), never placed in 1970 or dropped silently, and a
/// later timed assignment still counts.
#[cfg(feature = "serde")]
#[test]
fn legacy_assignment_journal_replays_to_the_live_ledger() {
    let mut engine = Engine::new();
    engine.now = 2 * USAGE_BUCKET_MS + 9;
    let mut journal = engine
        .apply_command(Command::DeployProcess(approval()))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("approval"))
        .unwrap();
    let task = user_task_of(&created);
    journal.extend(created);
    engine.set_usage_assigned_at(false);
    journal.extend(
        engine
            .apply_command(Command::assign_user_task(task, "ann"))
            .unwrap(),
    );
    engine.set_usage_assigned_at(true);
    engine.now = 5 * USAGE_BUCKET_MS + 1;
    journal.extend(
        engine
            .apply_command(Command::assign_user_task(task, "bob"))
            .unwrap(),
    );

    // Round-trip every record through its on-disk form, as recovery reads it.
    let mut legacy_records = 0;
    let decoded: Vec<Event> = journal
        .iter()
        .map(|e| {
            let json = serde_json::to_string(e).expect("encodes");
            if matches!(e, Event::UserTaskAssigned { assigned_at: 0, .. }) {
                assert!(!json.contains("assigned_at"), "legacy shape: {json}");
                legacy_records += 1;
            }
            crate::decode_event_json(&json).expect("decodes")
        })
        .collect();
    assert_eq!(legacy_records, 1, "the journal carries the legacy record");

    let replayed = Engine::replay_partition(0, decoded);
    let ledger = &replayed.state().usage;
    assert_eq!(ledger, &engine.state().usage, "replay rebuilds the ledger");
    let totals = ledger.totals(0, u64::MAX - 1);
    assert!(totals.incomplete, "the untimed assignee is unaccounted");
    assert!(!totals.overall().assignees.contains("ann"));
    assert!(totals.overall().assignees.contains("bob"));
}

/// Restores `engine` from its own snapshot as a pre-ledger release (v0.25)
/// wrote it: no `usage` ledger and no activation latch.
#[cfg(feature = "serde")]
fn as_pre_ledger(engine: &Engine) -> Engine {
    let mut snapshot = engine.snapshot();
    let mut state = serde_json::to_value(&snapshot.state).expect("state encodes");
    let obj = state.as_object_mut().expect("state is an object");
    obj.remove("usage");
    obj.remove("activated_capabilities");
    snapshot.state = serde_json::from_value(state).expect("state decodes");
    Engine::from_snapshot(snapshot)
}

/// #4426: after a pre-ledger restore, the `usage-metrics-v1` activation
/// latch establishes the coverage start from replicated data alone: the
/// next interval after the later of the latch instant and the highest
/// recorded usage. An idle partition (no usage after activation) gets one
/// too, and snapshot plus journal-tail replay derives the same start.
#[cfg(feature = "serde")]
#[test]
fn the_activation_latch_establishes_coverage_after_a_pre_ledger_restore() {
    let m = USAGE_BUCKET_MS;
    let mut engine = Engine::new();
    engine.now = 3 * m;
    engine
        .apply_command(Command::DeployProcess(approval()))
        .unwrap();
    engine
        .apply_command(Command::create_instance("approval"))
        .unwrap();
    let mut restored = as_pre_ledger(&engine);
    let base = restored.snapshot();
    assert_eq!(restored.state().usage.coverage_starts_at, COVERAGE_UNKNOWN);

    // A timed record before activation never bounds coverage.
    restored.now = 4 * m + 1;
    let mut tail = restored
        .apply_command(Command::create_instance("approval"))
        .unwrap();
    assert_eq!(restored.state().usage.coverage_starts_at, COVERAGE_UNKNOWN);

    // The idle latch command: no usage, only the activation record.
    restored.now = 10 * m + 5;
    restored.set_capability_activation_envelope(vec![crate::USAGE_METRICS_CAPABILITY.into()]);
    let latch = restored
        .apply_command(Command::TriggerTimers { now: 10 * m + 5 })
        .unwrap();
    assert!(latch.iter().any(|e| matches!(
        e,
        Event::CapabilitiesActivated { activated_at: Some(at), .. } if *at == 10 * m + 5
    )));
    tail.extend(latch);
    let ledger = &restored.state().usage;
    assert_eq!(ledger.coverage_starts_at, 11 * m);
    assert!(ledger.totals(0, u64::MAX - 1).incomplete);
    assert!(!ledger.totals(11 * m, u64::MAX - 1).incomplete);

    // Snapshot + tail replay, and a snapshot round-trip, agree.
    let mut replayed = Engine::from_snapshot(base);
    replayed.apply_replayed_events(tail);
    assert_eq!(&replayed.state().usage, ledger, "tail replay");
    let reloaded = Engine::from_snapshot(restored.snapshot());
    assert_eq!(&reloaded.state().usage, ledger, "snapshot round-trip");
}

/// #4426: the latch never moves a known start (a ledger that saw its whole
/// history keeps `0`), and the bound respects usage recorded after a clock
/// rollback below it.
#[cfg(feature = "serde")]
#[test]
fn the_activation_latch_keeps_a_complete_ledger_and_respects_rollback() {
    let m = USAGE_BUCKET_MS;
    let mut fresh = Engine::new();
    fresh.now = 50 * m;
    fresh
        .apply_command(Command::DeployProcess(approval()))
        .unwrap();
    let mut pre = as_pre_ledger(&fresh);
    for engine in [&mut fresh, &mut pre] {
        engine
            .apply_command(Command::create_instance("approval"))
            .unwrap();
        engine.now = 2 * m;
        engine.set_capability_activation_envelope(vec![crate::USAGE_METRICS_CAPABILITY.into()]);
        engine
            .apply_command(Command::TriggerTimers { now: 2 * m })
            .unwrap();
        engine.now = 50 * m;
    }
    assert_eq!(fresh.state().usage.coverage_starts_at, 0);
    assert_eq!(pre.state().usage.coverage_starts_at, 51 * m);
}
