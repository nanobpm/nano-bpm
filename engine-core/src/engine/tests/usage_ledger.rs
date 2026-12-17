//! #3278: the usage ledger behind `getUsageMetrics` — root instances (RPI),
//! evaluated decisions (EDI) and distinct assignees (TU), timestamped,
//! surviving history deletion and rebuilt identically by replay.

use super::*;
use crate::command::DecisionReference;
use crate::state::{UsageLedger, USAGE_BUCKET_MS};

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
