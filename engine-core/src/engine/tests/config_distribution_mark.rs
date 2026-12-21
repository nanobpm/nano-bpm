//! The replicated configuration-distribution mark (#3733, follow-up to
//! #3606). An older Raft leader writes unmarked cluster-variable and
//! global-task-listener commands, and a retained legacy entry replays
//! unmarked too. Such an entry must journal the previous release's records
//! on an upgraded replica — no revision, no pending distribution, a
//! last-writer-wins copy — or its event bytes (and entry digest) would
//! diverge from an older replica applying the same entry.
use std::collections::BTreeMap;

use super::*;
use crate::cluster_vars::ClusterVariableKind;
use crate::global_listeners::{
    GlobalListenerSource, GlobalTaskListener, GlobalTaskListenerEventType,
};

fn cv_create(distributed: bool, revision: u64, value: i64) -> Command {
    Command::CreateClusterVariable {
        tenant_id: None,
        name: "x".into(),
        value: Value::Int(value),
        kind: ClusterVariableKind::Json,
        metadata: BTreeMap::new(),
        distributed,
        revision,
    }
}

fn cv_update() -> Command {
    Command::UpdateClusterVariable {
        tenant_id: None,
        name: "x".into(),
        value: Value::Int(9),
        metadata: BTreeMap::new(),
    }
}

fn cv_delete(distributed: bool, revision: u64) -> Command {
    Command::DeleteClusterVariable {
        tenant_id: None,
        name: "x".into(),
        distributed,
        revision,
    }
}

fn listener(retries: u32) -> GlobalTaskListener {
    GlobalTaskListener {
        id: "l".into(),
        job_type: "audit".into(),
        event_types: vec![GlobalTaskListenerEventType::All],
        retries,
        after_non_global: false,
        priority: 0,
        source: GlobalListenerSource::Api,
    }
}

fn gl_create(distributed: bool, revision: u64, retries: u32) -> Command {
    Command::CreateGlobalTaskListener {
        listener: listener(retries),
        distributed,
        revision,
    }
}

fn gl_delete(distributed: bool, revision: u64) -> Command {
    Command::DeleteGlobalTaskListener {
        id: "l".into(),
        distributed,
        revision,
    }
}

/// Every `(revision, distributed)` a configuration lifecycle record carries,
/// and whether any other (non-lifecycle) record was journaled.
fn stamps(events: &[Event]) -> Vec<(u64, bool)> {
    events
        .iter()
        .map(|e| match e {
            Event::ClusterVariableCreated {
                revision,
                distributed,
                ..
            }
            | Event::ClusterVariableUpdated {
                revision,
                distributed,
                ..
            }
            | Event::ClusterVariableDeleted {
                revision,
                distributed,
                ..
            }
            | Event::GlobalTaskListenerCreated {
                revision,
                distributed,
                ..
            }
            | Event::GlobalTaskListenerUpdated {
                revision,
                distributed,
                ..
            }
            | Event::GlobalTaskListenerDeleted {
                revision,
                distributed,
                ..
            } => (*revision, *distributed),
            other => panic!("unexpected record {other:?}"),
        })
        .collect()
}

fn engine(marked: bool) -> Engine {
    let mut engine = Engine::new();
    engine.set_config_distribution(marked);
    engine
}

#[test]
fn the_engine_defaults_to_the_ordered_semantics() {
    assert!(Engine::new().config_distribution());
}

#[test]
fn unmarked_authoritative_cluster_variable_writes_journal_the_legacy_records() {
    for marked in [false, true] {
        let mut e = engine(marked);
        let mut all = Vec::new();
        for c in [cv_create(false, 0, 1), cv_update(), cv_delete(false, 0)] {
            all.extend(e.apply_command(c).unwrap());
        }
        let want = if marked {
            vec![(1, false), (2, false), (3, false)]
        } else {
            vec![(0, false); 3]
        };
        assert_eq!(stamps(&all), want, "marked={marked}");
        let state = &e.state().cluster_variables;
        assert_eq!(state.revision, if marked { 3 } else { 0 });
        assert_eq!(state.pending.is_empty(), !marked, "marked={marked}");
    }
}

#[test]
fn unmarked_authoritative_global_listener_writes_journal_the_legacy_records() {
    for marked in [false, true] {
        let mut e = engine(marked);
        let mut all = Vec::new();
        for c in [
            gl_create(false, 0, 1),
            Command::UpdateGlobalTaskListener {
                listener: listener(2),
            },
            gl_delete(false, 0),
        ] {
            all.extend(e.apply_command(c).unwrap());
        }
        let want = if marked {
            vec![(1, false), (2, false), (3, false)]
        } else {
            vec![(0, false); 3]
        };
        assert_eq!(stamps(&all), want, "marked={marked}");
        let state = &e.state().global_task_listeners;
        assert_eq!(state.revision, if marked { 3 } else { 0 });
        assert_eq!(state.pending.is_empty(), !marked, "marked={marked}");
    }
}

#[test]
fn an_unmarked_copy_is_last_writer_wins_and_journals_no_revision_or_fence() {
    // A revisioned copy lands first (marked); an unmarked copy that follows
    // is applied as the previous release did — not refused as stale — and
    // records the legacy shape, so no `ConfigDistributionActivated` fence.
    let mut e = engine(true);
    e.apply_command(cv_create(true, 5, 1)).unwrap();
    e.apply_command(gl_create(true, 5, 1)).unwrap();
    e.set_config_distribution(false);
    let cv = e.apply_command(cv_create(true, 2, 7)).unwrap();
    let gl = e.apply_command(gl_create(true, 2, 7)).unwrap();
    assert_eq!(stamps(&cv), vec![(0, false)]);
    assert_eq!(stamps(&gl), vec![(0, false)]);
    assert_eq!(
        e.state()
            .cluster_variables
            .get(None, "x")
            .map(|v| v.value.clone()),
        Some(Value::Int(7))
    );
    assert_eq!(
        e.state().global_task_listeners.get("l").map(|l| l.retries),
        Some(7)
    );
    // The marked run refuses the same stale copies.
    let mut m = engine(true);
    m.apply_command(cv_create(true, 5, 1)).unwrap();
    assert!(m.apply_command(cv_create(true, 2, 7)).unwrap().is_empty());
}

#[test]
fn an_unmarked_copy_delete_of_an_absent_record_is_a_no_op_without_a_tombstone() {
    for marked in [false, true] {
        let mut e = engine(marked);
        let cv = e.apply_command(cv_delete(true, 4)).unwrap();
        let gl = e.apply_command(gl_delete(true, 4)).unwrap();
        if marked {
            // The ordered semantics tombstones it (behind the journal fence).
            assert!(cv
                .iter()
                .any(|ev| matches!(ev, Event::ClusterVariableDeleted { revision: 4, .. })));
            assert!(gl
                .iter()
                .any(|ev| matches!(ev, Event::GlobalTaskListenerDeleted { revision: 4, .. })));
        } else {
            assert!(cv.is_empty(), "{cv:?}");
            assert!(gl.is_empty(), "{gl:?}");
        }
        // An unmarked authoritative delete of an absent record is still 404.
        assert!(e.apply_command(cv_delete(false, 0)).is_err());
        assert!(e.apply_command(gl_delete(false, 0)).is_err());
    }
}
