//! Cluster variables as replicated engine state (#1657, ADR 0066 option C).
//!
//! Cluster variables used to be a node-local, host-injected handle read while
//! applying replicated commands: two replicas holding different sets took
//! different gateway branches (split-brain), a restart lost them, and replay
//! re-evaluated history against today's (empty) values. They are now engine
//! state changed only by replicated commands, so these tests pin the defect
//! class: same journal => same events on every replica; state survives
//! replay and snapshot restore (kinds included); the command semantics
//! (409 / 404, idempotent distributed copies) are deterministic.
use std::collections::BTreeMap;

use super::*;
use crate::cluster_vars::{ClusterVariableKind, DEFAULT_TENANT};

const XML: &str = r#"
  <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                    xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
    <bpmn:process id="p">
      <bpmn:startEvent id="s" />
      <bpmn:exclusiveGateway id="gw" default="toOther" />
      <bpmn:serviceTask id="Emea">
        <bpmn:extensionElements>
          <zeebe:taskDefinition type="emea" />
          <zeebe:ioMapping>
            <zeebe:input source="=limit" target="limit" />
          </zeebe:ioMapping>
        </bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:serviceTask id="Other">
        <bpmn:extensionElements>
          <zeebe:taskDefinition type="other" />
        </bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="gw" />
      <bpmn:sequenceFlow id="toEmea" sourceRef="gw" targetRef="Emea">
        <bpmn:conditionExpression>=region = "EMEA"</bpmn:conditionExpression>
      </bpmn:sequenceFlow>
      <bpmn:sequenceFlow id="toOther" sourceRef="gw" targetRef="Other" />
    </bpmn:process>
  </bpmn:definitions>"#;

const T0: u64 = 1_700_000_000_000;

fn create(tenant: Option<&str>, name: &str, value: Value, distributed: bool) -> Command {
    Command::CreateClusterVariable {
        tenant_id: tenant.map(str::to_string),
        name: name.to_string(),
        value,
        kind: ClusterVariableKind::Json,
        metadata: BTreeMap::new(),
        distributed,
        revision: 0,
    }
}

/// The replicated command journal: deploy, define cluster variables, create
/// an instance whose gateway + input mapping read them, then retarget one.
fn journal() -> Vec<Command> {
    let def = crate::bpmn::parse_bpmn(XML).unwrap().remove(0);
    vec![
        Command::DeployProcess(def),
        create(None, "region", Value::Str("EMEA".into()), false),
        create(Some(DEFAULT_TENANT), "limit", Value::Int(7), false),
        Command::create_instance("p"),
        Command::UpdateClusterVariable {
            tenant_id: None,
            name: "region".into(),
            value: Value::Str("APAC".into()),
            metadata: BTreeMap::from([("owner".to_string(), Value::Str("ops".into()))]),
        },
        Command::create_instance("p"),
    ]
}

/// Applies the journal on a fresh engine (what every Raft replica does),
/// returning the engine and every emitted event.
fn apply_journal() -> (Engine, Vec<Event>) {
    let mut engine = Engine::new();
    let mut all = Vec::new();
    for (i, cmd) in journal().into_iter().enumerate() {
        all.extend(engine.apply_command_at(cmd, T0 + i as u64).unwrap());
    }
    (engine, all)
}

fn job_types(events: &[Event]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::JobCreated { job_type, .. } => Some(job_type.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn replicas_applying_the_same_journal_produce_the_same_events() {
    let (_, a) = apply_journal();
    let (_, b) = apply_journal();
    assert_eq!(a, b, "replicas diverged");
    // The cluster variables are actually read at their log position: the
    // first instance routes on EMEA, the second (after the update) does not.
    assert_eq!(job_types(&a), vec!["emea", "other"]);
}

#[test]
fn cluster_variables_are_read_at_the_log_position() {
    let (_, events) = apply_journal();
    // The first instance's input mapping resolved the tenant cluster variable
    // into the journaled event stream (the value is part of history, so a
    // replay can never re-read a different one).
    let journaled = format!("{events:?}");
    assert!(
        journaled.contains("\"limit\", Int(7)") || journaled.contains("\"limit\": Int(7)"),
        "{journaled}"
    );
}

#[test]
fn replay_rebuilds_cluster_variables_from_the_log() {
    let (engine, events) = apply_journal();
    let replayed = Engine::replay(events);
    assert_eq!(
        replayed.state.cluster_variables,
        engine.state.cluster_variables
    );
    let region = replayed.cluster_variables().get(None, "region").unwrap();
    assert_eq!(region.value, Value::Str("APAC".into()));
    assert_eq!(
        region.metadata.get("owner"),
        Some(&Value::Str("ops".into()))
    );
}

#[cfg(feature = "serde")]
#[test]
fn snapshot_and_tail_recovery_preserves_values_and_kinds() {
    let (mut engine, _) = apply_journal();
    engine
        .apply_command(Command::CreateClusterVariable {
            tenant_id: None,
            name: "apiCfg".into(),
            value: Value::Str("camunda.secrets.TOKEN".into()),
            kind: ClusterVariableKind::SecretReference,
            metadata: BTreeMap::new(),
            distributed: false,
            revision: 0,
        })
        .unwrap();
    let json = serde_json::to_string(&engine.snapshot_control_only()).unwrap();
    assert!(json.contains("SECRET_REFERENCE"), "{json}");
    let mut restored =
        Engine::from_snapshot(serde_json::from_str::<EngineSnapshot>(&json).unwrap());
    assert_eq!(
        restored.state.cluster_variables,
        engine.state.cluster_variables
    );
    // A tail command after restore observes the restored state identically.
    let tail = |e: &mut Engine| {
        e.apply_command_at(Command::create_instance("p"), T0 + 100)
            .unwrap()
    };
    assert_eq!(tail(&mut restored), tail(&mut engine));
}

#[test]
fn command_semantics_are_deterministic_rejections() {
    let mut engine = Engine::new();
    engine
        .apply_command(create(None, "x", Value::Int(1), false))
        .unwrap();
    assert_eq!(
        engine.apply_command(create(None, "x", Value::Int(2), false)),
        Err(EngineError::ClusterVariableAlreadyExists {
            tenant_id: None,
            name: "x".into()
        })
    );
    // Same name, different scope: no clash.
    engine
        .apply_command(create(Some("t"), "x", Value::Int(3), false))
        .unwrap();
    let missing = || EngineError::ClusterVariableNotFound {
        tenant_id: Some("t".into()),
        name: "y".into(),
    };
    assert_eq!(
        engine.apply_command(Command::UpdateClusterVariable {
            tenant_id: Some("t".into()),
            name: "y".into(),
            value: Value::Null,
            metadata: BTreeMap::new(),
        }),
        Err(missing())
    );
    assert_eq!(
        engine.apply_command(Command::DeleteClusterVariable {
            tenant_id: Some("t".into()),
            name: "y".into(),
            distributed: false,
            revision: 0,
        }),
        Err(missing())
    );
    for e in [
        EngineError::ClusterVariableAlreadyExists {
            tenant_id: None,
            name: "x".into(),
        },
        missing(),
    ] {
        assert!(!e.is_environmental());
    }
}

#[test]
fn distributed_copies_are_idempotent_upserts() {
    let mut engine = Engine::new();
    engine
        .apply_command(create(None, "x", Value::Int(1), true))
        .unwrap();
    let id = engine.cluster_variables().get(None, "x").unwrap().id;
    // Re-delivery of the same (or a later) distributed upsert keeps the id.
    engine
        .apply_command(create(None, "x", Value::Int(2), true))
        .unwrap();
    let x = engine.cluster_variables().get(None, "x").unwrap();
    assert_eq!((x.id, &x.value), (id, &Value::Int(2)));
    let delete = || Command::DeleteClusterVariable {
        tenant_id: None,
        name: "x".into(),
        distributed: true,
        revision: 0,
    };
    assert_eq!(engine.apply_command(delete()).unwrap().len(), 1);
    assert!(
        engine.apply_command(delete()).unwrap().is_empty(),
        "a re-delivered distributed delete is a no-op"
    );
}

/// The REST funnel builds its response (and the fan-out copy) from the
/// applying command's OWN events — never a re-read of live state, which a
/// concurrent mutation could change in between (PR #1670 review). Pin the
/// contract that makes that possible: a create/update emits exactly one
/// lifecycle event carrying the full post-mutation record, and a delete
/// emits exactly one carrying none.
#[test]
fn lifecycle_events_carry_the_full_post_mutation_record() {
    let mut engine = Engine::new();
    let events = engine
        .apply_command(create(None, "x", Value::Int(1), false))
        .unwrap();
    assert_eq!(events.len(), 1);
    let Event::ClusterVariableCreated {
        value,
        kind,
        metadata,
        ..
    } = &events[0]
    else {
        panic!("a create emits exactly its ClusterVariableCreated record");
    };
    assert_eq!(
        (value, kind, metadata.is_empty()),
        (&Value::Int(1), &ClusterVariableKind::Json, true)
    );

    let events = engine
        .apply_command(Command::UpdateClusterVariable {
            tenant_id: None,
            name: "x".into(),
            value: Value::Int(2),
            metadata: BTreeMap::from([("owner".to_string(), Value::Str("ops".into()))]),
        })
        .unwrap();
    assert_eq!(events.len(), 1);
    let Event::ClusterVariableUpdated {
        value,
        kind,
        metadata,
        ..
    } = &events[0]
    else {
        panic!("an update emits exactly its ClusterVariableUpdated record");
    };
    assert_eq!(value, &Value::Int(2));
    assert_eq!(metadata.get("owner"), Some(&Value::Str("ops".into())));
    assert_eq!(
        kind,
        &ClusterVariableKind::Json,
        "an update event carries the variable's preserved kind, captured in the committing turn"
    );

    let events = engine
        .apply_command(Command::DeleteClusterVariable {
            tenant_id: None,
            name: "x".into(),
            distributed: false,
            revision: 0,
        })
        .unwrap();
    assert_eq!(events.len(), 1);
    assert!(
        matches!(&events[0], Event::ClusterVariableDeleted { .. }),
        "a delete emits exactly its ClusterVariableDeleted record"
    );
}

/// The update event's `kind` is the variable's PRESERVED kind (fixed at
/// creation), captured in the same turn that validates and commits the
/// update — never a placeholder. A SECRET_REFERENCE variable updated with a
/// new value must emit `kind: SecretReference`, so a gateway deriving the
/// response/fan-out record from the proposal's own events never mixes the
/// new value with a wrong (e.g. re-created replacement's) kind (PR #1670
/// review).
#[test]
fn update_event_carries_the_preserved_kind() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::CreateClusterVariable {
            tenant_id: None,
            name: "api_token".into(),
            value: Value::Str("camunda.secrets.TOKEN".into()),
            kind: ClusterVariableKind::SecretReference,
            metadata: BTreeMap::new(),
            distributed: false,
            revision: 0,
        })
        .unwrap();
    let events = engine
        .apply_command(Command::UpdateClusterVariable {
            tenant_id: None,
            name: "api_token".into(),
            value: Value::Str("camunda.secrets.ROTATED".into()),
            metadata: BTreeMap::new(),
        })
        .unwrap();
    let Event::ClusterVariableUpdated { kind, value, .. } = &events[0] else {
        panic!("an update emits exactly its ClusterVariableUpdated record");
    };
    assert_eq!(kind, &ClusterVariableKind::SecretReference);
    assert_eq!(value, &Value::Str("camunda.secrets.ROTATED".into()));
    // The stored record keeps its kind and id across the update.
    let stored = engine
        .state()
        .cluster_variables
        .get(None, "api_token")
        .expect("stored");
    assert_eq!(stored.kind, ClusterVariableKind::SecretReference);
}

/// PR #1670 review: the peer-feature requirement derived from recovered state
/// must be one-way — once a partition applied a cluster-variable create, the
/// retained log/snapshot depends on `cluster-variables-v1` even after every
/// variable was deleted, and across snapshot restore.
#[cfg(feature = "serde")]
#[test]
fn cluster_variables_ever_used_is_sticky_across_delete_and_snapshot() {
    let mut engine = Engine::new();
    assert!(!engine.cluster_variables_ever_used());
    engine
        .apply_command(create(None, "x", Value::Int(1), false))
        .unwrap();
    assert!(engine.cluster_variables_ever_used());
    engine
        .apply_command(Command::DeleteClusterVariable {
            tenant_id: None,
            name: "x".into(),
            distributed: false,
            revision: 0,
        })
        .unwrap();
    assert!(engine.state.cluster_variables.is_empty());
    assert!(engine.cluster_variables_ever_used(), "sticky after delete");
    let json = serde_json::to_string(&engine.snapshot_control_only()).unwrap();
    let restored = Engine::from_snapshot(serde_json::from_str::<EngineSnapshot>(&json).unwrap());
    assert!(
        restored.cluster_variables_ever_used(),
        "sticky across snapshot"
    );
}

// ---- #3606: ordered, durable cross-partition distribution ----

fn copy(name: &str, value: i64, revision: u64) -> Command {
    Command::CreateClusterVariable {
        tenant_id: None,
        name: name.to_string(),
        value: Value::Int(value),
        kind: ClusterVariableKind::Json,
        metadata: BTreeMap::new(),
        distributed: true,
        revision,
    }
}

fn delete_copy(name: &str, revision: u64) -> Command {
    Command::DeleteClusterVariable {
        tenant_id: None,
        name: name.to_string(),
        distributed: true,
        revision,
    }
}

/// An engine that records every emitted event, so a test can replay it.
#[derive(Default)]
struct Recorded {
    engine: Engine,
    log: Vec<Event>,
}

impl Recorded {
    fn apply_command(&mut self, cmd: Command) -> Result<Vec<Event>, EngineError> {
        let events = self.engine.apply_command(cmd)?;
        self.log.extend(events.iter().cloned());
        Ok(events)
    }

    fn cluster_variables(&self) -> &crate::cluster_vars::ClusterVariableState {
        self.engine.cluster_variables()
    }
}

fn replay(r: &Recorded) -> Engine {
    Engine::replay(r.log.clone())
}

fn value_of(engine: &Recorded, name: &str) -> Option<Value> {
    engine
        .cluster_variables()
        .get(None, name)
        .map(|v| v.value.clone())
}

/// Two gateways deliver their copies to a follower partition out of
/// authoritative commit order: the older copy arriving last must not win.
#[test]
fn out_of_order_copies_across_gateways_keep_the_newest_revision() {
    let mut follower = Recorded::default();
    // Gateway B's copy (revision 2) overtakes gateway A's (revision 1).
    // The journal fence (#3606) precedes the first revisioned record.
    assert_eq!(follower.apply_command(copy("cfg", 2, 2)).unwrap().len(), 2);
    let stale = follower.apply_command(copy("cfg", 1, 1)).unwrap();
    assert!(stale.is_empty(), "a stale copy emits nothing: {stale:?}");
    assert_eq!(value_of(&follower, "cfg"), Some(Value::Int(2)));
    // A re-delivery of the applied revision is an idempotent no-op.
    assert!(follower
        .apply_command(copy("cfg", 2, 2))
        .unwrap()
        .is_empty());
    // A newer one still lands.
    follower.apply_command(copy("cfg", 3, 3)).unwrap();
    assert_eq!(value_of(&follower, "cfg"), Some(Value::Int(3)));
    // The bookkeeping survives replay (it is folded from the events).
    let replayed = replay(&follower);
    assert_eq!(replayed.cluster_variables(), follower.cluster_variables());
}

/// A delete overtaken by an older update: the tombstone rejects the stale
/// update, so the deleted variable is not resurrected — also when the
/// delete copy reaches a partition that never held the variable.
#[test]
fn delete_then_stale_update_stays_deleted() {
    let mut follower = Recorded::default();
    follower.apply_command(copy("cfg", 1, 1)).unwrap();
    let deleted = follower.apply_command(delete_copy("cfg", 3)).unwrap();
    assert_eq!(deleted.len(), 1);
    assert!(follower
        .apply_command(copy("cfg", 2, 2))
        .unwrap()
        .is_empty());
    assert_eq!(value_of(&follower, "cfg"), None);
    assert_eq!(follower.cluster_variables().revisions.get(None, "cfg"), 3);

    // The delete arrives before the create ever did: it still tombstones.
    let mut fresh = Recorded::default();
    // The journal fence (#3606) precedes the first revisioned record.
    assert_eq!(fresh.apply_command(delete_copy("cfg", 3)).unwrap().len(), 2);
    assert!(fresh.apply_command(copy("cfg", 2, 2)).unwrap().is_empty());
    assert_eq!(value_of(&fresh, "cfg"), None);
    // A re-create after the delete (a newer revision) lands.
    fresh.apply_command(copy("cfg", 9, 4)).unwrap();
    assert_eq!(value_of(&fresh, "cfg"), Some(Value::Int(9)));
    let replayed = replay(&fresh);
    assert_eq!(replayed.cluster_variables(), fresh.cluster_variables());
}

/// A legacy copy (revision 0, from a gateway that predates revisions during
/// a rolling upgrade) keeps last-writer-wins only while the variable has no
/// revisioned history; once one landed, the unordered legacy copy is ignored.
#[test]
fn legacy_copies_win_only_without_revisioned_history() {
    let mut follower = Recorded::default();
    follower.apply_command(copy("cfg", 1, 0)).unwrap();
    follower.apply_command(copy("cfg", 2, 0)).unwrap();
    assert_eq!(value_of(&follower, "cfg"), Some(Value::Int(2)));
    follower.apply_command(copy("cfg", 5, 5)).unwrap();
    assert!(follower
        .apply_command(copy("cfg", 1, 0))
        .unwrap()
        .is_empty());
    assert_eq!(value_of(&follower, "cfg"), Some(Value::Int(5)));
    assert!(follower
        .apply_command(delete_copy("cfg", 0))
        .unwrap()
        .is_empty());
    assert_eq!(value_of(&follower, "cfg"), Some(Value::Int(5)));
}

/// Authoritative writes are stamped with strictly increasing revisions and
/// record a pending distribution in the SAME proposal; only an
/// acknowledgement covering the latest revision clears it.
#[test]
fn authoritative_writes_record_pending_distribution_until_acknowledged() {
    let mut p0 = Recorded::default();
    let revision_of = |events: &[Event]| match events.last() {
        Some(Event::ClusterVariableCreated {
            revision,
            distributed,
            ..
        })
        | Some(Event::ClusterVariableUpdated {
            revision,
            distributed,
            ..
        })
        | Some(Event::ClusterVariableDeleted {
            revision,
            distributed,
            ..
        }) => {
            assert!(!distributed, "an authoritative write is not a copy");
            *revision
        }
        other => panic!("lifecycle event expected: {other:?}"),
    };
    let r1 = revision_of(
        &p0.apply_command(create(None, "a", Value::Int(1), false))
            .unwrap(),
    );
    let r2 = revision_of(
        &p0.apply_command(Command::UpdateClusterVariable {
            tenant_id: None,
            name: "a".into(),
            value: Value::Int(2),
            metadata: BTreeMap::new(),
        })
        .unwrap(),
    );
    let r3 = revision_of(
        &p0.apply_command(create(None, "b", Value::Int(1), false))
            .unwrap(),
    );
    assert!(0 < r1 && r1 < r2 && r2 < r3);
    assert_eq!(p0.cluster_variables().pending.get(None, "a"), r2);
    assert_eq!(p0.cluster_variables().pending.get(None, "b"), r3);

    let ack = |name: &str, revision| Command::AcknowledgeDistribution {
        target: crate::event::DistributionTarget::ClusterVariable {
            tenant_id: None,
            name: name.to_string(),
        },
        revision,
    };
    // An ack of the overtaken revision leaves the newer one pending.
    assert!(p0.apply_command(ack("a", r1)).unwrap().is_empty());
    assert_eq!(p0.cluster_variables().pending.get(None, "a"), r2);
    assert_eq!(p0.apply_command(ack("a", r2)).unwrap().len(), 1);
    assert_eq!(p0.cluster_variables().pending.get(None, "a"), 0);
    // A delete is pending too, and survives replay until acknowledged.
    let r4 = revision_of(
        &p0.apply_command(Command::DeleteClusterVariable {
            tenant_id: None,
            name: "a".into(),
            distributed: false,
            revision: 0,
        })
        .unwrap(),
    );
    assert!(r4 > r3);
    let replayed = replay(&p0);
    assert_eq!(replayed.cluster_variables().pending.get(None, "a"), r4);
    assert_eq!(replayed.cluster_variables(), p0.cluster_variables());
    // Acknowledging an unknown or already-cleared target is a no-op.
    assert!(p0.apply_command(ack("a", r2)).unwrap().is_empty());
    assert!(p0.apply_command(ack("zzz", 99)).unwrap().is_empty());
}

/// The pending distributions are the copies of partition 0's CURRENT state
/// (a tombstone becomes a delete copy); applying them on a follower and the
/// acknowledgement on partition 0 converges both and drains the queue.
#[test]
fn pending_distributions_converge_a_follower_and_drain_on_ack() {
    let mut p0 = Engine::new();
    let mut follower = Engine::new();
    p0.apply_command(create(None, "a", Value::Int(1), false))
        .unwrap();
    p0.apply_command(create(Some("t1"), "b", Value::Int(2), false))
        .unwrap();
    p0.apply_command(Command::DeleteClusterVariable {
        tenant_id: None,
        name: "a".into(),
        distributed: false,
        revision: 0,
    })
    .unwrap();
    let pending = p0.pending_distributions();
    assert_eq!(pending.len(), 2, "{pending:?}");
    // Delivered in reverse, and twice: order and duplicates are harmless.
    for d in pending.iter().rev().chain(pending.iter()) {
        follower.apply_command(d.copy.clone()).unwrap();
    }
    assert_eq!(follower.cluster_variables().get(None, "a"), None);
    assert_eq!(
        follower
            .cluster_variables()
            .get(Some("t1"), "b")
            .map(|v| v.value.clone()),
        Some(Value::Int(2))
    );
    assert_eq!(
        follower.cluster_variables().revisions,
        p0.cluster_variables().revisions
    );
    assert!(
        follower.pending_distributions().is_empty(),
        "copies are not pending"
    );
    for d in &pending {
        p0.apply_command(d.acknowledgement()).unwrap();
    }
    assert!(p0.pending_distributions().is_empty());
}

/// #3606: a revisioned configuration write (cluster variable or global
/// listener) advances the snapshot format to the current one, and keeps it
/// there after delete and snapshot recovery — so a rolled-back binary
/// refuses the snapshot (FormatMismatch) instead of silently dropping the
/// revisions, tombstones and pending distributions once the version-fenced
/// log entries have been compacted away.
#[test]
fn config_distribution_advances_the_snapshot_format_stickily() {
    let mut engine = Engine::new();
    assert!(engine.state().snapshot_format_version() < crate::SNAPSHOT_FORMAT_VERSION);
    engine
        .apply_command(create(None, "limit", Value::number(1.0), false))
        .unwrap();
    assert!(engine.config_distribution_ever_used());
    assert_eq!(
        engine.state().snapshot_format_version(),
        crate::PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION
    );
    engine
        .apply_command(Command::DeleteClusterVariable {
            tenant_id: None,
            name: "limit".into(),
            distributed: false,
            revision: 0,
        })
        .unwrap();
    assert_eq!(
        engine.state().snapshot_format_version(),
        crate::PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION,
        "sticky across delete (the tombstone must survive)"
    );
    #[cfg(feature = "serde")]
    {
        let restored = Engine::from_snapshot(engine.snapshot());
        assert_eq!(
            restored.state().snapshot_format_version(),
            crate::PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION,
            "sticky across snapshot recovery (the compacted-log case)"
        );
    }
    // The global-listener counter alone also fences.
    let mut listeners = Engine::new();
    listeners.state_mut().global_task_listeners.revision = 1;
    assert_eq!(
        listeners.state().snapshot_format_version(),
        crate::PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION
    );
}

/// A recipient partition journals no `DistributionAcknowledged` (only
/// partition 0 does), so its journal needs its own old-reader fence (#3606):
/// the first revisioned copy is preceded by exactly one
/// `ConfigDistributionActivated`, which a pre-#3606 decoder rejects as an
/// unknown variant instead of silently dropping the revisions/tombstones.
#[test]
fn recipient_journal_is_fenced_before_its_first_revisioned_copy() {
    let mut follower = Recorded::default();
    let first = follower.apply_command(delete_copy("gone", 4)).unwrap();
    assert!(
        matches!(
            first.as_slice(),
            [
                Event::ConfigDistributionActivated { partition: 0 },
                Event::ClusterVariableDeleted { revision: 4, .. }
            ]
        ),
        "{first:?}"
    );
    // One-way: later revisioned records are not re-fenced.
    let next = follower.apply_command(copy("cfg", 1, 5)).unwrap();
    assert!(
        matches!(next.as_slice(), [Event::ClusterVariableCreated { .. }]),
        "{next:?}"
    );
    // The fence is in the journal as an externally tagged variant an older
    // reader cannot decode.
    #[cfg(feature = "serde")]
    {
        let json = serde_json::to_string(&first[0]).unwrap();
        assert!(json.contains("ConfigDistributionActivated"), "{json}");
    }
    assert_eq!(
        replay(&follower).cluster_variables(),
        follower.cluster_variables()
    );
}

/// A legacy (unrevisioned) copy and an authoritative write keep the
/// previous release's event shape: only recipient copies are fenced.
#[test]
fn legacy_copy_and_authoritative_write_are_not_fenced() {
    let mut follower = Recorded::default();
    let events = follower.apply_command(copy("cfg", 1, 0)).unwrap();
    assert!(
        matches!(events.as_slice(), [Event::ClusterVariableCreated { .. }]),
        "{events:?}"
    );
    let mut p0 = Recorded::default();
    let events = p0
        .apply_command(create(None, "x", Value::Int(1), false))
        .unwrap();
    assert!(
        matches!(
            events.as_slice(),
            [Event::ClusterVariableCreated { revision: 1, .. }]
        ),
        "{events:?}"
    );
}

/// PR #3702 review: the distributor reads a bounded page of the backlog
/// inside the partition-0 actor. Each page is a prefix of the full canonical
/// list, never longer than its limit, and acknowledging a page exposes the
/// next one, so paging drains the whole backlog.
#[test]
fn pending_distribution_pages_are_bounded_prefixes_that_drain() {
    let mut p0 = Engine::new();
    for i in 0..5 {
        p0.apply_command(create(None, &format!("g{i}"), Value::Int(i), false))
            .unwrap();
        p0.apply_command(create(Some("t1"), &format!("t{i}"), Value::Int(i), false))
            .unwrap();
    }
    let all = p0.pending_distributions();
    assert_eq!(all.len(), 10);
    assert!(p0.pending_distributions_page(0).is_empty());
    for limit in [1, 3, 10, 11] {
        let page = p0.pending_distributions_page(limit);
        assert_eq!(page.len(), limit.min(all.len()));
        assert_eq!(page.as_slice(), &all[..page.len()]);
    }
    let mut drained = 0;
    loop {
        let page = p0.pending_distributions_page(3);
        if page.is_empty() {
            break;
        }
        for d in &page {
            p0.apply_command(d.acknowledgement()).unwrap();
        }
        drained += page.len();
    }
    assert_eq!(drained, 10);
}
