//! #3391: the per-instance migration log (`ProcessInstance::migrations`) is an
//! additive snapshot field. A snapshot written before it (no `migrations` key)
//! must still load, with an empty log, and an instance that was never migrated
//! must serialize byte-identically to the pre-#3391 shape (field omitted).
#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use nanobpmn_engine_core::{Command, Engine, ProcessBuilder, ProcessDefinition, ProcessInstance};

fn def(id: &str) -> ProcessDefinition {
    ProcessBuilder::new(id)
        .start_event("s")
        .service_task("t", "worker")
        .service_task("u", "worker")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "u")
        .connect("u", "e")
        .build()
        .unwrap()
}

#[test]
fn old_snapshot_without_migration_log_round_trips() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(def("pa")))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(def("pb")))
        .unwrap();
    engine
        .apply_command(Command::create_instance("pa"))
        .unwrap();
    let inst = *engine.state().instances.keys().next().unwrap();

    // Never migrated: the field is omitted, so the shape is the pre-#3391 one.
    let unmigrated = serde_json::to_value(&engine.state().instances[&inst]).unwrap();
    assert!(unmigrated.get("migrations").is_none());

    let target = engine.state().processes.get("pb").unwrap().key;
    engine
        .apply_command(Command::migrate_instance(
            inst,
            target,
            vec![
                ("t".to_string(), "t".to_string()),
                ("u".to_string(), "u".to_string()),
            ],
        ))
        .unwrap();
    let migrated = &engine.state().instances[&inst];
    assert_eq!(migrated.migrations.len(), 1);

    // Current shape round-trips with its log.
    let json = serde_json::to_value(migrated).unwrap();
    assert!(json.get("migrations").is_some());
    let back: ProcessInstance = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(&back, migrated);

    // A pre-#3391 snapshot (key stripped) loads with an empty log and
    // re-serializes to the same old shape.
    let mut old = json;
    old.as_object_mut().unwrap().remove("migrations");
    let legacy: ProcessInstance = serde_json::from_value(old.clone()).unwrap();
    assert!(legacy.migrations.is_empty());
    assert_eq!(serde_json::to_value(&legacy).unwrap(), old);
}

#[test]
fn migration_log_is_bounded_and_resolves_latest_carrier() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(def("pa")))
        .unwrap();
    engine
        .apply_command(Command::create_instance("pa"))
        .unwrap();
    let mut inst: ProcessInstance = engine.state().instances.values().next().unwrap().clone();
    inst.migrations.clear();

    let rows = |ks: &[u64], e: &str| -> Vec<(u64, String)> {
        ks.iter().map(|k| (*k, e.to_string())).collect()
    };
    let ident = |i: &ProcessInstance, k: u64| {
        i.migrated_identity_of(k).map(|m| {
            (
                m.process_id.to_string(),
                m.definition_key,
                m.element_id.to_string(),
            )
        })
    };
    inst.record_migration("pb", 2, 1, rows(&[12, 10, 11], "t2"), Vec::new());
    inst.record_migration("pc", 3, 2, rows(&[12, 13], "t3"), Vec::new());
    assert_eq!(inst.migrations.len(), 2);
    let kept: Vec<u64> = inst.migrations[0].carried.iter().map(|r| r.key).collect();
    assert_eq!(kept, vec![10, 11], "sorted, and pruned of re-carried keys");
    assert_eq!(ident(&inst, 10), Some(("pb".into(), 2, "t2".into())));
    assert_eq!(ident(&inst, 12), Some(("pc".into(), 3, "t3".into())));
    assert_eq!(ident(&inst, 9), None);

    // Every earlier key re-carried: the earlier entry empties and is dropped.
    inst.record_migration("pd", 4, 3, rows(&[10, 11, 12, 13], "t4"), Vec::new());
    assert_eq!(inst.migrations.len(), 1);
    assert_eq!(ident(&inst, 11), Some(("pd".into(), 4, "t4".into())));
}

/// #3391 review: a row two successive migrations both leave unmapped keeps
/// the provenance of the FIRST (replay leaves it on the original
/// definition), and an unresolvable source (`0`) never logs a kept row.
#[test]
fn kept_row_keeps_its_earliest_provenance_and_unresolved_source_logs_nothing() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(def("pa")))
        .unwrap();
    engine
        .apply_command(Command::create_instance("pa"))
        .unwrap();
    let mut inst: ProcessInstance = engine.state().instances.values().next().unwrap().clone();
    inst.migrations.clear();
    let source_key = inst.process_definition_key;
    let rows = |ks: &[u64], e: &str| -> Vec<(u64, String)> {
        ks.iter().map(|k| (*k, e.to_string())).collect()
    };
    // A -> B maps only u (20); t (30) is kept on A.
    inst.record_migration("pb", 2, source_key, rows(&[20], "u"), rows(&[30], "t"));
    inst.process_id = "pb".into();
    inst.process_definition_key = 2;
    // B -> C maps only u again; t is again unmapped.
    inst.record_migration("pc", 3, 2, rows(&[20], "u"), rows(&[30], "t"));
    let m = inst.migrated_identity_of(30).unwrap();
    assert_eq!((m.process_id, m.definition_key), ("pa", source_key));

    // Unresolvable source: the kept row is not logged at all.
    let mut legacy = inst.clone();
    legacy.migrations.clear();
    legacy.record_migration("pd", 4, 0, rows(&[20], "u"), rows(&[31], "t"));
    assert!(legacy.migrated_identity_of(31).is_none());
    assert!(legacy.migrated_identity_of(20).is_some());
}

/// #3391 review: a completed job on a MAPPED element is re-homed by the event
/// projection, so the log carries it too (with its mapped element id), while
/// a completed element instance (no longer active) is not carried.
#[test]
fn migration_log_carries_mapped_settled_jobs_with_their_mapped_ids() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(def("pa")))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(
            ProcessBuilder::new("pb")
                .start_event("s")
                .service_task("t2", "worker")
                .service_task("u", "worker")
                .end_event("e")
                .connect("s", "t2")
                .connect("t2", "u")
                .connect("u", "e")
                .build()
                .unwrap(),
        ))
        .unwrap();
    engine
        .apply_command(Command::create_instance("pa"))
        .unwrap();
    let inst = *engine.state().instances.keys().next().unwrap();
    let job_t = *engine.state().jobs.keys().next().unwrap();
    engine
        .apply_command(Command::activate_jobs("worker", "w", 1, 60_000, 1))
        .unwrap();
    engine.apply_command(Command::complete_job(job_t)).unwrap();
    let target = engine.state().processes.get("pb").unwrap().key;
    engine
        .apply_command(Command::migrate_instance(
            inst,
            target,
            vec![
                ("t".to_string(), "t2".to_string()),
                ("u".to_string(), "u".to_string()),
            ],
        ))
        .unwrap();
    let i = &engine.state().instances[&inst];
    assert!(
        engine.state().jobs.contains_key(&job_t),
        "the engine retains the completed job"
    );
    let m = i
        .migrated_identity_of(job_t)
        .expect("mapped settled job carried");
    assert_eq!(
        (m.process_id, m.definition_key, m.element_id),
        ("pb", target, "t2")
    );
    for (k, id) in &i.active {
        assert_eq!(
            i.migrated_identity_of(*k).map(|m| m.element_id),
            Some(id.as_str())
        );
    }
}

/// #3391 review: a completed job on an element the migration does NOT map is
/// left on the source identity by replay, so the log records it as kept (with
/// the source identity) — a snapshot-adopting read model that never saw the
/// job must not seed it under the instance's new definition. The source-side
/// fields are additive: an entry written before them still decodes.
#[test]
fn migration_log_keeps_unmapped_settled_jobs_on_the_source_identity() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(def("pa")))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(def("pb")))
        .unwrap();
    engine
        .apply_command(Command::create_instance("pa"))
        .unwrap();
    let inst = *engine.state().instances.keys().next().unwrap();
    let source = engine.state().processes.get("pa").unwrap().key;
    let job_t = *engine.state().jobs.keys().next().unwrap();
    engine
        .apply_command(Command::activate_jobs("worker", "w", 1, 60_000, 1))
        .unwrap();
    engine.apply_command(Command::complete_job(job_t)).unwrap();
    let target = engine.state().processes.get("pb").unwrap().key;
    engine
        .apply_command(Command::migrate_instance(
            inst,
            target,
            vec![("u".to_string(), "u".to_string())],
        ))
        .unwrap();
    let i = &engine.state().instances[&inst];
    let m = i.migrated_identity_of(job_t).expect("unmapped job kept");
    assert_eq!(
        (m.process_id, m.definition_key, m.element_id),
        ("pa", source, "t")
    );
    // The one-pass lookup agrees with the per-key one for every logged row.
    let all = i.migrated_identities();
    assert!(!all.is_empty());
    for (k, ident) in &all {
        assert_eq!(i.migrated_identity_of(*k).as_ref(), Some(ident));
    }

    // An entry serialized before the source/kept fields loads with defaults.
    let mut json = serde_json::to_value(i).unwrap();
    for e in json["migrations"].as_array_mut().unwrap() {
        let o = e.as_object_mut().unwrap();
        o.remove("source_process_id");
        o.remove("source_process_definition_key");
        o.remove("kept");
    }
    let back: ProcessInstance = serde_json::from_value(json).unwrap();
    assert!(back.migrations.iter().all(|e| e.kept.is_empty()));
    assert_eq!(back.migrated_identity_of(job_t), None);
}

/// #3391 review: a pinned instance whose definition was deleted logs its
/// PINNED key as the migration source, never the latest version by id; only
/// a legacy unpinned instance resolves by process id.
#[test]
fn migration_source_key_uses_pinned_key_even_when_deleted() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(def("pa")))
        .unwrap();
    engine
        .apply_command(Command::create_instance("pa"))
        .unwrap();
    let inst = *engine.state().instances.keys().next().unwrap();
    let v1 = engine.state().instances[&inst].process_definition_key;
    let changed = ProcessBuilder::new("pa")
        .start_event("s")
        .service_task("t", "worker")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(changed))
        .unwrap();
    let v2 = engine.state().processes.get("pa").unwrap().key;
    assert_ne!(v1, v2);

    let mut state = engine.state().clone();
    state.process_versions.remove(&v1);
    let pinned = state.instances[&inst].clone();
    assert_eq!(state.migration_source_key(&pinned), v1);

    let mut legacy = pinned;
    legacy.process_definition_key = 0;
    assert_eq!(state.migration_source_key(&legacy), v2);
}
