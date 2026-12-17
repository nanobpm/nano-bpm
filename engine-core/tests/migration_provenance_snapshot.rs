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

    inst.record_migration("pb", 2, vec![10, 11, 12]);
    inst.record_migration("pc", 3, vec![12, 13]);
    assert_eq!(inst.migrations.len(), 2);
    assert_eq!(inst.migrations[0].carried_keys, vec![10, 11]);
    assert_eq!(inst.migrated_identity_of(10), Some(("pb", 2)));
    assert_eq!(inst.migrated_identity_of(12), Some(("pc", 3)));
    assert_eq!(inst.migrated_identity_of(9), None);

    // Every earlier key still live: the earlier entry empties and is dropped.
    inst.record_migration("pd", 4, vec![10, 11, 12, 13]);
    assert_eq!(inst.migrations.len(), 1);
    assert_eq!(inst.migrated_identity_of(11), Some(("pd", 4)));
}
