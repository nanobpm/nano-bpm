//! Process-definition suspension (#2177, Camunda 8.11).
use super::*;

fn deploy_two_versions(engine: &mut Engine) -> (Key, Key) {
    // Distinct task types, so the second deploy is a new version (an
    // identical redeploy is deduplicated).
    let def = |job_type: &str| {
        ProcessBuilder::new("orders")
            .start_event("start")
            .service_task("work", job_type)
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .unwrap()
    };
    let key_of = |events: Vec<Event>| {
        events
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap()
    };
    let v1 = key_of(
        engine
            .apply_command(Command::DeployProcess(def("a")))
            .unwrap(),
    );
    let v2 = key_of(
        engine
            .apply_command(Command::DeployProcess(def("b")))
            .unwrap(),
    );
    (v1, v2)
}

fn set(engine: &mut Engine, key: Key, suspended: bool) -> Vec<Event> {
    engine
        .apply_command(Command::SetProcessDefinitionSuspension {
            process_definition_key: key,
            suspended,
        })
        .unwrap()
}

fn create_by_key(engine: &mut Engine, key: Key) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::CreateInstance {
        process_id: String::new(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: Some(key),
        version: None,
    })
}

#[test]
fn suspend_by_key_blocks_creation_repeat_is_noop_and_resume_unblocks() {
    let mut engine = Engine::new();
    let (v1, v2) = deploy_two_versions(&mut engine);
    // A running instance of v2, created before the suspension.
    let running = create_by_key(&mut engine, v2).unwrap();
    let running_key = running.iter().find_map(|e| e.instance_key()).unwrap();

    // Suspend v2: one change event.
    assert_eq!(
        set(&mut engine, v2, true),
        vec![Event::ProcessDefinitionSuspensionChanged {
            process_definition_key: v2,
            suspended: true,
            revision: 1,
        }]
    );
    // Creation pinned to v2 is rejected ...
    assert!(matches!(
        create_by_key(&mut engine, v2),
        Err(EngineError::ProcessDefinitionSuspended { process_definition_key, .. })
            if process_definition_key == v2
    ));
    // ... while an unpinned by-id create resolves to the highest ACTIVE
    // version (v1), per spec/process-instances.yaml.
    let by_id = engine
        .apply_command(Command::create_instance("orders"))
        .unwrap();
    assert!(by_id.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == v1
    )));
    // ... while the other version still creates, and the running instance is
    // untouched (instance suspension is a separate, explicit step).
    assert!(create_by_key(&mut engine, v1).is_ok());
    assert_eq!(
        engine.instance(running_key).unwrap().state,
        crate::state::ProcessInstanceState::Active
    );

    // Repeat suspend: idempotent, no event.
    assert!(set(&mut engine, v2, true).is_empty());

    // Resume by key: one change event, and creation works again.
    assert_eq!(
        set(&mut engine, v2, false),
        vec![Event::ProcessDefinitionSuspensionChanged {
            process_definition_key: v2,
            suspended: false,
            revision: 2,
        }]
    );
    assert!(create_by_key(&mut engine, v2).is_ok());
    // Repeat resume: idempotent, no event.
    assert!(set(&mut engine, v2, false).is_empty());
}

#[test]
fn suspending_an_unknown_definition_is_not_found() {
    let mut engine = Engine::new();
    assert!(matches!(
        engine.apply_command(Command::SetProcessDefinitionSuspension {
            process_definition_key: 42,
            suspended: true,
        }),
        Err(EngineError::ProcessNotFound { .. })
    ));
}

/// The suspension is a deployment-class record: installing it on another
/// partition (the in-memory / peer deployment fan-out) and replaying a journal
/// both reproduce the suspended set, so every partition rejects creation.
#[test]
fn suspension_rides_deployment_install_and_replay() {
    let mut owner = Engine::new();
    let mut journal: Vec<Event> = Vec::new();
    let def = ProcessBuilder::new("orders")
        .start_event("start")
        .end_event("end")
        .connect("start", "end")
        .build()
        .unwrap();
    journal.extend(owner.apply_command(Command::DeployProcess(def)).unwrap());
    let key = owner.state().processes["orders"].key;
    let suspend = set(&mut owner, key, true);
    assert!(suspend.iter().all(Event::is_deployment));
    journal.extend(suspend);

    let mut sibling = Engine::new();
    sibling.install_deployment(&journal);
    assert!(sibling.state().suspended_process_definitions.contains(&key));
    assert!(matches!(
        create_by_key(&mut sibling, key),
        Err(EngineError::ProcessDefinitionSuspended { .. })
    ));

    let replayed = Engine::replay(journal);
    assert!(replayed
        .state()
        .suspended_process_definitions
        .contains(&key));
}

/// Every version suspended: an unpinned by-id create reports the suspension.
#[test]
fn by_id_create_with_every_version_suspended_is_rejected() {
    let mut engine = Engine::new();
    let (v1, v2) = deploy_two_versions(&mut engine);
    set(&mut engine, v1, true);
    set(&mut engine, v2, true);
    assert!(matches!(
        engine.apply_command(Command::create_instance("orders")),
        Err(EngineError::ProcessDefinitionSuspended { process_definition_key, .. })
            if process_definition_key == v2
    ));
}

/// A pre-retention snapshot has an empty `process_versions`; its definitions
/// (still in `processes`) must remain suspendable and resumable.
#[test]
fn legacy_snapshot_definitions_can_be_suspended_and_resumed() {
    let mut engine = Engine::new();
    let (_, v2) = deploy_two_versions(&mut engine);
    engine.state_mut().process_versions.clear();
    assert_eq!(set(&mut engine, v2, true).len(), 1);
    assert_eq!(set(&mut engine, v2, false).len(), 1);
}

fn instances_of(engine: &Engine, key: Key) -> usize {
    engine
        .state()
        .instances
        .values()
        .filter(|i| i.process_definition_key == key)
        .count()
}

/// Message and timer starts create no instance of a suspended definition.
#[test]
fn triggered_starts_skip_a_suspended_definition() {
    let def = ProcessBuilder::new("triggered")
        .message_start_event("m", "kick")
        .timer_start_event_cycle("t", 5_000)
        .end_event("me")
        .end_event("te")
        .connect("m", "me")
        .connect("t", "te")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command_at(Command::DeployProcess(def), 1_000)
        .unwrap();
    let key = engine.state().processes["triggered"].key;
    set(&mut engine, key, true);
    engine.correlate_message("kick", "", BTreeMap::new(), 2_000);
    engine.trigger_timers(6_000);
    assert_eq!(engine.state().instances.len(), 0);
    // Resumed: both start paths create again (the cycle re-armed meanwhile).
    set(&mut engine, key, false);
    engine.correlate_message("kick", "", BTreeMap::new(), 7_000);
    engine.trigger_timers(11_000);
    assert_eq!(instances_of(&engine, key), 2);
}

/// Conditional starts skip a suspended definition; pinning one is rejected.
#[test]
fn conditional_start_skips_a_suspended_definition() {
    let def = ProcessBuilder::new("cond")
        .conditional_start_event("c", "=x > 1")
        .end_event("e")
        .connect("c", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let key = engine.state().processes["cond"].key;
    set(&mut engine, key, true);
    let vars: BTreeMap<String, Value> = [("x".to_string(), Value::Int(5))].into();
    engine
        .apply_command(Command::EvaluateConditionalStartEvents {
            variables: vars.clone(),
            process_definition_key: None,
        })
        .unwrap();
    assert_eq!(engine.state().instances.len(), 0);
    assert!(matches!(
        engine.apply_command(Command::EvaluateConditionalStartEvents {
            variables: vars,
            process_definition_key: Some(key),
        }),
        Err(EngineError::ProcessDefinitionSuspended { .. })
    ));
}

/// The legacy resumption twin: a replica that still holds a legacy
/// suspension the owner later resumed (both revision 0) converges on the
/// seed instead of staying suspended forever (#2186).
#[test]
fn seed_carries_a_legacy_unrevisioned_resumption() {
    let mut owner = Engine::new();
    let (v1, _) = deploy_two_versions(&mut owner);
    owner.install_deployment(&[change(v1, true, 0), change(v1, false, 0)]);

    let mut replica = Engine::new();
    deploy_two_versions(&mut replica);
    replica.install_deployment(&[change(v1, true, 0)]);
    replica.install_deployment(&seed(&owner));
    assert_eq!(suspension_state(&replica), suspension_state(&owner));
    assert!(create_by_key(&mut replica, v1).is_ok());
}

/// A never-transitioned version contributes nothing to the seed, so a
/// never-suspended deployment seed stays decodable by old-binary peers.
#[test]
fn seed_omits_never_transitioned_versions() {
    let mut owner = Engine::new();
    deploy_two_versions(&mut owner);
    assert!(seed(&owner).is_empty());
}

/// A call activity runs the highest active callee version, and raises a
/// called-element incident when every version is suspended.
#[test]
fn call_activity_skips_suspended_callee_versions() {
    let mut engine = Engine::new();
    let (v1, v2) = deploy_two_versions(&mut engine);
    let parent = ProcessBuilder::new("parent")
        .start_event("s")
        .call_activity("call", "orders")
        .end_event("e")
        .connect("s", "call")
        .connect("call", "e")
        .build()
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(parent))
        .unwrap();
    set(&mut engine, v2, true);
    engine
        .apply_command(Command::create_instance("parent"))
        .unwrap();
    assert_eq!(instances_of(&engine, v1), 1);
    assert_eq!(instances_of(&engine, v2), 0);

    set(&mut engine, v1, true);
    let events = engine
        .apply_command(Command::create_instance("parent"))
        .unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        Event::IncidentRaised { kind: crate::state::IncidentKind::CalledElementError, reason, .. }
            if reason.contains("suspended")
    )));
    assert_eq!(instances_of(&engine, v1), 1);
}

/// A dispatched start delivered AFTER the receiving partition applied the
/// suspension mints no instance (the sender's check is not enough), and the
/// delivery is still recorded so a re-delivery stays deduplicated.
#[test]
fn delayed_dispatch_to_a_suspended_definition_starts_no_instance() {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("orders")
        .start_event("start")
        .end_event("end")
        .connect("start", "end")
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let key = engine.state().processes["orders"].key;
    set(&mut engine, key, true);
    let dispatch = || Command::DispatchStartInstance {
        process_id: "orders".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        message_start: None,
        delivery_key: 77,
        source_definition_key: 0,
    };
    let events = engine.apply_command(dispatch()).unwrap();
    assert!(!events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::RoutedDeliveryRecorded {
            delivery_key: 77,
            ..
        }
    )));
    assert_eq!(instances_of(&engine, key), 0);
    // Re-delivery after resume is still deduplicated: it mints nothing and
    // only re-acknowledges the delivery to the sender (#2404).
    set(&mut engine, key, false);
    assert!(engine
        .apply_command(dispatch())
        .unwrap()
        .iter()
        .all(|e| matches!(e, Event::StartInstanceDispatchDelivered { .. })));
    assert_eq!(instances_of(&engine, key), 0);
}

fn change(key: Key, suspended: bool, revision: u64) -> Event {
    Event::ProcessDefinitionSuspensionChanged {
        process_definition_key: key,
        suspended,
        revision,
    }
}

/// Every delivery order of a suspend → resume → suspend sequence (and every
/// duplication of it) converges every replica on the owner's final state: an
/// older revision delivered late never undoes a newer one (#2177).
#[test]
fn out_of_order_suspend_and_resume_converge_on_every_replica() {
    let mut deploys: Vec<Event> = Vec::new();
    let mut fresh = Engine::new();
    let def = |job_type: &str| {
        ProcessBuilder::new("orders")
            .start_event("start")
            .service_task("work", job_type)
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .unwrap()
    };
    deploys.extend(
        fresh
            .apply_command(Command::DeployProcess(def("a")))
            .unwrap(),
    );
    deploys.extend(
        fresh
            .apply_command(Command::DeployProcess(def("b")))
            .unwrap(),
    );
    let v1 = fresh.state().process_version("orders", 1).unwrap().key;
    let mut transitions = Vec::new();
    transitions.extend(set(&mut fresh, v1, true));
    transitions.extend(set(&mut fresh, v1, false));
    transitions.extend(set(&mut fresh, v1, true));
    assert_eq!(
        transitions,
        vec![
            change(v1, true, 1),
            change(v1, false, 2),
            change(v1, true, 3)
        ]
    );
    let expected_set = fresh.state().suspended_process_definitions.clone();
    let expected_rev = fresh
        .state()
        .process_definition_suspension_revisions
        .clone();
    assert!(expected_set.contains(&v1));

    let orders: [[usize; 3]; 6] = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for order in orders {
        let mut replica = Engine::new();
        replica.install_deployment(&deploys);
        for i in order {
            replica.install_deployment(std::slice::from_ref(&transitions[i]));
        }
        // A duplicate of every transition, delivered again, changes nothing.
        replica.install_deployment(&transitions);
        assert_eq!(
            replica.state().suspended_process_definitions,
            expected_set,
            "{order:?}"
        );
        assert_eq!(
            replica.state().process_definition_suspension_revisions,
            expected_rev,
            "{order:?}"
        );
        assert!(matches!(
            create_by_key(&mut replica, v1),
            Err(EngineError::ProcessDefinitionSuspended { .. })
        ));
    }
}

/// A snapshot-seed copy of an OLDER state, re-applied over a replica that has
/// already seen a newer transition (or replayed after it), never undoes it;
/// and seed + replay of the newer journal reaches the owner's state (#2177).
#[test]
fn snapshot_seed_and_replay_never_undo_a_newer_suspension() {
    let mut owner = Engine::new();
    let (v1, _v2) = deploy_two_versions(&mut owner);
    let mut journal: Vec<Event> = Vec::new();
    let resumed = {
        set(&mut owner, v1, true);
        set(&mut owner, v1, false)
    };
    assert_eq!(resumed, vec![change(v1, false, 2)]);
    let suspend_again = set(&mut owner, v1, true);
    assert_eq!(suspend_again, vec![change(v1, true, 3)]);
    journal.extend(suspend_again.clone());

    // Snapshot of the owner taken at revision 2 (resumed), round-tripped.
    let mut at_rev2 = Engine::new();
    let (r1, _) = deploy_two_versions(&mut at_rev2);
    assert_eq!(r1, v1);
    set(&mut at_rev2, v1, true);
    set(&mut at_rev2, v1, false);
    let stale_seed = change(
        v1,
        at_rev2.state().suspended_process_definitions.contains(&v1),
        at_rev2.state().definition_suspension_revision(v1),
    );
    assert_eq!(stale_seed, change(v1, false, 2));

    // Replica A already holds revision 3; the stale seed must not undo it.
    let mut a = Engine::new();
    deploy_two_versions(&mut a);
    a.install_deployment(&[change(v1, true, 3)]);
    a.install_deployment(std::slice::from_ref(&stale_seed));
    // Replica B restores the stale snapshot first, then replays the newer
    // journal suffix (and the overlapping older records again).
    let mut b = Engine::from_snapshot(at_rev2.snapshot());
    b.install_deployment(&[change(v1, true, 1), change(v1, false, 2)]);
    b.install_deployment(&journal);
    b.install_deployment(&[stale_seed]);

    for (name, replica) in [("seeded", &a), ("snapshot+replay", &b)] {
        assert_eq!(
            replica.state().suspended_process_definitions,
            owner.state().suspended_process_definitions,
            "{name}"
        );
        assert_eq!(
            replica.state().process_definition_suspension_revisions,
            owner.state().process_definition_suspension_revisions,
            "{name}"
        );
    }
}

/// The upgrade boundary: a pre-revision (`revision: 0`) record applies in
/// journal order on a replica that has never seen a revisioned transition, and
/// never applies once one has (#2177).
#[test]
fn legacy_unrevisioned_records_apply_only_before_the_upgrade_boundary() {
    let mut engine = Engine::new();
    let (v1, _) = deploy_two_versions(&mut engine);
    engine.install_deployment(&[change(v1, true, 0)]);
    assert!(engine.state().suspended_process_definitions.contains(&v1));
    engine.install_deployment(&[change(v1, false, 0)]);
    assert!(!engine.state().suspended_process_definitions.contains(&v1));
    // The owner's next transition continues from revision 0 -> 1.
    assert_eq!(set(&mut engine, v1, true), vec![change(v1, true, 1)]);
    engine.install_deployment(&[change(v1, false, 0)]);
    assert!(engine.state().suspended_process_definitions.contains(&v1));
}

/// The owner-side deployment seed of every version's suspension state
/// (#2186 audit): what a freshly seeded replica receives.
fn seed(engine: &Engine) -> Vec<Event> {
    engine.state().definition_suspension_seed()
}

/// Projects a replica's suspension state for comparison.
fn suspension_state(engine: &Engine) -> (std::collections::BTreeSet<Key>, BTreeMap<Key, u64>) {
    (
        engine.state().suspended_process_definitions.clone(),
        engine
            .state()
            .process_definition_suspension_revisions
            .clone(),
    )
}

/// #2186 audit finding: a version suspended by a pre-revision (`revision: 0`)
/// record is suspended at revision 0. The seed used to skip every revision-0
/// version, so a replica seeded from that owner silently lost the suspension
/// and admitted new instances the owner rejects.
#[test]
fn seed_carries_a_legacy_unrevisioned_suspension() {
    let mut owner = Engine::new();
    let (v1, _) = deploy_two_versions(&mut owner);
    owner.install_deployment(&[change(v1, true, 0)]);
    assert!(owner.state().suspended_process_definitions.contains(&v1));

    let mut replica = Engine::new();
    deploy_two_versions(&mut replica);
    replica.install_deployment(&seed(&owner));
    assert_eq!(suspension_state(&replica), suspension_state(&owner));
    assert!(matches!(
        create_by_key(&mut replica, v1),
        Err(EngineError::ProcessDefinitionSuspended { .. })
    ));
}

/// Replica-identical (#2186): for EVERY owner command sequence of up to four
/// suspend/resume requests over two versions, every way a replica can come
/// to know that history reaches the owner's exact suspension state:
/// in-order replay, reversed delivery, a duplicated journal, a snapshot
/// (round-tripped) taken at every cut followed by the tail, and a stale
/// replica at every cut receiving the owner's deployment seed. Nothing is
/// lost (a suspension survives every path) and nothing diverges.
#[cfg(feature = "serde")]
#[test]
fn suspension_state_is_replica_identical_across_every_delivery_path() {
    let mut base = Engine::new();
    let (v1, v2) = deploy_two_versions(&mut base);
    let versions = [v1, v2];
    let ops: Vec<(usize, bool)> = (0..2).flat_map(|v| [(v, true), (v, false)]).collect();
    let mut sequences: Vec<Vec<(usize, bool)>> = vec![Vec::new()];
    let mut frontier = sequences.clone();
    for _ in 0..4 {
        let mut next = Vec::new();
        for seq in &frontier {
            for op in &ops {
                let mut s = seq.clone();
                s.push(*op);
                next.push(s);
            }
        }
        sequences.extend(next.iter().cloned());
        frontier = next;
    }
    assert_eq!(sequences.len(), 1 + 4 + 16 + 64 + 256);
    let fresh = || Engine::from_snapshot(base.snapshot());

    for seq in &sequences {
        let mut owner = fresh();
        let mut journal: Vec<Event> = Vec::new();
        for (v, suspend) in seq {
            journal.extend(set(&mut owner, versions[*v], *suspend));
        }
        let want = suspension_state(&owner);
        let check = |name: &str, replica: &Engine| {
            assert_eq!(suspension_state(replica), want, "{name}: {seq:?}");
        };

        let mut in_order = fresh();
        in_order.install_deployment(&journal);
        check("in-order", &in_order);

        let mut reversed = fresh();
        let rev: Vec<Event> = journal.iter().rev().cloned().collect();
        reversed.install_deployment(&rev);
        check("reversed", &reversed);

        let mut duplicated = fresh();
        duplicated.install_deployment(&journal);
        duplicated.install_deployment(&journal);
        check("duplicated", &duplicated);

        for cut in 0..=journal.len() {
            let mut prefix = fresh();
            prefix.install_deployment(&journal[..cut]);
            // Through the persisted (JSON) snapshot form, not just a clone.
            let persisted = serde_json::to_string(&prefix.snapshot()).unwrap();
            let mut restored = Engine::from_snapshot(serde_json::from_str(&persisted).unwrap());
            restored.install_deployment(&journal[cut..]);
            check("snapshot+tail", &restored);
            // Overlapping replay of the whole journal is harmless.
            restored.install_deployment(&journal);
            check("snapshot+overlap", &restored);

            // Capture the prefix's seed BEFORE it learns the owner's state,
            // so it is genuinely stale.
            let stale = seed(&prefix);
            prefix.install_deployment(&seed(&owner));
            check("stale+seed", &prefix);
            // A stale seed never undoes the owner's newer state.
            let mut seeded = fresh();
            seeded.install_deployment(&seed(&owner));
            seeded.install_deployment(&stale);
            check("seed+stale seed", &seeded);
        }
    }
}

/// #2182: the reverse direction of
/// [`snapshot_seed_and_replay_never_undo_a_newer_suspension`] — a delayed
/// `suspended: true` seed captured before a newer resumption never
/// re-suspends the definition, whichever order the records arrive in.
#[test]
fn delayed_suspended_seed_never_undoes_a_newer_resumption() {
    let mut owner = Engine::new();
    let (v1, _v2) = deploy_two_versions(&mut owner);
    assert_eq!(set(&mut owner, v1, true), vec![change(v1, true, 1)]);
    // Seed captured while suspended (revision 1), delivered late.
    let stale_seed = seed(&owner);
    assert_eq!(stale_seed, vec![change(v1, true, 1)]);
    let resumed = set(&mut owner, v1, false);
    assert_eq!(resumed, vec![change(v1, false, 2)]);

    for (name, order) in [
        (
            "resume then stale seed",
            [resumed.clone(), stale_seed.clone()],
        ),
        (
            "stale seed then resume",
            [stale_seed.clone(), resumed.clone()],
        ),
    ] {
        let mut replica = Engine::new();
        deploy_two_versions(&mut replica);
        for batch in &order {
            replica.install_deployment(batch);
        }
        assert_eq!(
            suspension_state(&replica),
            suspension_state(&owner),
            "{name}"
        );
        assert!(
            !replica.state().suspended_process_definitions.contains(&v1),
            "{name}: stale seed re-suspended a resumed definition"
        );
    }
}
