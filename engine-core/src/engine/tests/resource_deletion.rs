//! Resource deletion (#1954, Camunda 8.8 `POST /resources/{resourceKey}/deletion`).
use super::*;
use crate::engine::resource_deletion::DeletedResourceKind;

fn orders(job_type: &str) -> ProcessDefinition {
    ProcessBuilder::new("orders")
        .start_event("start")
        .service_task("work", job_type)
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap()
}

fn deploy(engine: &mut Engine, def: ProcessDefinition) -> Key {
    engine
        .apply_command(Command::DeployProcess(def))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .unwrap()
}

fn delete(engine: &mut Engine, key: Key) -> Result<Vec<Event>, EngineError> {
    delete_attempt(engine, key, 0)
}

fn delete_attempt(engine: &mut Engine, key: Key, attempt: u64) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::DeleteResource {
        resource_key: key,
        distributed: None,
        attempt,
        delete_history: false,
        drain: true,
    })
}

fn create(engine: &mut Engine, key: Option<Key>) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::CreateInstance {
        process_id: if key.is_some() {
            String::new()
        } else {
            "orders".to_string()
        },
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: key,
        version: None,
    })
}

fn instance_key(events: &[Event]) -> Key {
    events
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .unwrap()
}

#[test]
fn unknown_key_is_rejected_as_not_found() {
    let mut engine = Engine::new();
    deploy(&mut engine, orders("a"));
    let err = delete(&mut engine, 999_999).unwrap_err();
    assert_eq!(
        err,
        EngineError::ResourceNotFound {
            resource_key: 999_999
        }
    );
    assert_eq!(err.problem_kind(), crate::problem::ProblemKind::NotFound);
}

#[test]
fn deleting_the_latest_version_re_points_latest_at_the_previous_one() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let v2 = deploy(&mut engine, orders("b"));
    let events = delete(&mut engine, v2).unwrap();
    assert_eq!(
        events,
        vec![Event::ResourceDeleted {
            resource_key: v2,
            kind: DeletedResourceKind::Process,
            delete_history: false,
        }]
    );
    assert!(engine.state().process_by_key(v2).is_none());
    assert_eq!(engine.state().processes["orders"].key, v1);
    // A by-id create resolves the remaining version; a by-key create of the
    // deleted one is rejected.
    let created = create(&mut engine, None).unwrap();
    assert!(created.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == v1
    )));
    assert!(create(&mut engine, Some(v2)).is_err());
    // A second deletion of the same key is a clean not-found.
    assert_eq!(
        delete(&mut engine, v2).unwrap_err(),
        EngineError::ResourceNotFound { resource_key: v2 }
    );
}

/// #3209 (Camunda 8.10): live instances no longer reject the deletion
/// (formerly 409); the definition drains instead. It refuses new instances
/// at once, keeps running the live ones (suspended included), and is removed
/// in the batch that ends the last of them.
#[test]
fn live_instances_drain_the_deletion_until_they_end() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let pi = instance_key(&create(&mut engine, Some(v1)).unwrap());
    engine
        .apply_command(Command::SuspendInstance { instance_key: pi })
        .unwrap();
    assert_eq!(
        delete(&mut engine, v1).unwrap(),
        vec![Event::ResourceDeletionDraining {
            partition: 0,
            resource_key: v1,
            kind: DeletedResourceKind::Process,
            delete_history: false,
        }]
    );
    assert!(engine.state().process_by_key(v1).is_some());
    assert_eq!(
        create(&mut engine, Some(v1)).unwrap_err(),
        EngineError::ResourceDeletionDraining { resource_key: v1 }
    );
    // A second deletion is not decided twice.
    assert_eq!(
        delete(&mut engine, v1).unwrap_err(),
        EngineError::ResourceDeletionDraining { resource_key: v1 }
    );
    engine
        .apply_command(Command::ResumeInstance { instance_key: pi })
        .unwrap();
    let ended = engine
        .apply_command(Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        })
        .unwrap();
    assert_eq!(
        ended.last(),
        Some(&Event::ResourceDeleted {
            resource_key: v1,
            kind: DeletedResourceKind::Process,
            delete_history: false,
        })
    );
    assert!(!engine.state().processes.contains_key("orders"));
    assert!(engine.state().draining_resource_deletions.is_empty());
    assert!(create(&mut engine, None).is_err());
    // A finalize after the fact is an idempotent no-op.
    assert!(engine
        .apply_command(Command::FinalizeResourceDeletion { resource_key: v1 })
        .unwrap()
        .is_empty());
}

/// #3209: a host that spills instances out of memory finalizes through the
/// live-gated `FinalizeResourceDeletion` instead of inline: it emits nothing
/// while an instance is live and the tombstone once none is.
#[test]
fn finalize_command_completes_a_drained_deletion_only_when_nothing_is_live() {
    let mut engine = Engine::new();
    engine.set_inline_drain_finalize(false);
    let v1 = deploy(&mut engine, orders("a"));
    let pi = instance_key(&create(&mut engine, Some(v1)).unwrap());
    delete(&mut engine, v1).unwrap();
    let finalize = Command::FinalizeResourceDeletion { resource_key: v1 };
    assert_eq!(finalize.live_instance_gate(), Some(v1));
    assert_eq!(engine.consulted_live_instance_gate(&finalize), Some(v1));
    assert!(engine.apply_command(finalize.clone()).unwrap().is_empty());
    engine
        .apply_command(Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        })
        .unwrap();
    // Not inline: still draining until the host proposes the finalize.
    assert!(engine.state().process_by_key(v1).is_some());
    assert_eq!(engine.draining_resource_deletions(), vec![v1]);
    assert_eq!(
        engine.apply_command(finalize.clone()).unwrap(),
        vec![Event::ResourceDeleted {
            resource_key: v1,
            kind: DeletedResourceKind::Process,
            delete_history: false,
        }]
    );
    assert!(engine.state().process_by_key(v1).is_none());
    // Tombstoned: consults no witness and emits nothing.
    assert_eq!(engine.consulted_live_instance_gate(&finalize), None);
    assert!(engine.apply_command(finalize).unwrap().is_empty());
}

/// #3209 review: an unstamped (legacy) fence or begin pages in a cold
/// witness only when its decision could reject on the live count; a
/// released (stale) fence, a stamped one, or a begin of an unknown key
/// consults none, so an unreadable witness cannot reject a no-op.
#[test]
fn legacy_fence_and_begin_consult_the_live_count_only_when_they_could_reject() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let fence = |attempt, release, drain| Command::FenceResourceDeletion {
        resource_key: v1,
        release,
        attempt,
        drain,
    };
    let begin = |drain| Command::BeginResourceDeletion {
        resource_key: v1,
        drain,
    };
    assert_eq!(
        engine.consulted_live_instance_gate(&fence(1, false, false)),
        Some(v1)
    );
    assert_eq!(
        engine.consulted_live_instance_gate(&fence(1, false, true)),
        None
    );
    assert_eq!(engine.consulted_live_instance_gate(&begin(false)), Some(v1));
    assert_eq!(engine.consulted_live_instance_gate(&begin(true)), None);
    // Release attempt 1: its fence copy is now stale and reads nothing.
    engine.apply_command(fence(1, true, false)).unwrap();
    assert_eq!(
        engine.consulted_live_instance_gate(&fence(1, false, false)),
        None
    );
    // An unknown key's begin is rejected before any count is read.
    let unknown = Command::BeginResourceDeletion {
        resource_key: v1 + 1_000_000,
        drain: false,
    };
    assert_eq!(engine.consulted_live_instance_gate(&unknown), None);
}

#[test]
fn start_subscriptions_and_timers_of_the_deleted_version_are_retracted() {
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
    assert!(!engine.state().message_start_subscriptions.is_empty());
    assert!(!engine.state().start_timers.is_empty());
    delete(&mut engine, key).unwrap();
    assert!(engine.state().message_start_subscriptions.is_empty());
    assert!(engine.state().start_timers.is_empty());
    // Neither start path creates an instance any more.
    engine.correlate_message("kick", "", BTreeMap::new(), 2_000);
    engine.trigger_timers(100_000);
    assert_eq!(engine.state().instances.len(), 0);
}

#[test]
fn tombstone_keeps_an_out_of_order_deploy_copy_from_resurrecting_the_version() {
    let mut engine = Engine::new();
    let deploy_events = engine
        .apply_command(Command::DeployProcess(orders("a")))
        .unwrap();
    let key = engine.state().processes["orders"].key;
    let deleted = delete(&mut engine, key).unwrap();
    // A replica that installs the durable deploy copy after the deletion
    // (or a re-seed) must not bring the version back.
    engine.install_deployment_if_newer(&deploy_events);
    assert!(engine.state().process_by_key(key).is_none());
    // A seeded replica that already holds the version drops it.
    let mut replica = Engine::new();
    replica.install_deployment(&deploy_events);
    assert!(replica.state().process_by_key(key).is_some());
    replica.install_deployment(&engine.state().resource_deletion_seed());
    assert!(replica.state().process_by_key(key).is_none());
    assert_eq!(engine.state().resource_deletion_seed(), deleted);
    // Replay of the log converges on the same state.
    let replayed = Engine::replay(deploy_events.iter().chain(deleted.iter()).cloned());
    assert_eq!(replayed.state().processes, engine.state().processes);
    assert_eq!(
        replayed.state().deleted_resources,
        engine.state().deleted_resources
    );
}

#[test]
fn deletion_never_advances_the_key_allocator() {
    let mut engine = Engine::new();
    let key = deploy(&mut engine, orders("a"));
    let deleted = Event::ResourceDeleted {
        resource_key: key + 1_000,
        kind: DeletedResourceKind::Form,
        delete_history: false,
    };
    assert!(deleted.is_non_minting_deletion());
    assert!(deleted.is_deployment());
    let mut next = 0;
    deleted.advance_allocator(0, &mut next);
    assert_eq!(next, 0);
}

#[test]
fn deleting_forms_resources_and_drgs_re_points_latest() {
    let mut engine = Engine::new();
    let form = |schema: &str| crate::command::FormResource {
        id: "f".to_string(),
        resource_name: "f.form".to_string(),
        schema: schema.to_string(),
        version_tag: None,
    };
    engine
        .apply_command(Command::DeployForms(vec![form(r#"{"id":"f","a":1}"#)]))
        .unwrap();
    let f1 = engine.state().forms["f"].key;
    engine
        .apply_command(Command::DeployForms(vec![form(r#"{"id":"f","a":2}"#)]))
        .unwrap();
    let f2 = engine.state().forms["f"].key;
    assert_eq!(
        delete(&mut engine, f2).unwrap(),
        vec![Event::ResourceDeleted {
            resource_key: f2,
            kind: DeletedResourceKind::Form,
            delete_history: false,
        }]
    );
    assert_eq!(engine.state().forms["f"].key, f1);
    delete(&mut engine, f1).unwrap();
    assert!(engine.state().forms.is_empty() && engine.state().form_versions.is_empty());

    let resource = |content: &str| crate::command::GenericResource {
        resource_id: "p.md".to_string(),
        resource_name: "p.md".to_string(),
        content: content.to_string(),
        version_tag: None,
    };
    engine
        .apply_command(Command::DeployGenericResources(vec![resource("# v1")]))
        .unwrap();
    let r1 = engine.state().resources["p.md"].key;
    delete(&mut engine, r1).unwrap();
    assert!(engine.state().resources.is_empty());

    engine
        .apply_command(Command::DeployDecisionRequirements(vec![greeting_dmn()]))
        .unwrap();
    let drg = engine.state().decision_requirements["drg"].key;
    let decision = engine.state().decisions["greeting"].key;
    // A decision key is not a deletable resource (the DRG is).
    assert_eq!(
        delete(&mut engine, decision).unwrap_err(),
        EngineError::ResourceNotFound {
            resource_key: decision
        }
    );
    assert_eq!(
        delete(&mut engine, drg).unwrap(),
        vec![Event::ResourceDeleted {
            resource_key: drg,
            kind: DeletedResourceKind::DecisionRequirements,
            delete_history: false,
        }]
    );
    assert!(engine.state().decision_requirements.is_empty());
    assert!(engine.state().decisions.is_empty());
    assert!(engine.state().decision_versions.is_empty());
}

/// #1954: the per-partition copy a deciding node proposes through every
/// other partition's Raft log. It applies the tombstone at its own log
/// position (a `CreateInstance` ordered before it still finds the definition),
/// then is an idempotent no-op on retry, and a create ordered after it is
/// deterministically rejected on every replica.
#[test]
fn distributed_copy_applies_in_log_order_and_is_idempotent() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let copy = || Command::DeleteResource {
        resource_key: v1,
        distributed: Some(DeletedResourceKind::Process),
        attempt: 0,
        delete_history: false,
        drain: true,
    };
    assert_eq!(
        engine.apply_command(copy()).unwrap(),
        vec![Event::ResourceDeleted {
            resource_key: v1,
            kind: DeletedResourceKind::Process,
            delete_history: false,
        }]
    );
    assert!(engine.state().process_by_key(v1).is_none());
    // A retry finds the tombstone and emits nothing.
    assert_eq!(engine.apply_command(copy()).unwrap(), Vec::<Event>::new());
    // Ordered after the copy: rejected, identically on every replica.
    assert!(create(&mut engine, Some(v1)).is_err());
    // #3209: a copy reaching a partition with a live instance drains it
    // there; a re-delivery while draining is refused (so the deployment
    // partition keeps the copy owed) and the copy acks once finalized.
    let v2 = deploy(&mut engine, orders("b"));
    let pi = instance_key(&create(&mut engine, Some(v2)).unwrap());
    let copy2 = || Command::DeleteResource {
        resource_key: v2,
        distributed: Some(DeletedResourceKind::Process),
        attempt: 0,
        delete_history: false,
        drain: true,
    };
    assert!(matches!(
        engine.apply_command(copy2()).unwrap().as_slice(),
        [Event::ResourceDeletionDraining { resource_key, .. }] if *resource_key == v2
    ));
    assert_eq!(
        engine.apply_command(copy2()).unwrap_err(),
        EngineError::ResourceDeletionDraining { resource_key: v2 }
    );
    engine
        .apply_command(Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        })
        .unwrap();
    assert!(engine.state().process_by_key(v2).is_none());
    assert_eq!(engine.apply_command(copy2()).unwrap(), Vec::<Event>::new());
    // A copy of a resource this partition never held still records the
    // tombstone, so an out-of-order deploy copy cannot resurrect it.
    let copy_form = Command::DeleteResource {
        resource_key: 777,
        distributed: Some(DeletedResourceKind::Form),
        attempt: 0,
        delete_history: false,
        drain: true,
    };
    assert_eq!(engine.apply_command(copy_form).unwrap().len(), 1);
    assert!(engine.state().deleted_resources.contains_key(&777));
}

/// Deploys one of each deletable kind (a process, a DRG with its decision, a
/// form, a generic resource) and returns the deploy events plus the keys.
fn deploy_every_kind(engine: &mut Engine) -> (Vec<Event>, Vec<(Key, DeletedResourceKind)>) {
    let mut events = engine
        .apply_command(Command::DeployProcess(orders("a")))
        .unwrap();
    events.extend(
        engine
            .apply_command(Command::DeployDecisionRequirements(vec![greeting_dmn()]))
            .unwrap(),
    );
    events.extend(
        engine
            .apply_command(Command::DeployForms(vec![crate::command::FormResource {
                id: "f".to_string(),
                resource_name: "f.form".to_string(),
                schema: r#"{"id":"f"}"#.to_string(),
                version_tag: None,
            }]))
            .unwrap(),
    );
    events.extend(
        engine
            .apply_command(Command::DeployGenericResources(vec![
                crate::command::GenericResource {
                    resource_id: "p.md".to_string(),
                    resource_name: "p.md".to_string(),
                    content: "# v1".to_string(),
                    version_tag: None,
                },
            ]))
            .unwrap(),
    );
    let s = engine.state();
    let keys = vec![
        (s.processes["orders"].key, DeletedResourceKind::Process),
        (
            s.decision_requirements["drg"].key,
            DeletedResourceKind::DecisionRequirements,
        ),
        (s.forms["f"].key, DeletedResourceKind::Form),
        (s.resources["p.md"].key, DeletedResourceKind::Resource),
    ];
    (events, keys)
}

/// #1954 review: the deletion archive must not depend on whether a replica
/// received a resource's deployment before or after its deletion copy, for
/// every resource kind — otherwise replicas persist different archives and
/// hand out different historical deployment seeds.
#[test]
fn deletion_archive_is_independent_of_deploy_and_delete_delivery_order() {
    let mut source = Engine::new();
    let (deploy_events, keys) = deploy_every_kind(&mut source);
    let deletions: Vec<Event> = keys
        .iter()
        .map(|(resource_key, kind)| Event::ResourceDeleted {
            resource_key: *resource_key,
            kind: *kind,
            delete_history: false,
        })
        .collect();

    // Deploy first, then delete.
    let mut deploy_first = Engine::new();
    deploy_first.install_deployment_if_newer(&deploy_events);
    for event in &deletions {
        crate::state::apply(&mut deploy_first.state, event);
    }
    // Delete first, then the (out-of-order) deployment.
    let mut delete_first = Engine::new();
    for event in &deletions {
        crate::state::apply(&mut delete_first.state, event);
    }
    delete_first.install_deployment_if_newer(&deploy_events);

    let archive = &deploy_first.state().deleted_resource_archive;
    assert_eq!(archive.processes.len(), 1);
    assert_eq!(archive.drgs.len(), 1);
    assert_eq!(archive.decisions.len(), 1);
    assert_eq!(archive.forms.len(), 1);
    assert_eq!(archive.resources.len(), 1);
    assert_eq!(&delete_first.state().deleted_resource_archive, archive);
    // Neither order makes a deleted version resolvable.
    for engine in [&deploy_first, &delete_first] {
        let s = engine.state();
        assert!(s.processes.is_empty() && s.process_versions.is_empty());
        assert!(s.decision_requirements.is_empty() && s.decisions.is_empty());
        assert!(s.decision_versions.is_empty());
        assert!(s.forms.is_empty() && s.form_versions.is_empty());
        assert!(s.resources.is_empty() && s.resource_versions.is_empty());
    }
}

/// #1954 review: a deleted version number is never reused. Deploy v1/v2,
/// delete v2, redeploy → v3 (not v2); delete every version, redeploy → v4
/// (not v1) — for processes, DRGs, decisions, forms and generic resources.
#[test]
fn deleted_version_numbers_are_never_reused_on_redeploy() {
    let mut engine = Engine::new();
    let versions = |engine: &Engine| {
        let s = engine.state();
        [
            s.processes["orders"].version,
            s.decision_requirements["drg"].version,
            s.decisions["greeting"].version,
            s.forms["f"].version,
            s.resources["p.md"].version,
        ]
    };
    // Each deployment differs from the last so it is never a duplicate.
    let deploy_round = |engine: &mut Engine, n: u32| {
        engine
            .apply_command(Command::DeployProcess(orders(&format!("t{n}"))))
            .unwrap();
        let mut drg = greeting_dmn();
        drg.name = format!("drg {n}");
        engine
            .apply_command(Command::DeployDecisionRequirements(vec![drg]))
            .unwrap();
        engine
            .apply_command(Command::DeployForms(vec![crate::command::FormResource {
                id: "f".to_string(),
                resource_name: "f.form".to_string(),
                schema: format!(r#"{{"id":"f","n":{n}}}"#),
                version_tag: None,
            }]))
            .unwrap();
        engine
            .apply_command(Command::DeployGenericResources(vec![
                crate::command::GenericResource {
                    resource_id: "p.md".to_string(),
                    resource_name: "p.md".to_string(),
                    content: format!("# v{n}"),
                    version_tag: None,
                },
            ]))
            .unwrap();
    };
    let latest_keys = |engine: &Engine| {
        let s = engine.state();
        [
            s.processes["orders"].key,
            s.decision_requirements["drg"].key,
            s.forms["f"].key,
            s.resources["p.md"].key,
        ]
    };
    deploy_round(&mut engine, 1);
    let first = latest_keys(&engine);
    deploy_round(&mut engine, 2);
    assert_eq!(versions(&engine), [2; 5]);
    for key in latest_keys(&engine) {
        delete(&mut engine, key).unwrap();
    }
    assert_eq!(versions(&engine), [1; 5]);
    deploy_round(&mut engine, 3);
    assert_eq!(versions(&engine), [3; 5], "v2 must not be reused");
    for key in latest_keys(&engine).into_iter().chain(first) {
        delete(&mut engine, key).unwrap();
    }
    assert!(engine.state().processes.is_empty());
    deploy_round(&mut engine, 4);
    assert_eq!(versions(&engine), [4; 5], "v1 must not be reused");
}

/// #1954 review: a legacy instance from a pre-pinning snapshot
/// (`process_definition_key == 0`) resolves its definition by process id, so
/// its exact version is unknown. It must hold the deletion of any version of
/// its process id open (fail closed; #3209: it drains, no longer rejects),
/// never be skipped by a key comparison.
#[test]
fn legacy_unpinned_instances_drain_deleting_their_process_versions() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let v2 = deploy(&mut engine, orders("b"));
    let other = deploy(
        &mut engine,
        ProcessBuilder::new("other")
            .start_event("start")
            .end_event("end")
            .connect("start", "end")
            .build()
            .unwrap(),
    );
    let pi = instance_key(&create(&mut engine, Some(v2)).unwrap());
    // Simulate the pre-pinning snapshot shape.
    engine
        .state
        .instances
        .get_mut(&pi)
        .unwrap()
        .process_definition_key = 0;
    for key in [v2, v1] {
        assert!(matches!(
            delete(&mut engine, key).unwrap().as_slice(),
            [Event::ResourceDeletionDraining { resource_key, .. }] if *resource_key == key
        ));
    }
    // A different process id is unaffected (its definition has no live
    // instance, and the legacy one never runs it).
    assert!(matches!(
        delete(&mut engine, other).unwrap().as_slice(),
        [Event::ResourceDeleted { .. }]
    ));
    engine
        .apply_command(Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        })
        .unwrap();
    assert!(engine.state().processes.is_empty());
}

/// #1954 review: a suspension transition for a deleted version, delivered or
/// replayed after its deletion, must not re-create suspension state for it —
/// otherwise replicas that saw the two records in different orders diverge.
#[test]
fn suspension_after_deletion_is_ignored_in_every_delivery_order() {
    let mut source = Engine::new();
    let key = deploy(&mut source, orders("a"));
    let suspend = Event::ProcessDefinitionSuspensionChanged {
        process_definition_key: key,
        suspended: true,
        revision: 1,
    };
    let deleted = Event::ResourceDeleted {
        resource_key: key,
        kind: DeletedResourceKind::Process,
        delete_history: false,
    };
    let mut suspend_first = Engine::new();
    crate::state::apply(&mut suspend_first.state, &suspend);
    crate::state::apply(&mut suspend_first.state, &deleted);
    let mut delete_first = Engine::new();
    crate::state::apply(&mut delete_first.state, &deleted);
    crate::state::apply(&mut delete_first.state, &suspend);
    for engine in [&suspend_first, &delete_first] {
        assert!(engine.state().suspended_process_definitions.is_empty());
        assert!(engine
            .state()
            .process_definition_suspension_revisions
            .is_empty());
    }
}

/// #1954 review: a message start deferred against a version that is then
/// deleted must be dropped, never released onto the latest remaining
/// version of the same process id.
#[test]
fn deferred_message_start_pinned_to_a_deleted_version_is_dropped() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let v2 = deploy(&mut engine, orders("b"));
    let pid = "orders".to_string();
    let ck = "c".to_string();
    for (message_key, pinned) in [(900, v2), (901, v2)] {
        crate::state::apply(
            &mut engine.state,
            &Event::MessageStartDeferred {
                partition: engine.partition_id,
                process_id: pid.clone(),
                correlation_key: ck.clone(),
                message_key,
                message_name: "m".into(),
                start_element_id: "start".into(),
                process_definition_key: pinned,
                variables: Default::default(),
                business_id: None,
                deadline: u64::MAX,
            },
        );
    }
    crate::state::apply(
        &mut engine.state,
        &Event::ResourceDeleted {
            resource_key: v2,
            kind: DeletedResourceKind::Process,
            delete_history: false,
        },
    );
    let mut log = Vec::new();
    let mut queue = VecDeque::new();
    engine.start_next_deferred_message_start(&mut log, &mut queue, pid, ck);
    assert!(
        !log.iter().any(|e| matches!(
            e,
            Event::ProcessInstanceCreated { .. }
                | Event::StartInstanceDispatched { .. }
                | Event::MessageStartLockAcquired { .. }
        )),
        "released a start pinned to deleted v2 (latest is now v1 = {v1}): {log:?}"
    );
    assert_eq!(
        log.iter()
            .filter(|e| matches!(e, Event::MessageStartDeferredRemoved { .. }))
            .count(),
        2
    );
}

/// A message start dispatched BEFORE its pinned version was deleted, and
/// delivered after the receiving partition committed the deletion, mints no
/// instance: it never falls back to the latest surviving version. The delivery
/// is still recorded (dedup) and the start's lock is released.
#[test]
fn dispatched_message_start_delivered_after_deletion_starts_nothing() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let v2 = deploy(&mut engine, orders("b"));
    delete(&mut engine, v2).unwrap();
    let dispatch = Command::DispatchStartInstance {
        process_id: "orders".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        message_start: Some(crate::MessageStartCorrelation {
            message_key: 900,
            process_definition_key: v2,
            message_name: "m".into(),
            correlation_key: "c".into(),
            lock_partition: Some(engine.partition_id),
        }),
        delivery_key: 78,
        source_definition_key: 0,
        ack_protocol: false,
    };
    let events = engine.apply_command(dispatch.clone()).unwrap();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })),
        "start pinned to deleted v2 fell back to v1 = {v1}: {events:?}"
    );
    assert!(events.iter().any(|e| matches!(
        e,
        Event::RoutedDeliveryRecorded {
            delivery_key: 78,
            ..
        }
    )));
    assert!(engine.apply_command(dispatch).unwrap().is_empty());
}

/// A plain dispatched start whose process has no surviving definition (its
/// only version was deleted, so a tombstone proves it final) mints no
/// definition-less instance, and the delivery is recorded.
#[test]
fn dispatched_start_with_no_surviving_definition_starts_nothing() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    delete(&mut engine, v1).unwrap();
    let events = engine
        .apply_command(Command::DispatchStartInstance {
            process_id: "orders".into(),
            start_element_id: "start".into(),
            variables: Default::default(),
            tags: Vec::new(),
            business_id: None,
            message_start: None,
            delivery_key: 79,
            source_definition_key: v1,
            ack_protocol: false,
        })
        .unwrap();
    assert!(!events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::RoutedDeliveryRecorded {
            delivery_key: 79,
            ..
        }
    )));
}

/// A dispatched start for a process this partition has never installed (no
/// surviving definition, no tombstone) is not final — the deployment may not
/// have reached it yet. It is rejected retryably (`DefinitionNotYetInstalled`,
/// 503, not environmental), records no delivery and mints nothing; once the
/// deployment lands, the re-delivery starts the instance (#1954).
#[test]
fn dispatched_start_before_definition_installed_is_retryable_not_lost() {
    let mut engine = Engine::new();
    let dispatch = Command::DispatchStartInstance {
        process_id: "orders".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        message_start: None,
        delivery_key: 81,
        source_definition_key: 4242,
        ack_protocol: false,
    };
    let err = engine.apply_command(dispatch.clone()).unwrap_err();
    assert!(
        matches!(&err, EngineError::DefinitionNotYetInstalled { process_id } if process_id == "orders"),
        "{err:?}"
    );
    let p = err.problem();
    assert_eq!(p.status, 503);
    assert!(p.retryable);
    assert!(!err.is_environmental());
    deploy(&mut engine, orders("a"));
    let events = engine.apply_command(dispatch).unwrap();
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::RoutedDeliveryRecorded {
            delivery_key: 81,
            ..
        }
    )));
}

/// A TIMER start dispatched from v2 (no message-start metadata, so nothing is
/// pinned) and delivered after this partition committed v2's deletion mints
/// nothing — it never starts the surviving v1 with v2's start element (#1954,
/// r4780324317). The originating definition rides the dispatch independently.
#[test]
fn dispatched_timer_start_delivered_after_deletion_starts_nothing() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let v2 = deploy(&mut engine, orders("b"));
    delete(&mut engine, v2).unwrap();
    let events = engine
        .apply_command(Command::DispatchStartInstance {
            process_id: "orders".into(),
            start_element_id: "start".into(),
            variables: Default::default(),
            tags: Vec::new(),
            business_id: None,
            message_start: None,
            delivery_key: 80,
            source_definition_key: v2,
            ack_protocol: false,
        })
        .unwrap();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })),
        "timer start of deleted v2 ran surviving v1 = {v1}: {events:?}"
    );
    assert!(events.iter().any(|e| matches!(
        e,
        Event::RoutedDeliveryRecorded {
            delivery_key: 80,
            ..
        }
    )));
}

/// The dispatching side carries the timer's definition key on the routed
/// `StartInstanceDispatched`, so the receiver can perform the check above.
#[test]
fn timer_start_dispatch_carries_its_definition_key() {
    let def = ProcessBuilder::new("ticks")
        .timer_start_event_cycle("t", 5_000)
        .end_event("e")
        .connect("t", "e")
        .build()
        .unwrap();
    let mut engine = Engine::with_partition(0);
    engine.set_num_partitions(2);
    engine
        .apply_command_at(Command::DeployProcess(def), 1_000)
        .unwrap();
    let key = engine.state().processes["ticks"].key;
    let mut found = Vec::new();
    for t in [6_000, 11_000, 16_000] {
        for e in engine.trigger_timers(t) {
            if let Event::StartInstanceDispatched {
                source_definition_key,
                ..
            } = e
            {
                found.push(source_definition_key);
            }
        }
    }
    assert!(!found.is_empty(), "no timer start was dispatched remotely");
    assert!(found.iter().all(|k| *k == key), "{found:?} != {key}");
}

/// A dispatch that pins no definition key (a pre-#1954 record decodes
/// `source_definition_key = 0`; a plain start pins no message-start key)
/// whose process's only version was deleted is final: suppressed with its
/// delivery recorded, not rejected retryably forever.
#[test]
fn key_less_dispatched_start_after_only_version_deleted_is_suppressed() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    delete(&mut engine, v1).unwrap();
    let events = engine
        .apply_command(Command::DispatchStartInstance {
            process_id: "orders".into(),
            start_element_id: "start".into(),
            variables: Default::default(),
            tags: Vec::new(),
            business_id: None,
            message_start: None,
            delivery_key: 82,
            source_definition_key: 0,
            ack_protocol: false,
        })
        .unwrap();
    assert!(!events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::RoutedDeliveryRecorded {
            delivery_key: 82,
            ..
        }
    )));
}

/// Deleting v2 must not suppress key-less starts while v1 survives, nor after
/// a redeploy (r4781698695): the process-id fallback applies only when no
/// version survives.
#[test]
fn key_less_dispatched_start_runs_surviving_or_redeployed_version() {
    let mut engine = Engine::new();
    let _v1 = deploy(&mut engine, orders("a"));
    let v2 = deploy(&mut engine, orders("b"));
    delete(&mut engine, v2).unwrap();
    let dispatch = |dk: Key| Command::DispatchStartInstance {
        process_id: "orders".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        message_start: None,
        delivery_key: dk,
        source_definition_key: 0,
        ack_protocol: false,
    };
    let created = |ev: &[Event]| {
        ev.iter()
            .any(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
    };
    let ev = engine.apply_command(dispatch(90)).unwrap();
    assert!(created(&ev), "surviving v1 start lost: {ev:?}");
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    delete(&mut engine, v1).unwrap();
    deploy(&mut engine, orders("c"));
    let ev = engine.apply_command(dispatch(91)).unwrap();
    assert!(created(&ev), "redeployed start lost: {ev:?}");
}

/// A legacy (pre-#1954) dispatch frame re-serializes byte-identically, so
/// historical chain digests still verify on recovery (r4781698748).
#[cfg(feature = "serde")]
#[test]
fn legacy_dispatch_frame_reserializes_without_source_definition_key() {
    let legacy = serde_json::json!({"StartInstanceDispatched": {
        "process_id": "orders", "start_element_id": "start",
        "variables": {}, "tags": [], "business_id": null,
        "target_partition": 1, "delivery_key": 7}});
    let decoded: Event = serde_json::from_value(legacy.clone()).unwrap();
    let again = serde_json::to_value(&decoded).unwrap();
    assert!(
        !again.to_string().contains("source_definition_key"),
        "{again}"
    );
}

/// A message start pinned to a version this partition has not installed yet
/// must not fall back to an older installed version of the same process id:
/// that would run the wrong version and record the delivery, so the correct
/// re-delivery would be deduplicated away. It is rejected retryably instead,
/// and the re-delivery after the pinned version lands starts it (#1954).
#[test]
fn pinned_message_start_before_pinned_version_installed_does_not_run_older_version() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let pinned = v1 + 1_000_000;
    let dispatch = Command::DispatchStartInstance {
        process_id: "orders".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        message_start: Some(crate::MessageStartCorrelation {
            message_key: 901,
            process_definition_key: pinned,
            message_name: "m".into(),
            correlation_key: "c".into(),
            lock_partition: None,
        }),
        delivery_key: 83,
        source_definition_key: 0,
        ack_protocol: false,
    };
    let err = engine.apply_command(dispatch).unwrap_err();
    assert!(
        matches!(&err, EngineError::DefinitionNotYetInstalled { process_id } if process_id == "orders"),
        "{err:?}"
    );
    assert!(!engine.state.routed_deliveries.contains(83));
}

/// A pre-retention snapshot holds its definitions only in `processes`
/// (`process_versions` empty). A start pinned to such a definition's exact key
/// must still resolve it (`State::process_by_key`'s legacy fallback) rather
/// than be rejected as not-yet-installed on every retry (#1954).
#[test]
fn pinned_message_start_resolves_legacy_snapshot_definition() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    engine.state.process_versions.clear();
    let dispatch = Command::DispatchStartInstance {
        process_id: "orders".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        message_start: Some(crate::MessageStartCorrelation {
            message_key: 902,
            process_definition_key: v1,
            message_name: "m".into(),
            correlation_key: "c".into(),
            lock_partition: None,
        }),
        delivery_key: 84,
        source_definition_key: 0,
        ack_protocol: false,
    };
    let result = engine.apply_command(dispatch);
    assert!(result.is_ok(), "{result:?}");
    assert!(engine.state.routed_deliveries.contains(84));
}

fn fence(engine: &mut Engine, key: Key, release: bool) -> Result<Vec<Event>, EngineError> {
    fence_attempt(engine, key, release, 0)
}

fn fence_attempt(
    engine: &mut Engine,
    key: Key,
    release: bool,
    attempt: u64,
) -> Result<Vec<Event>, EngineError> {
    engine.apply_command(Command::FenceResourceDeletion {
        resource_key: key,
        release,
        attempt,
        drain: true,
    })
}

fn fenced_attempt(events: &[Event]) -> Option<u64> {
    events.iter().find_map(|e| match e {
        Event::ResourceDeletionFenceChanged {
            fenced: true,
            attempt,
            ..
        } => Some(*attempt),
        _ => None,
    })
}

/// #2447: on the deployment partition a deletion runs as an attempt. Begin
/// mints it and fences the partition; its logged abort (an attempt-scoped
/// release) lifts the fence AND refuses the attempt's deciding entry, even
/// if that entry commits after the abort, so a deletion never completes
/// while the other partitions' fences are being released. A new attempt
/// gets a higher number and may then decide.
#[test]
fn aborted_attempt_refuses_its_deciding_entry_and_a_new_attempt_proceeds() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let begin = Command::BeginResourceDeletion {
        resource_key: v1,
        drain: true,
    };
    let first = fenced_attempt(&engine.apply_command(begin.clone()).unwrap()).unwrap();
    assert_eq!(first, 1);
    assert_eq!(
        create(&mut engine, Some(v1)).unwrap_err(),
        EngineError::ResourceDeletionInProgress { resource_key: v1 }
    );

    // The logged abort lifts the fence on this partition ...
    let events = fence_attempt(&mut engine, v1, true, first).unwrap();
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::ResourceDeletionFenceChanged { fenced: false, attempt, .. } if *attempt == first)));
    assert!(engine.state().deletion_fenced_resources.is_empty());
    // ... and the deciding entry ordered after it never deletes.
    assert_eq!(
        delete_attempt(&mut engine, v1, first).unwrap_err(),
        EngineError::ResourceDeletionInProgress { resource_key: v1 }
    );
    assert!(!engine.state().deleted_resources.contains_key(&v1));
    let pi = instance_key(&create(&mut engine, Some(v1)).unwrap());

    // A new attempt proceeds over a live instance (#3209): it drains.
    let second = fenced_attempt(&engine.apply_command(begin.clone()).unwrap()).unwrap();
    assert!(second > first);
    delete_attempt(&mut engine, v1, second).unwrap();
    assert!(!engine.state().deleted_resources.contains_key(&v1));
    // Draining: a further begin opens no new attempt.
    assert_eq!(
        engine.apply_command(begin.clone()).unwrap_err(),
        EngineError::ResourceDeletionDraining { resource_key: v1 }
    );
    engine
        .apply_command(Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        })
        .unwrap();
    assert!(engine.state().deleted_resources.contains_key(&v1));
    // Once deleted, a late begin is a no-op.
    assert!(engine.apply_command(begin).unwrap().is_empty());
}

/// #2447: on every other partition a fence never lapses and is lifted only by
/// the release of its own attempt. A fan-out copy of an attempt delayed past
/// its release (in either order) installs nothing, a stale release never
/// lifts a newer attempt's fence, and no amount of log progress lifts it.
#[test]
fn fence_is_lifted_only_by_its_own_release_and_delayed_copies_are_stale() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));

    // Held across unrelated log progress: there is no local lapse.
    fence_attempt(&mut engine, v1, false, 1).unwrap();
    let other = deploy(&mut engine, orders("b"));
    for _ in 0..3 {
        create(&mut engine, Some(other)).unwrap();
    }
    assert_eq!(
        create(&mut engine, Some(v1)).unwrap_err(),
        EngineError::ResourceDeletionInProgress { resource_key: v1 }
    );

    // A newer attempt supersedes; the older attempt's release cannot lift it.
    fence_attempt(&mut engine, v1, false, 2).unwrap();
    fence_attempt(&mut engine, v1, true, 1).unwrap();
    assert_eq!(engine.state().deletion_fence_held_attempt(v1), Some(2));
    // A delayed copy of the superseded attempt changes nothing.
    assert!(fence_attempt(&mut engine, v1, false, 1).unwrap().is_empty());
    assert_eq!(engine.state().deletion_fence_held_attempt(v1), Some(2));

    // Its own release lifts it; a re-delivered release is a no-op.
    assert!(!fence_attempt(&mut engine, v1, true, 2).unwrap().is_empty());
    assert_eq!(engine.state().deletion_fence_held_attempt(v1), None);
    assert!(fence_attempt(&mut engine, v1, true, 2).unwrap().is_empty());
    // The fence copy delayed past the release installs nothing.
    assert!(fence_attempt(&mut engine, v1, false, 2).unwrap().is_empty());
    create(&mut engine, Some(v1)).unwrap();

    // A release that overtakes its fence copy still records the attempt, so
    // the copy arriving afterwards is stale.
    let v2 = deploy(&mut engine, orders("c"));
    assert!(!fence_attempt(&mut engine, v2, true, 7).unwrap().is_empty());
    assert!(fence_attempt(&mut engine, v2, false, 7).unwrap().is_empty());
    assert!(engine.state().deletion_fenced_resources.is_empty());
}

/// #2447 review: a release of a NEWER attempt raises the released watermark
/// without lifting an older held fence (a fence(2) copy may never arrive).
/// The older attempt's delayed release must still lift its own fence, even
/// though it is below the watermark, or creation stays blocked forever.
#[test]
fn a_release_below_the_watermark_still_lifts_its_own_held_fence() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    fence_attempt(&mut engine, v1, false, 1).unwrap();
    // Release of attempt 2 overtakes its own fence copy: records watermark 2.
    assert!(!fence_attempt(&mut engine, v1, true, 2).unwrap().is_empty());
    assert_eq!(engine.state().deletion_fence_held_attempt(v1), Some(1));
    // The delayed release of attempt 1 lifts attempt 1's fence.
    let events = fence_attempt(&mut engine, v1, true, 1).unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        Event::ResourceDeletionFenceChanged {
            fenced: false,
            attempt: 1,
            ..
        }
    )));
    assert_eq!(engine.state().deletion_fence_held_attempt(v1), None);
    create(&mut engine, Some(v1)).unwrap();
    // Re-delivered, it is a no-op; the watermark did not move backwards.
    assert!(fence_attempt(&mut engine, v1, true, 1).unwrap().is_empty());
    assert_eq!(engine.state().deletion_fence_released_attempt(v1), 2);
    assert!(fence_attempt(&mut engine, v1, false, 2).unwrap().is_empty());
}

/// #2279: the cross-partition start fence is decided at the partition's own
/// log position. A live instance created before it no longer rejects it
/// (#3209: it drains once the deletion is decided); once installed, a
/// `CreateInstance` ordered after it is refused retryably, until the fence
/// is released, while the live instance keeps running.
#[test]
fn fence_ignores_live_instances_and_refuses_creation_until_released() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let pi = instance_key(&create(&mut engine, Some(v1)).unwrap());

    assert!(!engine.resource_deletion_fence_ever_used());
    let events = fence(&mut engine, v1, false).unwrap();
    assert!(engine.state().instances.contains_key(&pi));
    assert!(engine.resource_deletion_fence_ever_used());
    assert!(events.iter().any(|e| matches!(
        e,
        Event::ResourceDeletionFenceChanged { resource_key, fenced: true, .. } if *resource_key == v1
    )));
    // Idempotent: a retried fence emits nothing.
    assert!(fence(&mut engine, v1, false).unwrap().is_empty());

    for key in [Some(v1), None] {
        let err = create(&mut engine, key).unwrap_err();
        assert_eq!(
            err,
            EngineError::ResourceDeletionInProgress { resource_key: v1 }
        );
        let p = err.problem();
        assert_eq!(p.status, 503);
        assert!(p.retryable);
        assert!(!err.is_environmental());
    }

    let events = fence(&mut engine, v1, true).unwrap();
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::ResourceDeletionFenceChanged { fenced: false, .. })));
    assert!(fence(&mut engine, v1, true).unwrap().is_empty());
    // The latch is one-way: a lifted fence keeps it set.
    assert!(engine.resource_deletion_fence_ever_used());
    create(&mut engine, Some(v1)).unwrap();
}

/// #2279: the deletion's per-partition copy completes the fence (the
/// tombstone takes over), and a fence after the tombstone is a no-op.
#[test]
fn deletion_copy_clears_the_fence_and_a_late_fence_is_a_no_op() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    fence(&mut engine, v1, false).unwrap();
    engine
        .apply_command(Command::DeleteResource {
            resource_key: v1,
            distributed: Some(DeletedResourceKind::Process),
            attempt: 0,
            delete_history: false,
            drain: true,
        })
        .unwrap();
    assert!(engine.state().deletion_fenced_resources.is_empty());
    assert!(fence(&mut engine, v1, false).unwrap().is_empty());
    assert!(engine.state().deletion_fenced_resources.is_empty());
}

/// #2279: a routed start that reaches a fenced partition is rejected
/// retryably and records no delivery, so the sender re-delivers it once the
/// deletion resolves: here the deletion is rejected and the fence released,
/// so the re-delivery starts the instance.
#[test]
fn dispatched_start_on_a_fenced_partition_is_retryable_not_lost() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    fence(&mut engine, v1, false).unwrap();
    let dispatch = Command::DispatchStartInstance {
        process_id: "orders".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        message_start: None,
        delivery_key: 83,
        source_definition_key: v1,
        ack_protocol: false,
    };
    let err = engine.apply_command(dispatch.clone()).unwrap_err();
    assert_eq!(
        err,
        EngineError::ResourceDeletionInProgress { resource_key: v1 }
    );
    assert!(err.problem().retryable);
    fence(&mut engine, v1, true).unwrap();
    let events = engine.apply_command(dispatch).unwrap();
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })));
}

/// #2279: the fence record routes by its explicit partition (its resource
/// key was minted on the deployment partition) and never advances the key
/// allocator.
#[test]
fn fence_record_routes_by_its_partition_and_mints_nothing() {
    let event = Event::ResourceDeletionFenceChanged {
        partition: 3,
        resource_key: crate::state::compose_key(0, 7),
        fenced: true,
        attempt: 1,
    };
    assert_eq!(event.owning_partition(), 3);
    assert!(!event.is_deployment());
    let mut next = 5;
    event.advance_allocator(3, &mut next);
    event.advance_allocator(0, &mut next);
    assert_eq!(next, 5);
}

/// #2279: a call activity on a fenced partition must not spawn a child of the
/// fenced definition. The spawn raises a recoverable incident instead; once
/// the fence is released, resolving the incident re-drives the spawn.
#[test]
fn call_activity_child_of_a_fenced_definition_is_held_back() {
    let mut engine = Engine::new();
    let callee = deploy(&mut engine, orders("a"));
    let parent = ProcessBuilder::new("parent")
        .start_event("start")
        .call_activity("call", "orders")
        .end_event("end")
        .connect("start", "call")
        .connect("call", "end")
        .build()
        .unwrap();
    let parent_key = deploy(&mut engine, parent);
    fence(&mut engine, callee, false).unwrap();
    let events = create(&mut engine, Some(parent_key)).unwrap();
    assert!(
        !events.iter().any(|e| matches!(
            e,
            Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == callee
        )),
        "{events:?}"
    );
    let incident_key = events
        .iter()
        .find_map(|e| match e {
            Event::IncidentRaised { incident_key, .. } => Some(*incident_key),
            _ => None,
        })
        .expect("fenced callee raises an incident");
    fence(&mut engine, callee, true).unwrap();
    let events = engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == callee
    )));
}

/// #2279: a migration is a second way for a live instance to land on a
/// definition. Once the fence is installed, a migration into the fenced
/// definition is refused retryably and emits nothing, so the deletion's
/// live-instance check cannot be bypassed after the fence was acknowledged.
#[test]
fn migration_into_a_fenced_definition_is_refused() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let pi = create(&mut engine, Some(v1))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .unwrap();
    let v2 = deploy(&mut engine, orders("b"));
    fence(&mut engine, v2, false).unwrap();
    let migrate = Command::MigrateInstance {
        instance_key: pi,
        target_process_definition_key: v2,
        mapping_instructions: vec![("work".to_string(), "work".to_string())],
    };
    let err = engine.apply_command(migrate.clone()).unwrap_err();
    assert_eq!(
        err,
        EngineError::ResourceDeletionInProgress { resource_key: v2 }
    );
    assert!(err.problem().retryable);
    fence(&mut engine, v2, true).unwrap();
    engine.apply_command(migrate).unwrap();
}

/// #2279: an unscoped conditional evaluation whose condition holds for a
/// fenced definition is refused retryably rather than silently skipping it,
/// so the start is not lost when the deletion is rejected and the fence
/// released. A fenced definition whose condition does not hold does not
/// block the evaluation.
#[test]
fn unscoped_conditional_evaluation_on_a_fenced_definition_is_retryable_not_lost() {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("big-order")
        .conditional_start_event("cs", "=amount > 100")
        .end_event("end")
        .connect("cs", "end")
        .build()
        .unwrap();
    let v1 = deploy(&mut engine, def);
    fence(&mut engine, v1, false).unwrap();
    let evaluate = |engine: &mut Engine, amount: i64| {
        engine.apply_command(Command::EvaluateConditionalStartEvents {
            variables: vars(&[("amount", Value::Int(amount))]),
            process_definition_key: None,
        })
    };
    assert!(evaluate(&mut engine, 1).unwrap().is_empty());
    let err = evaluate(&mut engine, 500).unwrap_err();
    assert_eq!(
        err,
        EngineError::ResourceDeletionInProgress { resource_key: v1 }
    );
    assert!(err.problem().retryable);
    fence(&mut engine, v1, true).unwrap();
    let events = evaluate(&mut engine, 500).unwrap();
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })));
}

/// #2279 review: the unscoped pre-check and the start loop must not evaluate
/// a fenced definition's condition twice. A nondeterministic condition
/// (`random number()`) could be false in the pre-check and true in the loop,
/// minting an instance on a fenced definition. Every evaluation must either
/// be refused or start nothing on the fenced definition.
#[test]
fn unscoped_evaluation_never_starts_a_fenced_definition_on_reevaluation() {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("coin")
        .conditional_start_event("cs", "=random number() < 0.5")
        .end_event("end")
        .connect("cs", "end")
        .build()
        .unwrap();
    let v1 = deploy(&mut engine, def);
    fence(&mut engine, v1, false).unwrap();
    let mut refused = 0;
    for i in 0..64 {
        // Advance the key allocator so each evaluation gets a fresh
        // random-number stream seed.
        deploy(&mut engine, orders(&format!("pad{i}")));
        match engine.apply_command(Command::EvaluateConditionalStartEvents {
            variables: vars(&[]),
            process_definition_key: None,
        }) {
            Ok(events) => assert!(
                !events.iter().any(|e| matches!(
                    e,
                    Event::ProcessInstanceCreated { process_definition_key, .. }
                        if *process_definition_key == v1
                )),
                "an instance was minted on a fenced definition"
            ),
            Err(err) => {
                assert_eq!(
                    err,
                    EngineError::ResourceDeletionInProgress { resource_key: v1 }
                );
                refused += 1;
            }
        }
    }
    assert!(
        refused > 0 && refused < 64,
        "condition must vary: {refused}"
    );
}

/// #2447: the deciding `DeleteResource` is bound to its attempt. After
/// attempt 1 is aborted and attempt 2 begins (fencing only partition 0 so
/// far), a delayed deciding entry of attempt 1 must not delete: attempt 2
/// has not yet fenced the other partitions, so instances may still be
/// created there. Attempt 2's own deciding entry then deletes.
#[test]
fn delayed_deciding_entry_of_an_aborted_attempt_is_refused_under_a_newer_attempt() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let begin = Command::BeginResourceDeletion {
        resource_key: v1,
        drain: true,
    };
    let first = fenced_attempt(&engine.apply_command(begin.clone()).unwrap()).unwrap();
    fence_attempt(&mut engine, v1, true, first).unwrap();
    let second = fenced_attempt(&engine.apply_command(begin).unwrap()).unwrap();
    assert!(second > first);

    assert_eq!(
        delete_attempt(&mut engine, v1, first).unwrap_err(),
        EngineError::ResourceDeletionInProgress { resource_key: v1 }
    );
    assert!(!engine.state().deleted_resources.contains_key(&v1));

    delete_attempt(&mut engine, v1, second).unwrap();
    assert!(engine.state().deleted_resources.contains_key(&v1));
}

/// #2447 review: an attempt opened for a key that names no deployed (or
/// tombstoned) resource would leave a released-attempt entry behind on every
/// contacted partition, so distinct unknown keys grew state without bound.
/// `BeginResourceDeletion` rejects them before any state is written.
#[test]
fn begin_deletion_of_unknown_key_is_rejected_without_fence_state() {
    let mut engine = Engine::new();
    deploy(&mut engine, orders("a"));
    let err = engine
        .apply_command(Command::BeginResourceDeletion {
            resource_key: 999_999,
            drain: true,
        })
        .unwrap_err();
    assert_eq!(
        err,
        EngineError::ResourceNotFound {
            resource_key: 999_999
        }
    );
    assert_eq!(engine.state().deletion_fence_released_attempt(999_999), 0);
    assert!(engine
        .state()
        .deletion_fence_held_attempt(999_999)
        .is_none());
}

/// #2280: a `deleteHistory` deletion records its cleanup intent durably on
/// the `ResourceDeleted` record itself, so the intent is in partition state
/// the moment the deletion is, survives a re-seed, and a plain deletion
/// records none.
#[test]
fn delete_history_intent_is_recorded_with_the_deletion() {
    let mut engine = Engine::new();
    let def = deploy(&mut engine, orders("a"));
    let events = engine
        .apply_command(Command::DeleteResource {
            resource_key: def,
            distributed: None,
            attempt: 0,
            delete_history: true,
            // Unstamped: a stamped one defers its cleanup (#3273).
            drain: false,
        })
        .unwrap();
    assert_eq!(
        events,
        vec![Event::ResourceDeleted {
            resource_key: def,
            kind: DeletedResourceKind::Process,
            delete_history: true,
        }]
    );
    assert!(engine.state().has_history_cleanup_intent(def));
    // The deployment seed carries the intent, so a seeded replica has it too.
    assert!(engine
        .state()
        .resource_deletion_seed()
        .contains(&Event::ResourceDeleted {
            resource_key: def,
            kind: DeletedResourceKind::Process,
            delete_history: true,
        }));
    let mut seeded = Engine::new();
    seeded.install_deployment(&engine.state().resource_deletion_seed());
    assert!(seeded.state().has_history_cleanup_intent(def));

    let mut plain = Engine::new();
    let def2 = deploy(&mut plain, orders("a"));
    delete(&mut plain, def2).unwrap();
    assert!(!plain.state().has_history_cleanup_intent(def2));
}

/// #2280/#2306: the intent is only meaningful for a kind with history (a
/// process definition or a DRD); a form, a generic resource, or a re-applied
/// record without the flag never records or clears it. The intent reports the
/// tombstoned kind, so a retry re-drives the right cleanup.
#[test]
fn delete_history_intent_is_history_kinds_only_and_sticky() {
    // Explicit expectations (not derived from `has_deletable_history`), so a
    // predicate regression that admits a form or generic resource fails here.
    for (key, kind, expected) in [
        (
            20,
            DeletedResourceKind::Process,
            Some(DeletedResourceKind::Process),
        ),
        (
            21,
            DeletedResourceKind::DecisionRequirements,
            Some(DeletedResourceKind::DecisionRequirements),
        ),
        (22, DeletedResourceKind::Form, None),
        (23, DeletedResourceKind::Resource, None),
    ] {
        let mut state = crate::state::State::default();
        crate::state::apply(
            &mut state,
            &Event::ResourceDeleted {
                resource_key: key,
                kind,
                delete_history: true,
            },
        );
        assert_eq!(state.history_cleanup_intent_kind(key), expected, "{kind:?}");
        assert_eq!(state.has_history_cleanup_intent(key), expected.is_some());
    }
    let mut state = crate::state::State::default();
    crate::state::apply(
        &mut state,
        &Event::ResourceDeleted {
            resource_key: 7,
            kind: DeletedResourceKind::Form,
            delete_history: true,
        },
    );
    assert!(!state.has_history_cleanup_intent(7));
    for delete_history in [true, false] {
        crate::state::apply(
            &mut state,
            &Event::ResourceDeleted {
                resource_key: 9,
                kind: DeletedResourceKind::Process,
                delete_history,
            },
        );
    }
    assert!(state.has_history_cleanup_intent(9));
}

/// #2280: the additive field is replay-compatible — an older record without
/// it decodes with no intent, and a record without the intent serializes
/// exactly as before.
#[cfg(feature = "serde")]
#[test]
fn resource_deleted_without_intent_keeps_the_legacy_wire_shape() {
    let legacy = r#"{"ResourceDeleted":{"resource_key":5,"kind":"Process"}}"#;
    let decoded: Event = serde_json::from_str(legacy).unwrap();
    assert_eq!(
        decoded,
        Event::ResourceDeleted {
            resource_key: 5,
            kind: DeletedResourceKind::Process,
            delete_history: false,
        }
    );
    assert_eq!(serde_json::to_string(&decoded).unwrap(), legacy);
    let cmd: Command =
        serde_json::from_str(r#"{"DeleteResource":{"resource_key":5,"distributed":null}}"#)
            .unwrap();
    assert!(matches!(
        cmd,
        Command::DeleteResource {
            delete_history: false,
            ..
        }
    ));
}

fn queued(events: &[Event]) -> Vec<(u64, u64, bool)> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::ResourceDeletionReleaseQueued {
                target,
                through,
                tombstone,
                ..
            } => Some((*target, *through, *tombstone)),
            _ => None,
        })
        .collect()
}

fn ack(engine: &mut Engine, key: Key, target: u64, through: u64, tombstone: bool) -> Vec<Event> {
    engine
        .apply_command(Command::AckResourceDeletionRelease {
            resource_key: key,
            target,
            through,
            tombstone,
        })
        .unwrap()
}

/// #2447 (human decision A): the abort of an attempt on the deployment
/// partition queues, in the same command, the release it owes every other
/// partition, so the owed release is durable the moment the abort is. An
/// acknowledgement drains it; a duplicate or late one changes nothing.
#[test]
fn abort_queues_a_durable_release_for_every_target_and_acks_drain_it() {
    let mut engine = Engine::new();
    engine.set_num_partitions(3);
    let v1 = deploy(&mut engine, orders("a"));
    let begin = Command::BeginResourceDeletion {
        resource_key: v1,
        drain: true,
    };
    let first = fenced_attempt(&engine.apply_command(begin).unwrap()).unwrap();
    let abort = fence_attempt(&mut engine, v1, true, first).unwrap();
    assert_eq!(queued(&abort), vec![(1, first, false), (2, first, false)]);
    // A repeated abort queues nothing new.
    assert!(queued(&fence_attempt(&mut engine, v1, true, first).unwrap()).is_empty());
    let owed = |e: &Engine, t| e.state().deletion_release_owed(v1, t);
    assert_eq!(owed(&engine, 1).map(|e| e.through), Some(first));

    // A late, lower acknowledgement does not drain the entry.
    assert!(ack(&mut engine, v1, 1, 0, false).is_empty());
    assert!(owed(&engine, 1).is_some());
    assert_eq!(ack(&mut engine, v1, 1, first, false).len(), 1);
    assert!(owed(&engine, 1).is_none());
    // Duplicate acknowledgement: nothing.
    assert!(ack(&mut engine, v1, 1, first, false).is_empty());
    assert!(owed(&engine, 2).is_some(), "target 2 is still owed");

    // A second attempt's abort raises target 2's owed watermark.
    let begin = Command::BeginResourceDeletion {
        resource_key: v1,
        drain: true,
    };
    let second = fenced_attempt(&engine.apply_command(begin).unwrap()).unwrap();
    fence_attempt(&mut engine, v1, true, second).unwrap();
    assert_eq!(owed(&engine, 2).map(|e| e.through), Some(second));
    // The acknowledgement of the older release no longer covers it.
    assert!(ack(&mut engine, v1, 2, first, false).is_empty());
    assert_eq!(ack(&mut engine, v1, 2, second, false).len(), 1);
    assert!(engine
        .state()
        .deletion_release_outbox
        .get(&v1)
        .is_none_or(|m| m.get(&2).is_none()));
}

/// #2447: the deciding deletion of an attempt queues the deletion copy
/// (tombstone) every other partition is owed, which survives the tombstone
/// itself and a release-only acknowledgement; only a tombstone ack drains it.
#[test]
fn deciding_deletion_queues_tombstones_that_only_a_tombstone_ack_drains() {
    let mut engine = Engine::new();
    engine.set_num_partitions(2);
    let v1 = deploy(&mut engine, orders("a"));
    let begin = Command::BeginResourceDeletion {
        resource_key: v1,
        drain: true,
    };
    let attempt = fenced_attempt(&engine.apply_command(begin).unwrap()).unwrap();
    let decided = delete_attempt(&mut engine, v1, attempt).unwrap();
    assert_eq!(queued(&decided), vec![(1, attempt, true)]);
    assert!(engine.state().deleted_resources.contains_key(&v1));
    assert!(engine
        .state()
        .deletion_release_owed(v1, 1)
        .is_some_and(|e| e.tombstone));
    assert!(ack(&mut engine, v1, 1, u64::MAX, false).is_empty());
    assert_eq!(ack(&mut engine, v1, 1, attempt, true).len(), 1);
    assert!(engine.state().deletion_release_owed(v1, 1).is_none());
}

/// #3209 review: partition 0 deleting immediately (nothing live here) while
/// another partition is still owed a drain-stamped copy must latch the drain
/// requirement durably, or a restart admits a pre-drain peer and the owed
/// copy is re-driven unstamped beneath that partition's live instances. An
/// unstamped decision latches nothing.
#[test]
fn stamped_immediate_deletion_latches_the_drain_requirement_through_its_outbox() {
    for drain in [true, false] {
        let mut engine = Engine::new();
        engine.set_num_partitions(2);
        let v1 = deploy(&mut engine, orders("a"));
        let begin = Command::BeginResourceDeletion {
            resource_key: v1,
            drain,
        };
        let attempt = fenced_attempt(&engine.apply_command(begin).unwrap()).unwrap();
        let decided = engine
            .apply_command(Command::DeleteResource {
                resource_key: v1,
                distributed: None,
                attempt,
                delete_history: false,
                drain,
            })
            .unwrap();
        assert!(decided
            .iter()
            .any(|e| matches!(e, Event::ResourceDeleted { .. })));
        assert!(decided.iter().any(|e| matches!(
            e,
            Event::ResourceDeletionReleaseQueued { tombstone: true, drain: d, .. } if *d == drain
        )));
        assert_eq!(engine.resource_deletion_drain_ever_used(), drain);
        // Survives recovery: replaying the decided events rebuilds the latch.
        let mut replayed = crate::state::State::default();
        for e in &decided {
            crate::state::apply(&mut replayed, e);
        }
        assert_eq!(replayed.resource_deletion_drain_used, drain);
    }
}

/// #2447: legacy (attempt-less) decisions and every decision on a
/// single-partition host queue nothing.
#[test]
fn legacy_and_single_partition_decisions_queue_nothing() {
    let mut engine = Engine::new();
    engine.set_num_partitions(3);
    let v1 = deploy(&mut engine, orders("a"));
    fence(&mut engine, v1, false).unwrap();
    assert!(queued(&fence(&mut engine, v1, true).unwrap()).is_empty());
    assert!(queued(&delete(&mut engine, v1).unwrap()).is_empty());

    let mut single = Engine::new();
    let v2 = deploy(&mut single, orders("a"));
    let begin = Command::BeginResourceDeletion {
        resource_key: v2,
        drain: true,
    };
    let a = fenced_attempt(&single.apply_command(begin).unwrap()).unwrap();
    assert!(queued(&fence_attempt(&mut single, v2, true, a).unwrap()).is_empty());
}

/// #2447 review: a remote partition still holding attempt 1's fence after
/// partition 0's watermark advanced to 2 is lifted by the monotone release
/// through 2; a newer attempt's fence is never lifted by it; repeats are
/// no-ops; a delayed fence copy at or below the watermark stays stale.
#[test]
fn release_through_lifts_older_fences_and_never_a_newer_one() {
    let mut target = Engine::with_partition(1);
    target.set_num_partitions(2);
    let key = 77;
    fence_attempt(&mut target, key, false, 1).unwrap();
    let through = |e: &mut Engine, t| {
        e.apply_command(Command::ReleaseResourceDeletionFenceThrough {
            resource_key: key,
            through: t,
        })
        .unwrap()
    };
    assert_eq!(
        through(&mut target, 2),
        vec![Event::ResourceDeletionFenceReleasedThrough {
            partition: 1,
            resource_key: key,
            through: 2,
        }]
    );
    assert!(target.state().deletion_fence_held_attempt(key).is_none());
    assert!(through(&mut target, 2).is_empty(), "idempotent");
    assert!(
        through(&mut target, 1).is_empty(),
        "a lower release is a no-op"
    );
    // A delayed fence copy of attempt 2 (released) installs nothing.
    assert!(fence_attempt(&mut target, key, false, 2)
        .unwrap()
        .is_empty());
    // A newer attempt's fence survives a release through an older mark.
    fence_attempt(&mut target, key, false, 3).unwrap();
    assert!(through(&mut target, 2).is_empty());
    assert_eq!(target.state().deletion_fence_held_attempt(key), Some(3));
    // Never acts on a tombstoned partition.
    target
        .apply_command(Command::DeleteResource {
            resource_key: key,
            distributed: Some(DeletedResourceKind::Resource),
            attempt: 0,
            delete_history: false,
            drain: true,
        })
        .unwrap();
    assert!(through(&mut target, 9).is_empty());
}

/// #2447: replicas are byte-identical after replay: replaying the deployment
/// partition's journal (aborts, queued releases, acks, the deletion and its
/// queued tombstones) rebuilds the same outbox and fence state.
#[cfg(feature = "serde")]
#[test]
fn release_outbox_replays_byte_identically() {
    let mut engine = Engine::new();
    engine.set_num_partitions(3);
    let mut journal = Vec::new();
    let mut run = |engine: &mut Engine, c: Command| {
        let evs = engine.apply_command(c).unwrap();
        journal.extend(evs.clone());
        evs
    };
    let v1 = {
        let evs = run(&mut engine, Command::DeployProcess(orders("a")));
        evs.iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap()
    };
    let begin = Command::BeginResourceDeletion {
        resource_key: v1,
        drain: true,
    };
    let a1 = fenced_attempt(&run(&mut engine, begin.clone())).unwrap();
    run(
        &mut engine,
        Command::FenceResourceDeletion {
            resource_key: v1,
            release: true,
            attempt: a1,
            drain: true,
        },
    );
    run(
        &mut engine,
        Command::AckResourceDeletionRelease {
            resource_key: v1,
            target: 1,
            through: a1,
            tombstone: false,
        },
    );
    let a2 = fenced_attempt(&run(&mut engine, begin)).unwrap();
    run(
        &mut engine,
        Command::DeleteResource {
            resource_key: v1,
            distributed: None,
            attempt: a2,
            delete_history: false,
            drain: true,
        },
    );
    let mut replica = Engine::replay(journal.clone());
    replica.set_num_partitions(3);
    let bytes = |e: &Engine| {
        (
            serde_json::to_string(&e.state().deletion_release_outbox).unwrap(),
            serde_json::to_string(&e.state().deletion_fence_released).unwrap(),
            serde_json::to_string(&e.state().deletion_fenced_resources).unwrap(),
        )
    };
    assert_eq!(bytes(&engine), bytes(&replica));
    assert!(engine
        .state()
        .deletion_release_owed(v1, 1)
        .is_some_and(|e| e.tombstone));
    assert!(engine
        .state()
        .deletion_release_owed(v1, 2)
        .is_some_and(|e| e.tombstone && e.through == a2));
}

/// #2447 review: the command an `ApplyResourceDeletionFence` frame commits
/// lifts a legacy (attempt-less) fence on a legacy release, and an
/// attempt-bound fence on its attempt's release.
#[test]
fn fence_frame_release_lifts_legacy_and_attempt_fences() {
    for attempt in [0u64, 3] {
        let mut target = Engine::with_partition(1);
        target.set_num_partitions(2);
        let key = 78;
        target
            .apply_command(crate::fence_frame_command(key, false, attempt, true))
            .unwrap();
        assert!(target.state().deletion_fence_held_attempt(key).is_some());
        target
            .apply_command(crate::fence_frame_command(key, true, attempt, true))
            .unwrap();
        assert!(
            target.state().deletion_fence_held_attempt(key).is_none(),
            "attempt {attempt} release must lift the fence"
        );
    }
}

/// #2487: through the command path, for all four kinds, a committed
/// `deleteHistory` deletion records the intent exactly for the history kinds,
/// and a process definition with a live instance drains (#3209), recording
/// it once the deletion finalizes.
#[test]
fn delete_history_intent_through_the_command_for_every_kind() {
    let mut engine = Engine::new();
    let (_, keys) = deploy_every_kind(&mut engine);
    let (process, _) = keys[0];
    let live = instance_key(&create(&mut engine, Some(process)).unwrap());
    assert!(matches!(
        engine
            .apply_command(Command::DeleteResource {
                resource_key: process,
                distributed: None,
                attempt: 0,
                delete_history: true,
                drain: true,
            })
            .unwrap()
            .as_slice(),
        [
            Event::ResourceDeletionDraining {
                delete_history: true,
                ..
            },
            // #3273: the history cleanup waits for the drain.
            Event::HistoryCleanupDeferral { pending: true, .. }
        ]
    ));
    assert!(!engine.state().has_history_cleanup_intent(process));
    assert!(engine.state().instances.contains_key(&live));
    engine
        .apply_command(Command::CancelInstance {
            instance_key: live,
            terminate_suspended: false,
        })
        .unwrap();
    assert!(engine.state().has_history_cleanup_intent(process));
    for (key, kind) in keys.iter().copied().skip(1) {
        engine
            .apply_command(Command::DeleteResource {
                resource_key: key,
                distributed: None,
                attempt: 0,
                delete_history: true,
                drain: true,
            })
            .unwrap();
        let expected = matches!(kind, DeletedResourceKind::DecisionRequirements);
        assert_eq!(
            engine.state().has_history_cleanup_intent(key),
            expected,
            "{kind:?}"
        );
    }
}

/// #2432: the deciding `DeleteResource` of an attempt committed on partition
/// 0 (for example by a new leader, after the owner lost the outcome) BEFORE
/// the owner's abort of the same attempt. A missing local tombstone on the
/// owner is not proof the decision failed, so the owner settles through the
/// log: the abort, ordered after the decision, finds the tombstone and
/// releases nothing. It neither emits a fence change nor queues a
/// release-only entry; every other partition stays owed the deletion copy
/// (the tombstone), so no fence is lifted without the deletion.
#[test]
fn abort_ordered_after_a_committed_decision_releases_nothing() {
    let mut engine = Engine::new();
    engine.set_num_partitions(3);
    let v1 = deploy(&mut engine, orders("a"));
    let begin = Command::BeginResourceDeletion {
        resource_key: v1,
        drain: true,
    };
    let attempt = fenced_attempt(&engine.apply_command(begin).unwrap()).unwrap();
    let decided = delete_attempt(&mut engine, v1, attempt).unwrap();
    assert_eq!(
        queued(&decided),
        vec![(1, attempt, true), (2, attempt, true)]
    );

    let abort = fence_attempt(&mut engine, v1, true, attempt).unwrap();
    assert!(abort.is_empty(), "the decision won: {abort:?}");
    for target in 1..3 {
        let owed = engine.state().deletion_release_owed(v1, target);
        assert!(
            owed.is_some_and(|e| e.tombstone),
            "target {target} is still owed the tombstone: {owed:?}"
        );
    }
    // The legacy, attempt-less abort form is refused the same way.
    assert!(fence(&mut engine, v1, true).unwrap().is_empty());
    assert!(engine.state().deleted_resources.contains_key(&v1));
}

/// #3209 (Camunda 8.10 parity, RED): deleting a process definition with
/// running instances is accepted; the definition refuses new instances at
/// once and is removed when its last instance ends.
#[test]
fn deletion_with_live_instances_is_accepted_and_finishes_when_they_end() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let pi = instance_key(&create(&mut engine, Some(v1)).unwrap());
    delete(&mut engine, v1).expect("8.10 accepts deletion while instances run");
    assert!(create(&mut engine, Some(v1)).is_err());
    engine
        .apply_command(Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        })
        .unwrap();
    assert!(engine.state().process_by_key(v1).is_none());
}

/// #3209 review: a deferred message start pinned to a definition whose
/// deletion is DRAINING is dropped on lock release, never released onto it
/// (a draining definition starts no new instance).
#[test]
fn deferred_message_start_pinned_to_a_draining_version_is_dropped() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let pid = "orders".to_string();
    let ck = "c".to_string();
    crate::state::apply(
        &mut engine.state,
        &Event::MessageStartDeferred {
            partition: engine.partition_id,
            process_id: pid.clone(),
            correlation_key: ck.clone(),
            message_key: 900,
            message_name: "m".into(),
            start_element_id: "start".into(),
            process_definition_key: v1,
            variables: Default::default(),
            business_id: None,
            deadline: u64::MAX,
        },
    );
    crate::state::apply(
        &mut engine.state,
        &Event::ResourceDeletionDraining {
            partition: engine.partition_id,
            resource_key: v1,
            kind: DeletedResourceKind::Process,
            delete_history: false,
        },
    );
    let mut log = Vec::new();
    let mut queue = VecDeque::new();
    engine.start_next_deferred_message_start(&mut log, &mut queue, pid, ck);
    assert!(
        !log.iter().any(|e| matches!(
            e,
            Event::ProcessInstanceCreated { .. }
                | Event::StartInstanceDispatched { .. }
                | Event::MessageStartLockAcquired { .. }
        )),
        "released a start onto draining v1: {log:?}"
    );
    assert!(log
        .iter()
        .any(|e| matches!(e, Event::MessageStartDeferredRemoved { .. })));
}

/// #3209 review: a draining deletion is irrevocable, so an unscoped
/// conditional evaluation skips the draining definition instead of refusing
/// the whole evaluation for the entire drain; other definitions still start.
/// The explicitly scoped form is still refused.
#[test]
fn unscoped_conditional_evaluation_skips_a_draining_definition() {
    let mut engine = Engine::new();
    let build = |id: &str| {
        ProcessBuilder::new(id)
            .conditional_start_event("cs", "=amount > 100")
            .end_event("end")
            .connect("cs", "end")
            .build()
            .unwrap()
    };
    let draining = deploy(&mut engine, build("draining"));
    let other = deploy(&mut engine, build("other"));
    crate::state::apply(
        &mut engine.state,
        &Event::ResourceDeletionDraining {
            partition: engine.partition_id,
            resource_key: draining,
            kind: DeletedResourceKind::Process,
            delete_history: false,
        },
    );
    let events = engine
        .apply_command(Command::EvaluateConditionalStartEvents {
            variables: vars(&[("amount", Value::Int(500))]),
            process_definition_key: None,
        })
        .unwrap();
    let started: Vec<Key> = events
        .iter()
        .filter_map(|e| match e {
            Event::ProcessInstanceCreated {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .collect();
    assert_eq!(started, vec![other]);
    assert!(engine
        .apply_command(Command::EvaluateConditionalStartEvents {
            variables: vars(&[("amount", Value::Int(500))]),
            process_definition_key: Some(draining),
        })
        .is_err());
}

/// #3209 (mixed-version replay): an UNSTAMPED (`drain: false`, pre-#3209)
/// deletion entry keeps the legacy semantics a pre-#3209 replica applies:
/// the begin, an installing fence and the deciding command each reject live
/// instances, and nothing drains. A stamped one drains. So an old leader's
/// entries and a retained pre-upgrade log decide identically on every
/// version.
#[test]
fn unstamped_deletion_entries_keep_the_legacy_live_instance_rejection() {
    let mut engine = Engine::new();
    let v1 = deploy(&mut engine, orders("a"));
    let pi = instance_key(&create(&mut engine, Some(v1)).unwrap());
    let rejected = EngineError::ResourceHasLiveInstances {
        resource_key: v1,
        live_instances: 1,
    };
    assert_eq!(
        engine
            .apply_command(Command::BeginResourceDeletion {
                resource_key: v1,
                drain: false,
            })
            .unwrap_err(),
        rejected
    );
    assert_eq!(
        engine
            .apply_command(Command::FenceResourceDeletion {
                resource_key: v1,
                release: false,
                attempt: 0,
                drain: false,
            })
            .unwrap_err(),
        rejected
    );
    assert_eq!(
        engine
            .apply_command(Command::DeleteResource {
                resource_key: v1,
                distributed: None,
                attempt: 0,
                delete_history: false,
                drain: false,
            })
            .unwrap_err(),
        rejected
    );
    assert!(engine.state().draining_resource_deletions.is_empty());
    assert!(engine.state().deletion_fenced_resources.is_empty());
    assert!(!engine.resource_deletion_drain_ever_used());
    // The instance and its definition are untouched; creation still works.
    assert!(engine.state().instances.contains_key(&pi));
    create(&mut engine, Some(v1)).unwrap();
    // The live-instance gate (cold-witness routing) covers exactly the
    // commands that read the live count: unstamped begin/fence do, stamped
    // ones do not; a stamped process copy does, an unstamped one does not.
    for (command, gated) in [
        (
            Command::BeginResourceDeletion {
                resource_key: v1,
                drain: false,
            },
            true,
        ),
        (
            Command::BeginResourceDeletion {
                resource_key: v1,
                drain: true,
            },
            false,
        ),
        (
            Command::FenceResourceDeletion {
                resource_key: v1,
                release: false,
                attempt: 1,
                drain: false,
            },
            true,
        ),
        (
            Command::FenceResourceDeletion {
                resource_key: v1,
                release: false,
                attempt: 1,
                drain: true,
            },
            false,
        ),
        (
            Command::DeleteResource {
                resource_key: v1,
                distributed: Some(DeletedResourceKind::Process),
                attempt: 0,
                delete_history: false,
                drain: false,
            },
            false,
        ),
        (
            Command::DeleteResource {
                resource_key: v1,
                distributed: Some(DeletedResourceKind::Process),
                attempt: 0,
                delete_history: false,
                drain: true,
            },
            true,
        ),
    ] {
        assert_eq!(
            command.live_instance_gate(),
            gated.then_some(v1),
            "{command:?}"
        );
    }
}

/// #3209: an unstamped (pre-#3209) per-partition copy deletes, as the
/// version that wrote it did, even where an instance is live (a pre-#3209
/// owner fenced every partition first, so none is live in practice); a
/// stamped copy drains instead.
#[test]
fn unstamped_deletion_copy_deletes_and_a_stamped_one_drains() {
    for drain in [false, true] {
        let mut engine = Engine::with_partition(1);
        let v1 = deploy(&mut engine, orders("a"));
        create(&mut engine, Some(v1)).unwrap();
        let events = engine
            .apply_command(Command::DeleteResource {
                resource_key: v1,
                distributed: Some(DeletedResourceKind::Process),
                attempt: 0,
                delete_history: false,
                drain,
            })
            .unwrap();
        let drained = matches!(
            events.as_slice(),
            [Event::ResourceDeletionDraining { resource_key, .. }] if *resource_key == v1
        );
        let deleted = matches!(
            events.as_slice(),
            [Event::ResourceDeleted { resource_key, .. }] if *resource_key == v1
        );
        assert_eq!((drained, deleted), (drain, !drain), "{events:?}");
    }
}

/// #3209 (mixed-version replay): a pre-upgrade journal, decoded from its
/// on-disk JSON (no `drain` key anywhere), replays under this build to
/// exactly the state a pre-#3209 build reached: every deletion entry with a
/// live instance is rejected, the instance runs on, and the deletion that
/// came after it ended deletes the definition. Replaying it twice is
/// identical, and each entry re-serializes byte-identically, so a recovered
/// journal's digests still verify.
#[cfg(feature = "serde")]
#[test]
fn pre_upgrade_deletion_journal_replays_to_the_legacy_state() {
    let mut seed = Engine::new();
    let v1 = deploy(&mut seed, orders("a"));
    let deploy_json = serde_json::to_value(Command::DeployProcess(orders("a"))).unwrap();
    let journal: Vec<serde_json::Value> = vec![
        deploy_json,
        serde_json::json!({"CreateInstance": {
            "process_id": "", "variables": {}, "tags": [], "business_id": null,
            "process_definition_key": v1
        }}),
        serde_json::json!({"BeginResourceDeletion": {"resource_key": v1}}),
        serde_json::json!({"FenceResourceDeletion": {"resource_key": v1, "release": false}}),
        serde_json::json!({"DeleteResource": {"resource_key": v1, "distributed": null}}),
    ];
    let replay = || {
        let mut engine = Engine::new();
        let mut outcomes = Vec::new();
        for raw in &journal {
            let command: Command = serde_json::from_value(raw.clone()).unwrap();
            // A legacy entry decodes unstamped and re-encodes unchanged.
            assert_eq!(&serde_json::to_value(&command).unwrap(), raw);
            outcomes.push(engine.apply_command(command).map(|e| e.len()));
        }
        (engine, outcomes)
    };
    let (mut engine, outcomes) = replay();
    let rejected = Err(EngineError::ResourceHasLiveInstances {
        resource_key: v1,
        live_instances: 1,
    });
    assert_eq!(
        outcomes[2..],
        [rejected.clone(), rejected.clone(), rejected]
    );
    assert!(engine.state().draining_resource_deletions.is_empty());
    assert!(!engine.resource_deletion_drain_ever_used());
    assert!(engine.state().process_by_key(v1).is_some());
    let (again, outcomes_again) = replay();
    assert_eq!(outcomes, outcomes_again);
    assert_eq!(
        serde_json::to_value(engine.state()).unwrap(),
        serde_json::to_value(again.state()).unwrap()
    );
    // The live instance ends; the legacy deletion then deletes outright.
    let pi = *engine.state().instances.keys().next().unwrap();
    engine
        .apply_command(Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        })
        .unwrap();
    let legacy_delete: Command = serde_json::from_value(
        serde_json::json!({"DeleteResource": {"resource_key": v1, "distributed": null}}),
    )
    .unwrap();
    assert!(matches!(
        engine.apply_command(legacy_delete).unwrap().as_slice(),
        [Event::ResourceDeleted { resource_key, .. }] if *resource_key == v1
    ));
}

/// #3273: a drain-stamped `deleteHistory` deletion of a process definition
/// with running instances is accepted and DEFERS its history cleanup durably
/// with the decision. The deferral completes only once the deployment
/// partition has finalized its own drain AND every other partition's
/// finalize has been acknowledged in the release outbox; it replays
/// byte-identically, and an unstamped or history-less deletion never defers.
#[test]
fn deferred_history_cleanup_completes_only_after_every_partition_finalizes() {
    let mut engine = Engine::new();
    engine.set_num_partitions(2);
    let mut journal = Vec::new();
    let mut run = |engine: &mut Engine, c: Command| {
        let evs = engine.apply_command(c).unwrap();
        journal.extend(evs.clone());
        evs
    };
    let v1 = {
        let evs = run(&mut engine, Command::DeployProcess(orders("a")));
        evs.iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap()
    };
    let pi = instance_key(&run(
        &mut engine,
        Command::CreateInstance {
            process_id: String::new(),
            variables: Default::default(),
            tags: Vec::new(),
            business_id: None,
            process_definition_key: Some(v1),
            version: None,
        },
    ));
    let attempt = fenced_attempt(&run(
        &mut engine,
        Command::BeginResourceDeletion {
            resource_key: v1,
            drain: true,
        },
    ))
    .unwrap();
    let complete = Command::CompleteDeferredHistoryCleanup { resource_key: v1 };
    let decided = run(
        &mut engine,
        Command::DeleteResource {
            resource_key: v1,
            distributed: None,
            attempt,
            delete_history: true,
            drain: true,
        },
    );
    assert!(decided.contains(&Event::HistoryCleanupDeferral {
        partition: 0,
        resource_key: v1,
        pending: true,
        operation_reference: None,
    }));
    assert!(engine.state().has_deferred_history_cleanup(v1));
    assert!(engine.resource_deletion_deferred_history_ever_used());
    // Still draining here: nothing completes.
    assert!(run(&mut engine, complete.clone()).is_empty());
    let ended = run(
        &mut engine,
        Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        },
    );
    assert!(ended.contains(&Event::ResourceDeleted {
        resource_key: v1,
        kind: DeletedResourceKind::Process,
        delete_history: true,
    }));
    assert!(engine.state().has_history_cleanup_intent(v1));
    // Finalized here, but partition 1's finalize is still owed.
    assert!(engine.state().deferred_history_cleanups_ready().is_empty());
    assert!(run(&mut engine, complete.clone()).is_empty());
    run(
        &mut engine,
        Command::AckResourceDeletionRelease {
            resource_key: v1,
            target: 1,
            through: attempt,
            tombstone: true,
        },
    );
    assert_eq!(engine.state().deferred_history_cleanups_ready(), vec![v1]);
    assert_eq!(
        run(&mut engine, complete.clone()),
        vec![Event::HistoryCleanupDeferral {
            partition: 0,
            resource_key: v1,
            pending: false,
            operation_reference: None,
        }]
    );
    assert!(!engine.state().has_deferred_history_cleanup(v1));
    // Idempotent.
    assert!(run(&mut engine, complete).is_empty());
    let mut replica = Engine::replay(journal.clone());
    replica.set_num_partitions(2);
    #[cfg(feature = "serde")]
    assert_eq!(
        serde_json::to_string(replica.state()).unwrap(),
        serde_json::to_string(engine.state()).unwrap()
    );
    assert_eq!(
        replica.state().has_deferred_history_cleanup(v1),
        engine.state().has_deferred_history_cleanup(v1)
    );
    assert!(replica.resource_deletion_deferred_history_ever_used());

    // Unstamped or without `deleteHistory`: never deferred.
    for (delete_history, drain) in [(true, false), (false, true)] {
        let mut engine = Engine::new();
        let v = deploy(&mut engine, orders("a"));
        let evs = engine
            .apply_command(Command::DeleteResource {
                resource_key: v,
                distributed: None,
                attempt: 0,
                delete_history,
                drain,
            })
            .unwrap();
        assert!(
            !evs.iter()
                .any(|e| matches!(e, Event::HistoryCleanupDeferral { .. })),
            "{delete_history} {drain}"
        );
        assert!(!engine.resource_deletion_deferred_history_ever_used());
    }
}

/// #3480: a deferred `deleteHistory` cleanup persists the deletion
/// request's `operationReference` with the deferral, so it survives a
/// restart (journal replay) and stamps the completion records; completion
/// drops it. A request without a reference defers with none.
#[test]
fn deferred_history_cleanup_persists_operation_reference() {
    const REF: i64 = 4242;
    let mut engine = Engine::new();
    engine.set_num_partitions(2);
    let mut journal = Vec::new();
    let run = |engine: &mut Engine, journal: &mut Vec<Event>, c: Command, r: Option<i64>| {
        let recs = engine.apply_command_records_at(c, 0, r).unwrap();
        journal.extend(recs.iter().map(|rec| rec.event.clone()));
        recs
    };
    let v1 = {
        let recs = run(
            &mut engine,
            &mut journal,
            Command::DeployProcess(orders("a")),
            None,
        );
        recs.iter()
            .find_map(|r| match &r.event {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap()
    };
    let created: Vec<Event> = run(
        &mut engine,
        &mut journal,
        Command::CreateInstance {
            process_id: String::new(),
            variables: Default::default(),
            tags: Vec::new(),
            business_id: None,
            process_definition_key: Some(v1),
            version: None,
        },
        None,
    )
    .into_iter()
    .map(|r| r.event)
    .collect();
    let pi = instance_key(&created);
    let begun: Vec<Event> = run(
        &mut engine,
        &mut journal,
        Command::BeginResourceDeletion {
            resource_key: v1,
            drain: true,
        },
        Some(REF),
    )
    .into_iter()
    .map(|r| r.event)
    .collect();
    let attempt = fenced_attempt(&begun).unwrap();
    let decided = run(
        &mut engine,
        &mut journal,
        Command::DeleteResource {
            resource_key: v1,
            distributed: None,
            attempt,
            delete_history: true,
            drain: true,
        },
        Some(REF),
    );
    let deferral = decided
        .iter()
        .find(|r| matches!(r.event, Event::HistoryCleanupDeferral { .. }))
        .expect("deferred");
    assert_eq!(
        deferral.event,
        Event::HistoryCleanupDeferral {
            partition: 0,
            resource_key: v1,
            pending: true,
            operation_reference: Some(REF),
        }
    );
    // The journal envelope carries it too.
    assert_eq!(deferral.operation_reference, Some(REF));
    assert_eq!(
        engine.state().deferred_history_cleanup_reference(v1),
        Some(REF)
    );
    // Restart: the replica recovers the reference with the deferral.
    let mut replica = Engine::replay(journal.clone());
    replica.set_num_partitions(2);
    assert_eq!(
        replica.state().deferred_history_cleanup_reference(v1),
        Some(REF)
    );
    // Restart from a snapshot taken while the cleanup is pending: compaction
    // drops the deferral event from the replay log, so the snapshot alone
    // must carry the reference. Finish the cleanup on the restored engine.
    let snap = engine.snapshot();
    #[cfg(feature = "serde")]
    let snap = serde_json::from_str(&serde_json::to_string(&snap).unwrap()).unwrap();
    let mut engine = Engine::from_snapshot(snap);
    engine.set_num_partitions(2);
    assert_eq!(
        engine.state().deferred_history_cleanup_reference(v1),
        Some(REF)
    );
    run(
        &mut engine,
        &mut journal,
        Command::CancelInstance {
            instance_key: pi,
            terminate_suspended: false,
        },
        None,
    );
    run(
        &mut engine,
        &mut journal,
        Command::AckResourceDeletionRelease {
            resource_key: v1,
            target: 1,
            through: attempt,
            tombstone: true,
        },
        None,
    );
    assert_eq!(engine.state().deferred_history_cleanups_ready(), vec![v1]);
    // The host completes with the persisted reference (as the server does).
    let reference = engine.state().deferred_history_cleanup_reference(v1);
    let completed = run(
        &mut engine,
        &mut journal,
        Command::CompleteDeferredHistoryCleanup { resource_key: v1 },
        reference,
    );
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].operation_reference, Some(REF));
    assert!(matches!(
        completed[0].event,
        Event::HistoryCleanupDeferral { pending: false, .. }
    ));
    assert_eq!(engine.state().deferred_history_cleanup_reference(v1), None);
    assert!(engine
        .state()
        .deferred_history_cleanup_references
        .is_empty());
}

/// #3273: restart durability with the cleanup STILL PENDING. At every point
/// between the deferral and its completion, the engine is restarted by
/// replaying its journal; the replica recovers the outstanding cleanup and
/// it completes exactly once.
#[test]
fn pending_deferred_history_cleanup_survives_a_restart_and_completes_once() {
    for restart_at in 0..3 {
        let mut engine = Engine::new();
        engine.set_num_partitions(2);
        let mut journal: Vec<Event> = Vec::new();
        let run = |engine: &mut Engine, journal: &mut Vec<Event>, c: Command| {
            let evs = engine.apply_command(c).unwrap();
            journal.extend(evs.clone());
            evs
        };
        let restart = |journal: &Vec<Event>| {
            let mut replica = Engine::replay(journal.clone());
            replica.set_num_partitions(2);
            replica
        };
        run(
            &mut engine,
            &mut journal,
            Command::DeployProcess(orders("a")),
        );
        let v1 = journal
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .unwrap();
        let pi = instance_key(&run(
            &mut engine,
            &mut journal,
            Command::CreateInstance {
                process_id: String::new(),
                variables: Default::default(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: Some(v1),
                version: None,
            },
        ));
        let attempt = fenced_attempt(&run(
            &mut engine,
            &mut journal,
            Command::BeginResourceDeletion {
                resource_key: v1,
                drain: true,
            },
        ))
        .unwrap();
        let complete = Command::CompleteDeferredHistoryCleanup { resource_key: v1 };
        run(
            &mut engine,
            &mut journal,
            Command::DeleteResource {
                resource_key: v1,
                distributed: None,
                attempt,
                delete_history: true,
                drain: true,
            },
        );
        assert!(engine.state().has_deferred_history_cleanup(v1));
        if restart_at == 0 {
            engine = restart(&journal);
            assert!(
                engine.state().has_deferred_history_cleanup(v1),
                "{restart_at}"
            );
        }
        run(
            &mut engine,
            &mut journal,
            Command::CancelInstance {
                instance_key: pi,
                terminate_suspended: false,
            },
        );
        if restart_at == 1 {
            engine = restart(&journal);
            assert!(
                engine.state().has_deferred_history_cleanup(v1),
                "{restart_at}"
            );
        }
        run(
            &mut engine,
            &mut journal,
            Command::AckResourceDeletionRelease {
                resource_key: v1,
                target: 1,
                through: attempt,
                tombstone: true,
            },
        );
        if restart_at == 2 {
            engine = restart(&journal);
            assert!(
                engine.state().has_deferred_history_cleanup(v1),
                "{restart_at}"
            );
        }
        assert_eq!(
            engine.state().deferred_history_cleanups_ready(),
            vec![v1],
            "{restart_at}"
        );
        assert_eq!(
            run(&mut engine, &mut journal, complete.clone()),
            vec![Event::HistoryCleanupDeferral {
                partition: 0,
                resource_key: v1,
                pending: false,
                operation_reference: None,
            }],
            "{restart_at}"
        );
        assert!(run(&mut engine, &mut journal, complete.clone()).is_empty());
        // Exactly once across the whole journal, and a post-completion
        // restart does not resurrect it.
        let completions = journal
            .iter()
            .filter(|e| matches!(e, Event::HistoryCleanupDeferral { pending: false, .. }))
            .count();
        assert_eq!(completions, 1, "{restart_at}");
        let mut after = restart(&journal);
        assert!(!after.state().has_deferred_history_cleanup(v1));
        assert!(after.apply_command(complete).unwrap().is_empty());
    }
}
