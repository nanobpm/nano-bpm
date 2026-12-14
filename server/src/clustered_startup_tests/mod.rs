use super::*;

mod legacy_member_gates_rf3;
mod message_delivery_rf3;
mod resource_deletion_fence_rf3;
mod rf3_harness;
mod signal_broadcast_rf3;
mod staged_install_rf3;
mod start_dispatch_rf3;

// Generous poll budget for cluster-test *preconditions* that gate on
// background raft replication shipping a leader-durable create to a
// learner replica engine. Each loop breaks the instant the state arrives,
// so a large cap is free on healthy runs; it only adds patience on slow or
// loaded CI runners, where the previous fixed 8s (400 * 20ms) budget was
// too tight and starved these waits (creates never observed as shipped
// before the test proceeded). 30s = 1500 * 20ms.
const LEADER_SHIP_POLL_ITERS: usize = 1500;

/// Deploys the demo process and creates one parked instance on `journal`,
/// returning the new instance's key. Mirrors the storage crate's helper.
fn deploy_and_create(journal: &mut Journal) -> Key {
    let demo = ProcessBuilder::new("demo")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid demo process");
    journal
        .apply_command(Command::DeployProcess(demo))
        .unwrap()
        .1
        .blocking_wait();
    let (events, _) = journal
        .apply_command(Command::create_instance("demo"))
        .unwrap();
    events.iter().find_map(|e| e.instance_key()).unwrap()
}

/// #720: the deployment seed broadcast must carry EVERY deployed version of
/// every deployable resource, not just the latest per id, so a
/// freshly-seeded peer resolves a historical key exactly as the deployment
/// partition does (Zeebe parity: deployment distribution replicates every
/// deployed version to every partition).
///
/// Deploys two versions each of a process, a DRG (+decision), a form, and a
/// generic resource onto the deployment-partition owner, then seeds a fresh
/// peer via [`deployment_replication_events`] + `install_replicated_deployment`
/// — the exact path `spawn_seed_broadcast` / `current_deployment_events` use —
/// and asserts BOTH versions resolve by key on every partition the peer owns.
/// Deterministic: the install is awaited (the durable commit included), so no
/// polling or sleeps are involved.
#[tokio::test]
async fn deployment_seed_replicates_every_deployed_version() {
    let node0 = clustered_node(0);
    let node1 = clustered_node(1);

    // Two versions of one process (an added task changes the definition).
    let proc_v1 = ProcessBuilder::new("versioned-proc")
        .start_event("s")
        .service_task("work", "versioned-work")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "e")
        .build()
        .expect("valid v1 process");
    let proc_v2 = ProcessBuilder::new("versioned-proc")
        .start_event("s")
        .service_task("work", "versioned-work")
        .service_task("work2", "versioned-work-2")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "work2")
        .connect("work2", "e")
        .build()
        .expect("valid v2 process");
    // Two versions of one DRG (a renamed decision changes the graph).
    let drg_v1 = nanobpmn_engine_core::dmn::parse_dmn(
            r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="versioned-drg" name="Versioned DRG">
              <decision id="versioned-decision" name="Versioned Decision">
                <decisionTable hitPolicy="FIRST">
                  <input id="i"><inputExpression id="ie" typeRef="string"><text>lang</text></inputExpression></input>
                  <output id="o" name="result" typeRef="string" />
                  <rule id="r1"><inputEntry id="ie1"><text>-</text></inputEntry>
                    <outputEntry id="oe1"><text>"v1"</text></outputEntry></rule>
                </decisionTable>
              </decision>
            </definitions>"##,
        )
        .expect("valid v1 DMN");
    let drg_v2 = nanobpmn_engine_core::dmn::parse_dmn(
            r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="versioned-drg" name="Versioned DRG">
              <decision id="versioned-decision" name="Versioned Decision v2">
                <decisionTable hitPolicy="FIRST">
                  <input id="i"><inputExpression id="ie" typeRef="string"><text>lang</text></inputExpression></input>
                  <output id="o" name="result" typeRef="string" />
                  <rule id="r1"><inputEntry id="ie1"><text>-</text></inputEntry>
                    <outputEntry id="oe1"><text>"v2"</text></outputEntry></rule>
                </decisionTable>
              </decision>
            </definitions>"##,
        )
        .expect("valid v2 DMN");
    let form = |schema: &str| nanobpmn_engine_core::FormResource {
        id: "versioned-form".to_string(),
        resource_name: "versioned.form".to_string(),
        schema: schema.to_string(),
        version_tag: None,
    };
    let form_v1 = form(r#"{"id":"versioned-form","type":"default","components":[]}"#);
    let form_v2 = form(
        r#"{"id":"versioned-form","type":"default","components":[{"type":"textfield","key":"who"}]}"#,
    );
    let resource = |content: &str| nanobpmn_engine_core::GenericResource {
        resource_id: "versioned.md".to_string(),
        resource_name: "versioned.md".to_string(),
        content: content.to_string(),
        version_tag: None,
    };
    let resource_v1 = resource("# v1");
    let resource_v2 = resource("# v2");

    // Deploy v1 of everything, then v2 of everything, on the deployment
    // partition (node 0). Each `apply_command` awaits its journal commit, so
    // the owner's state is durable before the seed is derived.
    let deploy = node0.engine.deploy_partition().clone();
    let (pdk1, drgk1, dk1, fk1, rk1) = deploy
        .with(move |journal| {
            let (e1, _) = journal
                .apply_command(Command::DeployResources(vec![proc_v1]))
                .expect("deploy process v1");
            let (e2, _) = journal
                .apply_command(Command::DeployDecisionRequirements(vec![drg_v1]))
                .expect("deploy DRG v1");
            let (e3, _) = journal
                .apply_command(Command::DeployForms(vec![form_v1]))
                .expect("deploy form v1");
            let (e4, _) = journal
                .apply_command(Command::DeployGenericResources(vec![resource_v1]))
                .expect("deploy resource v1");
            let find = |events: &[Event], f: &dyn Fn(&Event) -> Option<Key>| {
                events.iter().find_map(f).expect("deploy event emitted")
            };
            let pdk = find(&e1, &|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            });
            let drgk = find(&e2, &|e| match e {
                Event::DecisionRequirementsDeployed {
                    decision_requirements_key,
                    ..
                } => Some(*decision_requirements_key),
                _ => None,
            });
            let dk = find(&e2, &|e| match e {
                Event::DecisionDeployed { decision_key, .. } => Some(*decision_key),
                _ => None,
            });
            let fk = find(&e3, &|e| match e {
                Event::FormDeployed { form_key, .. } => Some(*form_key),
                _ => None,
            });
            let rk = find(&e4, &|e| match e {
                Event::GenericResourceDeployed { resource_key, .. } => Some(*resource_key),
                _ => None,
            });
            (pdk, drgk, dk, fk, rk)
        })
        .await;
    let (pdk2, drgk2, dk2, fk2, rk2) = deploy
        .with(move |journal| {
            let (e1, _) = journal
                .apply_command(Command::DeployResources(vec![proc_v2]))
                .expect("deploy process v2");
            let (e2, _) = journal
                .apply_command(Command::DeployDecisionRequirements(vec![drg_v2]))
                .expect("deploy DRG v2");
            let (e3, _) = journal
                .apply_command(Command::DeployForms(vec![form_v2]))
                .expect("deploy form v2");
            let (e4, _) = journal
                .apply_command(Command::DeployGenericResources(vec![resource_v2]))
                .expect("deploy resource v2");
            let find = |events: &[Event], f: &dyn Fn(&Event) -> Option<Key>| {
                events.iter().find_map(f).expect("deploy event emitted")
            };
            let pdk = find(&e1, &|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            });
            let drgk = find(&e2, &|e| match e {
                Event::DecisionRequirementsDeployed {
                    decision_requirements_key,
                    ..
                } => Some(*decision_requirements_key),
                _ => None,
            });
            let dk = find(&e2, &|e| match e {
                Event::DecisionDeployed { decision_key, .. } => Some(*decision_key),
                _ => None,
            });
            let fk = find(&e3, &|e| match e {
                Event::FormDeployed { form_key, .. } => Some(*form_key),
                _ => None,
            });
            let rk = find(&e4, &|e| match e {
                Event::GenericResourceDeployed { resource_key, .. } => Some(*resource_key),
                _ => None,
            });
            (pdk, drgk, dk, fk, rk)
        })
        .await;
    assert_ne!(pdk1, pdk2, "a changed process re-mints its key");
    assert_ne!(fk1, fk2, "a changed form re-mints its key");
    assert_ne!(rk1, rk2, "a changed resource re-mints its key");

    // Seed the fresh peer exactly as startup does.
    let events = node0
        .engine
        .deploy_partition()
        .with(|journal| deployment_replication_events(journal))
        .await;
    node1
        .install_replicated_deployment(events, None)
        .await
        .expect("deployment install");

    // Every historical key resolves on EVERY partition the peer owns — the
    // same resolution the deployment partition offers.
    for handle in node1.engine.all() {
        let (pv1, pv2, fv1, fv2, rv1, rv2, dv1, dv2, drgv1, drgv2) = handle
            .with(move |journal| {
                let state = journal.state();
                (
                    state.process_by_key(pdk1).map(|d| d.version),
                    state.process_by_key(pdk2).map(|d| d.version),
                    state.form_by_key(fk1).map(|f| f.version),
                    state.form_by_key(fk2).map(|f| f.version),
                    state.resource_by_key(rk1).map(|r| r.version),
                    state.resource_by_key(rk2).map(|r| r.version),
                    state.decision_by_key(dk1).map(|d| d.version),
                    state.decision_by_key(dk2).map(|d| d.version),
                    state.drg_by_key(drgk1).map(|d| d.version),
                    state.drg_by_key(drgk2).map(|d| d.version),
                )
            })
            .await;
        assert_eq!(pv1, Some(1), "process v1 key resolves on the peer");
        assert_eq!(pv2, Some(2), "process v2 key resolves on the peer");
        assert_eq!(fv1, Some(1), "form v1 key resolves on the peer");
        assert_eq!(fv2, Some(2), "form v2 key resolves on the peer");
        assert_eq!(rv1, Some(1), "resource v1 key resolves on the peer");
        assert_eq!(rv2, Some(2), "resource v2 key resolves on the peer");
        assert_eq!(dv1, Some(1), "decision v1 key resolves on the peer");
        assert_eq!(dv2, Some(2), "decision v2 key resolves on the peer");
        assert_eq!(drgv1, Some(1), "DRG v1 key resolves on the peer");
        assert_eq!(drgv2, Some(2), "DRG v2 key resolves on the peer");
    }
}

/// #720 review: a restored pre-retention (legacy) snapshot carries only the
/// latest-by-id indexes (every `*_versions` map deserializes empty), yet the
/// owner still resolves those definitions via the index fallback. The seed
/// must include them, or a freshly-seeded peer cannot resolve what the
/// owner can.
/// #720: an accumulated version history (17 x 1 MiB generic resources)
/// exceeds the peer's 16 MiB frame limit as ONE `InstallDeployment` frame.
/// The seed must be split into ordered, size-bounded batches.
#[test]
fn seed_events_are_chunked_under_frame_budget_in_order() {
    let mib = "x".repeat(1024 * 1024);
    let events: Vec<Event> = (0..17)
        .map(|i| Event::GenericResourceDeployed {
            deployment_key: 0,
            resource_key: i,
            version: i as i32 + 1,
            resource_id: "r.md".into(),
            resource_name: "r.md".into(),
            content: mib.clone(),
            version_tag: None,
        })
        .collect();
    let total: usize = events
        .iter()
        .map(|e| serde_json::to_vec(e).map_or(0, |v| v.len()))
        .sum();
    assert!(
        total > 16 * 1024 * 1024,
        "fixture must exceed the frame limit"
    );
    let batches = chunk_seed_events(events, SEED_BATCH_MAX_BYTES);
    assert!(batches.len() > 1);
    for b in &batches {
        let size = serde_json::to_vec(b).map_or(usize::MAX, |v| v.len());
        assert!(size <= SEED_BATCH_MAX_BYTES, "batch {size} over budget");
    }
    let keys: Vec<Key> = batches
        .iter()
        .flatten()
        .map(|e| match e {
            Event::GenericResourceDeployed { resource_key, .. } => *resource_key,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(
        keys,
        (0..17).collect::<Vec<Key>>(),
        "order preserved, nothing lost"
    );
    // An oversized single event still ships, alone.
    let one = chunk_seed_events(batches.concat(), 10);
    assert_eq!(one.len(), 17);
}

/// #1504 single-event expansion regression: a resource just under the
/// 16 MiB frame limit expands past it once wrapped in event metadata and
/// JSON-escaped (every `"` doubles). Admission must reject it before it
/// commits, rather than accept it and let replication retry forever.
#[test]
fn near_frame_limit_resource_is_rejected_before_replication() {
    let near = "\"".repeat(16 * 1024 * 1024 - 1024);
    let resource = nanobpmn_engine_core::GenericResource {
        resource_id: "big.md".into(),
        resource_name: "big.md".into(),
        content: near,
        version_tag: None,
    };
    let err = check_replication_event_sizes(&[], &[], &[], &[resource])
        .expect_err("near-16MiB resource must be rejected");
    assert!(err.contains("big.md") && err.contains("too large"), "{err}");

    let form = nanobpmn_engine_core::FormResource {
        id: "f".into(),
        resource_name: "f.form".into(),
        schema: "x".repeat(MAX_REPLICATED_EVENT_BYTES),
        version_tag: None,
    };
    assert!(check_replication_event_sizes(&[], &[], &[form], &[]).is_err());

    // Escaping-only overflow: raw content fits the budget, but each NUL
    // serializes as `\u0000` (6x), so the event does not. A raw-length
    // check would wrongly admit this; the serialized check must reject.
    let escaped = nanobpmn_engine_core::GenericResource {
        resource_id: "nul.md".into(),
        resource_name: "nul.md".into(),
        content: "\0".repeat(MAX_REPLICATED_EVENT_BYTES / 2),
        version_tag: None,
    };
    let err = check_replication_event_sizes(&[], &[], &[], &[escaped])
        .expect_err("escaping-expanded resource must be rejected");
    assert!(err.contains("nul.md") && err.contains("too large"), "{err}");

    // Every accepted event fits a batch, so it fits the frame on its own.
    let ok = nanobpmn_engine_core::GenericResource {
        resource_id: "ok.md".into(),
        resource_name: "ok.md".into(),
        content: "x".repeat(MAX_REPLICATED_EVENT_BYTES - 4096),
        version_tag: None,
    };
    check_replication_event_sizes(&[], &[], &[], &[ok]).expect("within budget");
}

/// #1504 aggregate bound: the live broadcast installs a deployment as ONE
/// frame per peer, so resources that each fit on their own must still be
/// rejected when they sum past the atomic-install budget.
#[test]
fn many_resources_summing_past_frame_budget_are_rejected() {
    let mk = |i: usize| nanobpmn_engine_core::GenericResource {
        resource_id: format!("r{i}.md"),
        resource_name: format!("r{i}.md"),
        content: "x".repeat(MAX_REPLICATED_EVENT_BYTES / 2),
        version_tag: None,
    };
    let two: Vec<_> = (0..2).map(mk).collect();
    check_replication_event_sizes(&[], &[], &[], &two[..1]).expect("one fits");
    let err = check_replication_event_sizes(&[], &[], &[], &two)
        .expect_err("aggregate over budget must be rejected");
    assert!(err.contains("in aggregate"), "{err}");
}

/// #1504: the deploy chokepoint rejects an oversized resource without
/// committing anything.
#[tokio::test]
async fn oversized_deploy_is_rejected_without_commit() {
    let node0 = clustered_node(0);
    let resource = nanobpmn_engine_core::GenericResource {
        resource_id: "big.md".into(),
        resource_name: "big.md".into(),
        content: "x".repeat(MAX_REPLICATED_EVENT_BYTES + 1),
        version_tag: None,
    };
    let empty = std::collections::HashMap::new();
    let err = node0
        .deploy_resources_locally_with_forms(
            Vec::new(),
            &empty,
            Vec::new(),
            &empty,
            Vec::new(),
            vec![resource],
            "<default>",
        )
        .await
        .expect_err("oversized deploy must be rejected");
    assert!(err.1.contains("too large"), "{}", err.1);
    let none = node0
        .engine
        .deploy_partition()
        .with(|journal| deployment_replication_events(journal))
        .await;
    assert!(
        !none
            .iter()
            .any(|e| matches!(e, Event::GenericResourceDeployed { .. })),
        "nothing committed"
    );
}

/// #1504 review: the live broadcast ships the whole deployment as ONE
/// atomic `InstallDeployment` frame, so a deployment whose events are each
/// in-budget but sum past it must be rejected at admission — otherwise the
/// peer's WebSocket would refuse the oversized frame and the deployment
/// would never replicate.
#[tokio::test]
async fn aggregate_oversized_deploy_is_rejected_without_commit() {
    let node0 = clustered_node(0);
    // Two resources each just under half the per-event budget: both pass
    // per-event admission, but their replicated events plus the frame
    // envelope exceed the single-frame budget in aggregate.
    let half = "x".repeat(MAX_REPLICATED_EVENT_BYTES / 2);
    let resources = vec![
        nanobpmn_engine_core::GenericResource {
            resource_id: "a.md".into(),
            resource_name: "a.md".into(),
            content: half.clone(),
            version_tag: None,
        },
        nanobpmn_engine_core::GenericResource {
            resource_id: "b.md".into(),
            resource_name: "b.md".into(),
            content: half,
            version_tag: None,
        },
    ];
    let empty = std::collections::HashMap::new();
    let err = node0
        .deploy_resources_locally_with_forms(
            Vec::new(),
            &empty,
            Vec::new(),
            &empty,
            Vec::new(),
            resources,
            "<default>",
        )
        .await
        .expect_err("an aggregate-oversized deploy must be rejected");
    assert!(err.1.contains("too large"), "{}", err.1);
    assert!(err.1.contains("aggregate"), "{}", err.1);
    let none = node0
        .engine
        .deploy_partition()
        .with(|journal| deployment_replication_events(journal))
        .await;
    assert!(
        !none
            .iter()
            .any(|e| matches!(e, Event::GenericResourceDeployed { .. })),
        "nothing committed"
    );
}

#[tokio::test]
async fn deployment_seed_includes_legacy_snapshot_latest_index_entries() {
    let node0 = clustered_node(0);
    let process = ProcessBuilder::new("legacy-proc")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    let drg = nanobpmn_engine_core::dmn::parse_dmn(
            r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="legacy-drg" name="Legacy DRG">
              <decision id="legacy-decision" name="Legacy Decision">
                <decisionTable hitPolicy="FIRST">
                  <input id="i"><inputExpression id="ie" typeRef="string"><text>x</text></inputExpression></input>
                  <output id="o" name="result" typeRef="string" />
                  <rule id="r1"><inputEntry id="ie1"><text>-</text></inputEntry>
                    <outputEntry id="oe1"><text>"ok"</text></outputEntry></rule>
                </decisionTable>
              </decision>
            </definitions>"##,
        )
        .expect("valid DMN");
    let form = nanobpmn_engine_core::FormResource {
        id: "legacy-form".to_string(),
        resource_name: "legacy.form".to_string(),
        schema: r#"{"id":"legacy-form","type":"default","components":[]}"#.to_string(),
        version_tag: None,
    };
    let resource = nanobpmn_engine_core::GenericResource {
        resource_id: "legacy.md".to_string(),
        resource_name: "legacy.md".to_string(),
        content: "# legacy".to_string(),
        version_tag: None,
    };
    let mut state = node0
        .engine
        .deploy_partition()
        .with(move |journal| {
            journal
                .apply_command(Command::DeployResources(vec![process]))
                .expect("deploy process")
                .1
                .blocking_wait();
            journal
                .apply_command(Command::DeployDecisionRequirements(vec![drg]))
                .expect("deploy DRG")
                .1
                .blocking_wait();
            journal
                .apply_command(Command::DeployForms(vec![form]))
                .expect("deploy form")
                .1
                .blocking_wait();
            journal
                .apply_command(Command::DeployGenericResources(vec![resource]))
                .expect("deploy resource")
                .1
                .blocking_wait();
            journal.state().clone()
        })
        .await;
    // Shape the state like a restored pre-retention snapshot.
    state.process_versions.clear();
    state.decision_requirements_versions.clear();
    state.decision_versions.clear();
    state.form_versions.clear();
    state.resource_versions.clear();

    let events = deployment_replication_events_from_state(&state);
    let has = |f: &dyn Fn(&Event) -> bool| events.iter().any(f);
    let pk = state.processes["legacy-proc"].key;
    let drgk = state.decision_requirements["legacy-drg"].key;
    let dk = state.decisions["legacy-decision"].key;
    let fk = state.forms["legacy-form"].key;
    let rk = state.resources["legacy.md"].key;
    assert!(has(
        &|e| matches!(e, Event::ProcessDeployed { process_definition_key, .. } if *process_definition_key == pk)
    ));
    assert!(has(
        &|e| matches!(e, Event::DecisionRequirementsDeployed { decision_requirements_key, .. } if *decision_requirements_key == drgk)
    ));
    assert!(has(
        &|e| matches!(e, Event::DecisionDeployed { decision_key, .. } if *decision_key == dk)
    ));
    assert!(has(
        &|e| matches!(e, Event::FormDeployed { form_key, .. } if *form_key == fk)
    ));
    assert!(has(
        &|e| matches!(e, Event::GenericResourceDeployed { resource_key, .. } if *resource_key == rk)
    ));
    // DRG precedes its decision.
    let drg_pos = events
            .iter()
            .position(|e| matches!(e, Event::DecisionRequirementsDeployed { decision_requirements_key, .. } if *decision_requirements_key == drgk))
            .expect("drg seeded");
    let dec_pos = events
        .iter()
        .position(
            |e| matches!(e, Event::DecisionDeployed { decision_key, .. } if *decision_key == dk),
        )
        .expect("decision seeded");
    assert!(drg_pos < dec_pos, "DRG must precede its decision");
    // Dependency order (#2284 round 9): the seed is chunked into
    // sequentially applied install batches, and DMN seed records carry no
    // deployment key, so a process could otherwise become visible in an
    // earlier batch than the decisions/forms/resources it binds. Every
    // process record must follow every resource record it may depend on.
    let first_process = events
        .iter()
        .position(|e| matches!(e, Event::ProcessDeployed { .. }))
        .expect("process seeded");
    let last_dependency = events
        .iter()
        .rposition(|e| {
            matches!(
                e,
                Event::DecisionRequirementsDeployed { .. }
                    | Event::DecisionDeployed { .. }
                    | Event::FormDeployed { .. }
                    | Event::GenericResourceDeployed { .. }
            )
        })
        .expect("dependencies seeded");
    assert!(
        last_dependency < first_process,
        "processes must be seeded after the resources they bind"
    );
}

/// Mixed-binary rolling upgrade (#2177): the deployment seed broadcast
/// reaches OLD-binary peers that cannot decode
/// `ProcessDefinitionSuspensionChanged`, so a seed for definitions that
/// were never suspended/resumed (revision 0 — nothing to converge, and a
/// revision-0 event can never override a receiver) must not carry one.
#[tokio::test]
async fn deployment_seed_omits_suspension_events_for_never_transitioned_versions() {
    let node0 = clustered_node(0);
    let process = ProcessBuilder::new("plain-proc")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    let state = node0
        .engine
        .deploy_partition()
        .with(move |journal| {
            journal
                .apply_command(Command::DeployResources(vec![process]))
                .expect("deploy process")
                .1
                .blocking_wait();
            journal.state().clone()
        })
        .await;
    let events = deployment_replication_events_from_state(&state);
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::ProcessDeployed { .. })),
        "process seeded"
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::ProcessDefinitionSuspensionChanged { .. })),
        "a never-suspended seed must stay decodable by old-binary peers"
    );
}

/// #2701: identity that was used and then emptied again (create then
/// delete) still rides the seed, so a partition that missed the delete
/// converges; never-used identity stays out of the seed.
#[test]
fn deployment_seed_syncs_identity_emptied_after_use() {
    let has_identity = |state: &nanobpmn_engine_core::State| {
        deployment_replication_events_from_state(state)
            .iter()
            .any(|e| matches!(e, Event::IdentityChanged { .. }))
    };
    let mut state = nanobpmn_engine_core::State::default();
    assert!(state.identity.is_unused());
    assert!(!has_identity(&state), "never-used identity is omitted");
    state.staged_identity_ever_used = true;
    assert!(state.identity.is_unused(), "emptied again");
    assert!(has_identity(&state), "used-then-emptied identity is synced");
}

/// #1954: a deleted version keeps riding the deployment seed (from the
/// engine's deletion archive), without its tombstone, so a replica rebuilt
/// empty can still replay a `CreateInstance` its partition log committed
/// before the deletion; the replica learns the deletion from its own log.
#[tokio::test]
async fn deployment_seed_carries_deleted_versions_without_tombstones() {
    let node0 = clustered_node(0);
    let build = |end: &str| {
        ProcessBuilder::new("deleted-proc")
            .start_event("s")
            .end_event(end)
            .connect("s", end)
            .build()
            .expect("valid process")
    };
    let (v1, v2) = (build("e1"), build("e2"));
    let state = node0
        .engine
        .deploy_partition()
        .with(move |journal| {
            for process in [v1, v2] {
                journal
                    .apply_command(Command::DeployResources(vec![process]))
                    .expect("deploy process")
                    .1
                    .blocking_wait();
            }
            let v2_key = journal.state().processes["deleted-proc"].key;
            journal
                .apply_command(Command::DeleteResource {
                    resource_key: v2_key,
                    distributed: None,
                    attempt: 0,
                    delete_history: false,
                })
                .expect("delete v2")
                .1
                .blocking_wait();
            journal.state().clone()
        })
        .await;
    let v2_key = *state
        .deleted_resource_archive
        .processes
        .keys()
        .next()
        .expect("the deleted version is archived");
    assert!(state.process_by_key(v2_key).is_none(), "v2 is not live");
    let events = deployment_replication_events_from_state(&state);
    assert!(
            events.iter().any(|e| matches!(
                e,
                Event::ProcessDeployed { process_definition_key, .. } if *process_definition_key == v2_key
            )),
            "the deleted version rides the seed"
        );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::ResourceDeleted { .. })),
        "tombstones never ride the out-of-log seed"
    );

    // A fresh replica seeded with it resolves the deleted version, and
    // the log's deletion copy then removes it; a replica that already
    // holds the tombstone ignores the seeded version.
    let mut fresh = Journal::in_memory_partition(1);
    fresh
        .install_deployment(&events)
        .expect("deployment install");
    assert!(fresh.engine().state().process_by_key(v2_key).is_some());
    fresh
        .apply_command(Command::DeleteResource {
            resource_key: v2_key,
            distributed: Some(nanobpmn_engine_core::DeletedResourceKind::Process),
            attempt: 0,
            delete_history: false,
        })
        .expect("deletion copy applies")
        .1
        .blocking_wait();
    assert!(fresh.engine().state().process_by_key(v2_key).is_none());
    fresh
        .install_deployment(&events)
        .expect("deployment install");
    assert!(
        fresh.engine().state().process_by_key(v2_key).is_none(),
        "the tombstone keeps a re-seed from resurrecting it"
    );
}

/// #2284 round 12: a reconciliation split into several install batches
/// must never publish a suspended version before its suspension, or a
/// create between batch commits starts it. The seed leads with every
/// suspension record, so the first batch carries them all.
#[tokio::test]
async fn deployment_seed_emits_suspension_before_any_definition() {
    let node0 = clustered_node(0);
    let process = ProcessBuilder::new("susp-proc")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    let state = node0
        .engine
        .deploy_partition()
        .with(move |journal| {
            journal
                .apply_command(Command::DeployResources(vec![process]))
                .expect("deploy process")
                .1
                .blocking_wait();
            let key = journal
                .state()
                .latest_active_process("susp-proc")
                .expect("deployed")
                .key;
            journal
                .apply_command(Command::SetProcessDefinitionSuspension {
                    process_definition_key: key,
                    suspended: true,
                })
                .expect("suspend")
                .1
                .blocking_wait();
            journal.state().clone()
        })
        .await;
    let events = deployment_replication_events_from_state(&state);
    let susp = events
        .iter()
        .position(|e| matches!(e, Event::ProcessDefinitionSuspensionChanged { .. }))
        .expect("suspension seeded");
    let first_def = events
        .iter()
        .position(|e| matches!(e, Event::ProcessDeployed { .. }))
        .expect("process seeded");
    assert!(
        susp < first_def,
        "suspension must precede definitions: {events:?}"
    );
    // Even at the tightest per-record batching, the suspension's batch is
    // published no later than the definition's.
    let batches = crate::raft::chunk_install_deployment(events, 1);
    let batch_of = |f: &dyn Fn(&Event) -> bool| {
        batches
            .iter()
            .position(|b| b.events.iter().any(f))
            .expect("present")
    };
    let s = batch_of(&|e| matches!(e, Event::ProcessDefinitionSuspensionChanged { .. }));
    let d = batch_of(&|e| matches!(e, Event::ProcessDeployed { .. }));
    assert!(s <= d, "suspension batch {s} after definition batch {d}");
}

/// #1467 finding F1 (reworked in #1338): every journal SHARES one spill
/// store, so a sweep built from only ONE partition's live set scans the
/// whole store and deletes the OTHER partition's live rows. The GC must run
/// once over the UNION of every hosted partition's live set. This drives
/// the defect directly: two partitions' journals share a store; partition
/// 1's live instance is cold-spilled; a sweep scoped to partition 0 alone
/// must not delete partition 1's row — and the node-scoped sweep must reap
/// partition 0's orphan while preserving it.
#[tokio::test]
async fn node_scoped_gc_never_deletes_another_partitions_live_rows() {
    let store = Arc::new(varspill::VarSpillStore::open(None).expect("in-memory store"));

    // Two partitions, one shared store (the production layout).
    let mut j0 = Journal::in_memory_partition(0);
    j0.set_cold_spill(Arc::clone(&store), 1, 0);
    let mut j1 = Journal::in_memory_partition(1);
    j1.set_cold_spill(Arc::clone(&store), 1, 0);

    // Partition 0: an orphan (a row whose instance is gone — its terminal
    // eviction forget was lost to a crash) and a live parked instance.
    let orphan0 = deploy_and_create(&mut j0);
    let live0 = deploy_and_create(&mut j0);
    // Partition 1: a live parked instance.
    let live1 = deploy_and_create(&mut j1);
    assert_eq!(j0.force_cold_spill_all(), 2);
    assert_eq!(j1.force_cold_spill_all(), 1);
    // Simulate the crash window for orphan0: it rehydrates ALONE (the
    // activation takes only its job) and completes (its terminal event is
    // journaled), but the node dies BEFORE the eviction forget reaches the
    // store. Capture its cold row BEFORE the rehydration forget drops it,
    // so we can restore exactly the row a real crash leaves behind. live0
    // stays cold (never activated), so its row must survive.
    let orphan0_row = store
        .try_get_cold(orphan0)
        .unwrap()
        .expect("orphan row present");
    let jobs = j0.activate_jobs("demo-work", "w", 1, 1_000, 0);
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        jobs[0].instance_key, orphan0,
        "the oldest instance activates first"
    );
    j0.apply_command(Command::complete_job(jobs[0].key))
        .unwrap()
        .1
        .blocking_wait();
    // Crash here: the terminal eviction forget is lost; re-write the row.
    store.put_cold(orphan0, &orphan0_row).unwrap();
    assert!(store.try_get_cold(orphan0).unwrap().is_some());
    assert!(
        store.try_get_cold(live0).unwrap().is_some(),
        "live0 is still cold (never activated)"
    );

    let mut server = build_server_in_memory(vec![j0, j1], cluster::Topology::single(2));
    server.spill_config = Some(SpillConfig {
        store: Arc::clone(&store),
        var: None,
        cold: Some((1, 0)),
    });

    // The node-scoped sweep: each hosted partition sweeps the shared store
    // through its OWN engine actor (the single-writer fence), and each
    // sweep's delete is bounded to keys that partition minted — so
    // partition 0's fenced sweep reaps partition 0's orphan, partition 1's
    // fenced sweep finds nothing of its own, and NEITHER can touch the
    // other partition's live row. What matters is the end state: the
    // orphan is gone and BOTH partitions' live rows survive.
    let collected = server.gc_offheap_orphans_once().await;
    assert!(collected >= 1, "the orphan row is reaped");
    assert!(
        store.try_get_cold(orphan0).unwrap().is_none(),
        "the orphaned cold row is reaped"
    );
    assert!(
        store.try_get_cold(live0).unwrap().is_some(),
        "partition 0's live row survives"
    );
    assert!(
        store.try_get_cold(live1).unwrap().is_some(),
        "partition 1's live row survives the shared-store sweep (the #1467 defect)"
    );
}

/// #1467 finding F2 (reworked in #1338): in Raft mode the sweep must run
/// only AFTER bootstrap — a follower replica's engine is hosted by
/// `raft_bootstrap` (its durable snapshot restored synchronously inside
/// `bootstrap_member`), so a sweep that ran before it would miss the
/// replica's live instances and reap their rows. This drives the ordering
/// directly: a replica engine is registered in `raft_replicas` (as
/// bootstrap would), and the node-scoped sweep must union ITS live set too.
#[tokio::test]
async fn node_scoped_gc_includes_raft_replica_engines_live_sets() {
    let store = Arc::new(varspill::VarSpillStore::open(None).expect("in-memory store"));

    // This node owns partition 0 and REPLICATES partition 1 (a follower).
    let mut owned = Journal::in_memory_partition(0);
    owned.set_cold_spill(Arc::clone(&store), 1, 0);
    let mut replica = Journal::in_memory_partition(1);
    replica.set_cold_spill(Arc::clone(&store), 1, 0);

    // The replica (restored from its durable snapshot during bootstrap)
    // holds a live instance whose cold row is in the shared store.
    let replica_live = deploy_and_create(&mut replica);
    assert_eq!(replica.force_cold_spill_all(), 1);
    assert!(store.try_get_cold(replica_live).unwrap().is_some());

    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 2,
        replication_factor: 2,
    };
    let mut server = build_server_in_memory(vec![owned], topology);
    server.spill_config = Some(SpillConfig {
        store: Arc::clone(&store),
        var: None,
        cold: Some((1, 0)),
    });
    // As raft_bootstrap would: host the follower replica engine.
    let replica_handle = DeepthiHandle::spawn(replica, 1, None);
    server
        .raft_replicas
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(1, replica_handle);

    let collected = server.gc_offheap_orphans_once().await;
    assert_eq!(collected, 0, "nothing is orphaned");
    assert!(
        store.try_get_cold(replica_live).unwrap().is_some(),
        "the replica partition's live row survives (the sweep ran after its engine was hosted)"
    );
}

/// #1661: a restarted multi-node leader whose enabling `SetLenientCompletion`
/// entry was compacted into its snapshot holds the replicated flag ONLY in
/// recovered state. Starting Raft must install the outbound requirement from
/// that state before any transfer, so the snapshot can never be streamed to
/// a legacy peer ahead of the periodic requirement sync.
#[tokio::test]
async fn raft_start_installs_feature_requirement_from_recovered_state() {
    use nano_falcon_protocol::cluster_join::FEATURE_REPLICATED_LENIENT_COMPLETION as F;
    let mut journal = Journal::in_memory();
    let _applied = journal
        .apply_command_at(Command::SetLenientCompletion { lenient: true }, 1)
        .expect("apply");
    assert!(journal.engine().replicated_lenient_completion());
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    assert!(
        !server.peers.requires_feature(F),
        "precondition: no tick has synced the requirement yet"
    );
    let _transport = server.raft_transport_for_start().await;
    assert!(
        server.peers.requires_feature(F),
        "Raft start must derive the requirement from recovered state"
    );
}

/// PR #1670 review: a node whose recovered state holds (or ever held) a
/// cluster variable must require `cluster-variables-v1` from every peer,
/// even after every variable was deleted, so an incompatible binary can
/// neither join nor be streamed the retained log/snapshot.
#[tokio::test]
async fn raft_start_requires_cluster_variables_from_recovered_state() {
    use nano_falcon_protocol::cluster_join::FEATURE_CLUSTER_VARIABLES as F;
    let mut journal = Journal::in_memory();
    journal
        .apply_command_at(
            Command::CreateClusterVariable {
                tenant_id: None,
                name: "x".into(),
                value: nanobpmn_engine_core::Value::Int(1),
                kind: Default::default(),
                metadata: Default::default(),
                distributed: false,
            },
            1,
        )
        .expect("create")
        .1
        .blocking_wait();
    journal
        .apply_command_at(
            Command::DeleteClusterVariable {
                tenant_id: None,
                name: "x".into(),
                distributed: false,
            },
            2,
        )
        .expect("delete")
        .1
        .blocking_wait();
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    assert!(!server.peers.requires_feature(F), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(F));
    assert_eq!(server.required_cluster_features().await, Some(vec![F]));
}

/// PR #1944 review: a node whose recovered state has EVER buffered a
/// message must require `message-buffering-v1` from every peer after
/// restart/compaction (the AppendEntries-only gate cannot see compacted
/// entries), even once the buffer is empty again.
#[tokio::test]
async fn raft_start_requires_message_buffering_from_recovered_state() {
    use nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_BUFFERING as F;
    let mut journal = Journal::in_memory();
    journal
        .apply_command_at(
            Command::CorrelateMessage {
                message_name: "m".into(),
                correlation_key: "k".into(),
                variables: Default::default(),
                business_id: None,
                message_key: None,
                time_to_live: Some(60_000),
                message_id: None,
                deadline: None,
            },
            1,
        )
        .expect("buffer")
        .1
        .blocking_wait();
    assert!(
        journal.engine().message_buffering_ever_used(),
        "precondition"
    );
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    assert!(!server.peers.requires_feature(F), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(F));
    assert_eq!(server.required_cluster_features().await, Some(vec![F]));
}

/// #2047 review: a partition whose recovered (e.g. snapshot-only) state
/// carries the `event-gateway-runtime-v1` latch holds gateway-owned state
/// a legacy peer cannot run, so the shared scan must require the feature
/// before transport start — not only the AppendEntries capability check.
#[tokio::test]
async fn raft_start_requires_event_gateway_runtime_from_recovered_state() {
    use nano_falcon_protocol::cluster_join::FEATURE_EVENT_GATEWAY_RUNTIME as F;
    let mut journal = Journal::in_memory();
    journal.set_event_gateway_runtime(true);
    let def = ProcessBuilder::new("evt")
        .start_event("start")
        .event_based_gateway("gw")
        .message_intermediate_catch_event("onM1", "M1", "=key")
        .message_intermediate_catch_event("onM2", "M2", "=key")
        .end_event("end")
        .connect("start", "gw")
        .connect("gw", "onM1")
        .connect("gw", "onM2")
        .connect("onM1", "end")
        .connect("onM2", "end")
        .build()
        .expect("def");
    journal
        .apply_command_at(Command::DeployProcess(def), 1)
        .expect("deploy")
        .1
        .blocking_wait();
    let mut vars = std::collections::BTreeMap::new();
    vars.insert("key".to_string(), Value::Str("k".into()));
    journal
        .apply_command_at(Command::create_instance_with("evt", vars), 2)
        .expect("create")
        .1
        .blocking_wait();
    assert!(
        journal.engine().event_gateway_runtime_latched(),
        "precondition"
    );
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    assert!(!server.peers.requires_feature(F), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(F));
    assert_eq!(server.required_cluster_features().await, Some(vec![F]));
}

/// #1986: an idle led partition proposes an activation entry exactly when
/// a cluster-wide capability gate is open and its latch is unrecorded.
#[test]
fn capability_activation_is_due_only_for_an_open_unrecorded_gate() {
    let l = |bits: u8| CapabilityLatches {
        remote_buffered_delivery: bits & 1 != 0,
        message_correlation_ack_v2: bits & 2 != 0,
    };
    for latch in 0u8..4 {
        for gate in 0u8..4 {
            assert_eq!(
                capability_activation_due(l(latch), l(gate)),
                gate & !latch != 0,
                "latches {latch:02b} gates {gate:02b}"
            );
        }
    }
    // Already activated: never a perpetual no-op proposal.
    assert!(!capability_activation_due(l(3), l(3)));
    assert!(l(3).all_recorded());
    assert!(!l(1).all_recorded());
}

/// #1949 cluster-wide capability gate (ADR 0066), non-Raft path: a
/// multi-node cluster keeps remote ack-paced delivery OFF while any member
/// is not known to advertise `message-correlation-ack-v1` (here: both
/// peers unreachable, i.e. unknown — fails closed); a single node is on.
#[tokio::test]
async fn remote_buffered_delivery_gate_fails_closed_on_an_unknown_member() {
    let multi = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 2,
        replication_factor: 1,
    };
    let peers = peer::PeerSet::new(multi.clone());
    assert!(!remote_buffered_delivery_gate(&multi, &peers).await);
    assert!(!event_gateway_runtime_gate(&multi, &peers).await);
    let single = cluster::Topology {
        node_id: 0,
        peers: vec!["http://127.0.0.1:1".to_string()],
        num_partitions: 2,
        replication_factor: 1,
    };
    let peers = peer::PeerSet::new(single.clone());
    assert!(remote_buffered_delivery_gate(&single, &peers).await);
    assert!(event_gateway_runtime_gate(&single, &peers).await);
}

/// #1949: a node whose recovered state has EVER sent an ack-paced remote
/// buffered delivery must require `message-correlation-ack-v1` from every
/// peer after restart/compaction — the AppendEntries-only gate cannot see
/// compacted entries, and the snapshot carries `awaiting_ack` state a
/// legacy peer would silently drop.
#[tokio::test]
async fn raft_start_requires_message_correlation_ack_from_recovered_state() {
    use nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK as F;
    let journal = Journal::in_memory_from_events(
        0,
        vec![Event::RemoteMessageCorrelation {
            subscription_key: 1,
            message_key: 2,
            instance_key: 3,
            element_instance_key: 4,
            element_id: "catch".into(),
            kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
            variables: Default::default(),
            delivery_key: 5,
            ack_partition: Some(0),
        }],
    );
    assert!(
        journal.engine().message_correlation_ack_ever_used(),
        "precondition"
    );
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    assert!(!server.peers.requires_feature(F), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(F));
    assert_eq!(server.required_cluster_features().await, Some(vec![F]));
}

/// #2037: a node whose recovered state recorded the
/// `message-correlation-ack-v2` latch must require v2 from every peer
/// after restart/compaction — its log carries v2 ack output.
#[tokio::test]
async fn raft_start_requires_message_correlation_ack_v2_from_recovered_state() {
    use nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK_V2 as F;
    let journal = Journal::in_memory_from_events(
        0,
        vec![Event::MessageCorrelationAckV2Activated { partition: 0 }],
    );
    assert!(
        journal.engine().message_correlation_ack_v2_required(),
        "precondition"
    );
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    assert!(!server.peers.requires_feature(F), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(F));
    assert_eq!(server.required_cluster_features().await, Some(vec![F]));
}

/// #2387 review: a node recovering a mid-stage deployment install unit
/// (the staging buffer is only in its snapshot/state, not in any entry
/// AppendEntries will re-ship) re-establishes the sticky
/// `staged-deployment-install-v1` requirement before Raft start / peer
/// admission, so a pre-staging peer is never handed a snapshot whose
/// staging buffer it would silently drop.
#[tokio::test]
async fn raft_start_requires_staged_install_from_recovered_staging_buffer() {
    use nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL as F;
    let journal = Journal::in_memory_from_events(
        0,
        vec![Event::DeploymentInstallStaged {
            records: Vec::new(),
            unit: 7,
            seq: 0,
            marked: false,
        }],
    );
    assert!(
        journal.engine().deployment_install_staging_pending(),
        "precondition"
    );
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    assert!(!server.peers.requires_feature(F), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(F));
    assert_eq!(server.required_cluster_features().await, Some(vec![F]));
}

/// #2387 review: staging is one-way. An unreachable member makes
/// `all_peers_support` false, which must NOT downgrade an upgraded
/// cluster (staging already required) to piecemeal `Publish` batches;
/// without the requirement (never upgraded) an unknown peer still yields
/// the unstaged format.
#[tokio::test]
async fn staged_install_stays_enabled_while_a_peer_is_unreachable() {
    use nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL as F;
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(
        vec![Journal::in_memory_from_events(0, Vec::new())],
        topology,
    );
    server.peers.fail_node(1).await;
    assert!(!server.peers.all_peers_support(F).await, "precondition");
    assert_eq!(server.staged_install_enabled().await, Ok(false));
    server.peers.require_feature(F).await;
    assert!(server.staged_install_enabled().await == Ok(true));
}

/// #2387 adversarial review: the staged-install latch survives a restart.
/// A recovered journal whose staged unit already committed (buffer empty)
/// still requires staging, so a leader restarted while a peer is down
/// keeps staging oversized installs instead of downgrading to `Publish`.
#[tokio::test]
async fn staged_install_stays_enabled_after_restart_with_drained_buffer() {
    use nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL as F;
    let journal = Journal::in_memory_from_events(
        0,
        vec![
            Event::DeploymentInstallStaged {
                records: Vec::new(),
                unit: 7,
                seq: 0,
                marked: false,
            },
            Event::DeploymentInstallStagingCleared {},
        ],
    );
    assert!(
        !journal.engine().deployment_install_staging_pending(),
        "precondition: buffer drained"
    );
    assert!(journal.engine().deployment_install_staging_ever_used());
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    server.peers.fail_node(1).await;
    assert!(!server.peers.requires_feature(F), "precondition");
    assert!(!server.peers.all_peers_support(F).await, "precondition");
    assert!(server.staged_install_enabled().await == Ok(true));
    assert!(server.peers.requires_feature(F));
}

/// #2279 review: the owner re-checks peer support before latching the
/// sticky resource-deletion requirements, so a deletion forwarded by an
/// older gateway (bypassing the gateway preflight) is refused 503 and
/// never drops links to peers that cannot decode it.
#[tokio::test]
async fn delete_resource_local_checks_peer_support_before_latching() {
    use nano_falcon_protocol::cluster_join::{
        FEATURE_RESOURCE_DELETION as F, FEATURE_RESOURCE_DELETION_FENCE as FF,
    };
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![Journal::in_memory()], topology);
    let err = server
        .delete_resource_local(7, None, false)
        .await
        .expect_err("unsupported cluster must refuse");
    assert_eq!(err.0, 503, "{err:?}");
    assert!(!server.peers.requires_feature(F));
    assert!(!server.peers.requires_feature(FF));
}

/// #2614 rolling upgrade: a variables-bearing job failure is refused 503
/// (before any proposal or apply) while a peer lacks failure-variable
/// support; a bare failure is never gated; a fully upgraded cluster
/// accepts it.
#[tokio::test]
async fn fail_job_variables_gate_on_peer_capability() {
    use nano_falcon_protocol::cluster_join::FEATURE_FAIL_JOB_VARIABLES as F;
    let topology = || cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server.peers.seed_link_with_features(node, &[]).await;
    }
    assert!(server.fail_job_variables_cluster_ready(false).await.is_ok());
    let err = server
        .fail_job_variables_cluster_ready(true)
        .await
        .expect_err("legacy peers must refuse failure variables");
    assert_eq!(err.0, 503, "{err:?}");
    let mut vars = std::collections::BTreeMap::new();
    vars.insert("x".to_string(), Value::Int(1));
    match server
        .fail_job_for_stream_with_lease(7, None, 1, String::new(), 0, vars)
        .await
    {
        Err((status, detail)) => assert_eq!(status, 503, "{detail}"),
        Ok(_) => panic!("stream path is gated too"),
    }

    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server.peers.seed_link_with_features(node, &[F]).await;
    }
    assert!(server.fail_job_variables_cluster_ready(true).await.is_ok());
}

/// #2751 rolling upgrade (mixed-version deployment): a deployment holding a
/// receive task is refused 503 on the deploy owner (before any proposal or
/// apply, so nothing a legacy peer cannot decode reaches the log) while a
/// peer lacks `receive-task-v1`; a deployment without one, including a
/// `messageRef`-less pass-through receive task, is never gated; a fully
/// upgraded cluster accepts it.
#[tokio::test]
async fn receive_task_deployment_gate_on_peer_capability() {
    use nano_falcon_protocol::cluster_join::FEATURE_RECEIVE_TASK as F;
    let topology = || cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let model = |id: &str, message_ref: &str| {
        nanobpmn_engine_core::bpmn::parse_bpmn(&format!(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:message id="M" name="go"><bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements></bpmn:message>
            <bpmn:process id="{id}"><bpmn:startEvent id="s" /><bpmn:receiveTask id="r" {message_ref}/>
            <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="r" /></bpmn:process></bpmn:definitions>"#
        ))
        .unwrap()
        .remove(0)
    };
    let waiting = model("waiting", r#"messageRef="M" "#);
    let inert = model("inert", "");
    assert!(waiting.carries_receive_task());
    assert!(!inert.carries_receive_task());
    let names = std::collections::HashMap::new();

    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server.peers.seed_link_with_features(node, &[]).await;
    }
    assert!(
        server
            .receive_task_cluster_ready(std::slice::from_ref(&inert))
            .await
            .is_ok()
    );
    let err = server
        .deploy_resources_locally(vec![waiting.clone()], &names, Vec::new(), &names, "")
        .await
        .expect_err("legacy peers must refuse a receive-task deployment");
    assert_eq!(err.0, DEPLOY_RECEIVE_TASK_UNAVAILABLE, "{err:?}");
    assert_eq!(deploy_error_status(err.0), 503, "retryable");
    let applied = server
        .engine_handle_for(0)
        .expect("hosted")
        .with(|j| Ok::<_, ()>(j.engine().receive_task_required()))
        .await
        .unwrap();
    assert!(!applied, "nothing was applied on partition 0");

    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server.peers.seed_link_with_features(node, &[F]).await;
    }
    assert!(server.receive_task_cluster_ready(&[waiting]).await.is_ok());
}

/// #2702: a 409 identity rejection keeps the engine's own class, never
/// one re-guessed from the command. Updating a mapping rule to a claim
/// another rule already uses is an update, yet the engine rejects it
/// `ALREADY_EXISTS` (as Camunda does); a protected default role is
/// `INVALID_STATE`.
#[tokio::test]
async fn identity_409_carries_the_engine_rejection_class() {
    use nanobpm_gateway_rest::models;
    let server = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    let caller: RestCaller = None;
    let rule = |id: &str, value: &str| -> Option<models::MappingRuleCreateRequest> {
        Some(
            serde_json::from_value(serde_json::json!({
                "mappingRuleId": id, "name": id,
                "claimName": "group", "claimValue": value,
            }))
            .expect("create body"),
        )
    };
    for (id, value) in [("first", "a"), ("second", "b")] {
        server
            .create_mapping_rule_impl(&caller, &rule(id, value))
            .await
            .expect("created");
    }
    let title = |p: models::ProblemDetail| {
        serde_json::to_value(p).expect("problem")["title"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    };

    let path: models::UpdateMappingRulePathParams =
        serde_json::from_value(serde_json::json!({"mapping_rule_id": "second"})).expect("path");
    let update: Option<models::MappingRuleUpdateRequest> = Some(
        serde_json::from_value(serde_json::json!({
            "name": "second", "claimName": "group", "claimValue": "a",
        }))
        .expect("update body"),
    );
    let err = server
        .update_mapping_rule_impl(&caller, &path, &update)
        .await
        .expect_err("the claim is taken");
    assert_eq!(title(err.clone()), "ALREADY_EXISTS");
    // The response the router serves: 409, as Camunda's GatewayErrorMapper.
    use nanobpm_gateway_rest::apis::{mapping_rule, role};
    assert!(matches!(
            crate::identity_api::respond::<mapping_rule::UpdateMappingRuleResponse>(Err(err)),
            Ok(mapping_rule::UpdateMappingRuleResponse::Status409_AnotherMappingRuleAlreadyUsesThisClaim(_))
        ));

    // A default role is protected: the engine's INVALID_STATE.
    server
        .apply_identity_command(nanobpmn_engine_core::identity::IdentityCommand::Initialize(
            Default::default(),
        ))
        .await
        .expect("initialized");
    let role: models::DeleteRolePathParams = serde_json::from_value(
        serde_json::json!({"role_id": nanobpmn_engine_core::identity::ADMIN_ROLE_ID}),
    )
    .expect("path");
    let err = server
        .delete_role_impl(&caller, &role)
        .await
        .expect_err("a default role cannot be deleted");
    assert_eq!(title(err.clone()), "INVALID_STATE");
    assert!(matches!(
        crate::identity_api::respond::<role::DeleteRoleResponse>(Err(err)),
        Ok(role::DeleteRoleResponse::Status409_TheRoleIsADefaultRoleAndCannotBeDeleted(_))
    ));
}

/// #2702 review: an identity command whose partition-0 proposal times
/// out has an unknown outcome, so it is refused 500 (not the retryable
/// 503) with a message that does not invite a blind retry.
#[tokio::test]
async fn identity_owner_timeout_is_ambiguous_not_retryable() {
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 1,
        replication_factor: 1,
    };
    let mut server = build_server_in_memory(vec![Journal::in_memory()], topology);
    // Hold the owner pipeline so the owner task cannot finish before the
    // deadline, whatever the schedule.
    let pipeline = server.deploy_pipeline.clone().lock_owned().await;
    server.resource_deletion_proposal_limit = std::time::Duration::from_millis(50);
    let init = nanobpmn_engine_core::identity::IdentityCommand::Initialize(Default::default());
    match server.apply_identity_command(init).await {
        Err((status, detail, kind)) => {
            assert_eq!(status, IDENTITY_AMBIGUOUS_STATUS, "{detail}");
            assert_eq!(status, 500);
            assert!(kind.is_none());
            assert!(!detail.contains("; retry"), "{detail}");
            assert!(detail.contains("outcome unknown"), "{detail}");
        }
        Ok(_) => panic!("a held pipeline must time out"),
    }
    // The timed-out caller did not cancel the owner: once the pipeline
    // is free the command still commits (a later Initialize is a no-op).
    drop(pipeline);
    // The tokio mutex is FIFO: once this lock is ours, the owner task
    // queued before it has finished.
    drop(server.deploy_pipeline.clone().lock_owned().await);
    let initialized = server
        .engine_handle_for(0)
        .expect("hosted")
        .with(|j| Ok::<_, ()>(!j.engine().state().identity.is_unused()))
        .await
        .expect("read");
    assert!(initialized, "the timed-out command still commits");
}

/// #2701 rolling upgrade: an identity command (initialization included)
/// is refused 503 before any proposal while a peer lacks identity; a
/// fully upgraded cluster accepts it.
#[tokio::test]
async fn identity_gates_on_peer_capability() {
    use nano_falcon_protocol::cluster_join::FEATURE_IDENTITY as F;
    let topology = || cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server.peers.seed_link_with_features(node, &[]).await;
    }
    let init = nanobpmn_engine_core::identity::IdentityCommand::Initialize(Default::default());
    let err = server
        .identity_cluster_ready(&init)
        .await
        .expect_err("legacy peers must refuse identity");
    assert_eq!(err.0, 503, "{err:?}");
    assert!(
        identity_init::bootstrap_retryable(err.0),
        "the bootstrap waits"
    );
    match server.apply_identity_command(init.clone()).await {
        Err((status, detail, _)) => assert_eq!(status, 503, "{detail}"),
        Ok(_) => panic!("the identity write path is gated"),
    }
    assert!(
        server
            .engine_handle_for(0)
            .expect("hosted")
            .with(|j| Ok::<_, ()>(j.engine().state().identity.is_unused()))
            .await
            .unwrap(),
        "nothing was applied"
    );

    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server.peers.seed_link_with_features(node, &[F]).await;
    }
    assert!(server.identity_cluster_ready(&init).await.is_ok());
    // #2827: the enforcement policy also needs every peer to support it.
    let policy = nanobpmn_engine_core::identity::IdentityCommand::SetEnforcementPolicy(
        nanobpmn_engine_core::identity::authz::AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        },
    );
    let err = server
        .identity_cluster_ready(&policy)
        .await
        .expect_err("identity-only peers must refuse the policy");
    assert_eq!(err.0, 503, "{err:?}");
    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server
            .peers
            .seed_link_with_features(
                node,
                &[
                    F,
                    nano_falcon_protocol::cluster_join::FEATURE_AUTHZ_ENFORCEMENT_POLICY,
                ],
            )
            .await;
    }
    assert!(server.identity_cluster_ready(&policy).await.is_ok());
}

/// #2805: without Raft, an identity change a peer missed (its link failed
/// after the capability gate passed) is redelivered, as partition 0's
/// current whole state, until the peer acknowledges. Before the fix the
/// single-shot broadcast logged the failure and the peer never converged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_raft_identity_change_is_redelivered_until_acknowledged() {
    let (n0, n1) = crate::subscription_placement_tests::two_node_cluster().await;
    assert!(!n0.deploys_through_raft(), "precondition: no Raft");
    // A link that advertises every feature (the gate passes) but whose
    // requests all fail: the broadcast to node 1 is lost.
    n0.peers
        .seed_link_with_features(
            1,
            nano_falcon_protocol::cluster_join::LOCAL_CLUSTER_FEATURES,
        )
        .await;
    let init = nanobpmn_engine_core::identity::IdentityCommand::Initialize(Default::default());
    let events = n0.apply_identity_command(init).await.expect("commits");
    assert!(!events.is_empty());
    let initialized_on = |node: &ServerImpl, p: u64| {
        let handle = node.engine_handle_for(p).expect("hosted");
        async move {
            handle
                .with(|j| Ok::<_, ()>(j.engine().state().identity.initialized))
                .await
                .unwrap_or(false)
        }
    };
    assert!(initialized_on(&n0, 0).await);
    assert!(
        !initialized_on(&n1, 1).await,
        "precondition: node 1 missed the change"
    );
    // Node 1 becomes reachable again: the next dial reaches it.
    n0.peers.drop_link(1).await;
    let mut converged = false;
    for _ in 0..200 {
        if initialized_on(&n1, 1).await && initialized_on(&n1, 3).await {
            converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        converged,
        "node 1 converges on the redelivered identity state"
    );
}

/// Applies `command` on this server's partition `p`.
async fn apply_on_partition(server: &ServerImpl, p: u64, command: Command) {
    server
        .engine_handle_for(p)
        .expect("partition hosted")
        .with(move |journal| journal.apply_synced(command).map(|_| ()))
        .await
        .expect("command applies");
}

/// Deploys a minimal process on partition 0 and returns its definition
/// key: `BeginResourceDeletion` rejects unknown keys (#2447 review).
async fn deploy_on_zero(server: &ServerImpl, id: &'static str) -> Key {
    server
        .engine_handle_for(0)
        .expect("partition hosted")
        .with(move |journal| {
            let process = nanobpmn_engine_core::ProcessBuilder::new(id)
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .expect("valid process");
            journal.apply_synced(Command::DeployProcess(process))?;
            Ok::<_, nanobpmn_engine_core::EngineError>(
                journal
                    .engine()
                    .state()
                    .latest_active_process(id)
                    .map(|p| p.key)
                    .expect("deployed"),
            )
        })
        .await
        .expect("deploy applies")
}

async fn fenced_on(server: &ServerImpl, p: u64, key: Key) -> Option<u64> {
    server
        .engine_handle_for(p)
        .expect("partition hosted")
        .with(move |journal| journal.engine().state().deletion_fence_held_attempt(key))
        .await
}

/// Whether partition 0's release outbox still owes any record.
async fn release_owed(server: &ServerImpl) -> bool {
    server
        .engine_handle_for(0)
        .expect("partition hosted")
        .with(|journal| !journal.engine().state().deletion_release_outbox.is_empty())
        .await
}

fn single_node(num_partitions: u64) -> cluster::Topology {
    cluster::Topology {
        node_id: 0,
        peers: vec!["http://127.0.0.1:1".to_string()],
        num_partitions,
        replication_factor: 1,
    }
}

/// #2447 review: a single-partition server fences partition 0 too, so an
/// attempt a crash left open (Begin committed, no decision) must still
/// be aborted by recovery rather than block creation for good.
#[tokio::test]
async fn single_partition_recovery_aborts_an_orphaned_deletion_attempt() {
    let server = build_server_in_memory(vec![Journal::in_memory_partition(0)], single_node(1));
    let key = deploy_on_zero(&server, "orphaned").await;
    apply_on_partition(
        &server,
        0,
        Command::BeginResourceDeletion { resource_key: key },
    )
    .await;
    assert_eq!(fenced_on(&server, 0, key).await, Some(1));
    assert!(server.leads_deployment_partition());
    assert_eq!(server.reconcile_resource_deletion_attempts().await, 1);
    assert_eq!(fenced_on(&server, 0, key).await, None);
}

async fn apply_logged(
    server: &ServerImpl,
    p: u64,
    command: Command,
    log: &mut Vec<Event>,
) -> Vec<Event> {
    let events = server
        .engine_handle_for(p)
        .expect("partition hosted")
        .with(move |journal| journal.apply_synced(command))
        .await
        .expect("command applies");
    log.extend(events.iter().cloned());
    events.to_vec()
}

async fn release_outbox_bytes(server: &ServerImpl) -> String {
    server
        .engine_handle_for(0)
        .expect("partition hosted")
        .with(|journal| {
            let state = journal.engine().state();
            serde_json::to_string(&(
                &state.deletion_release_outbox,
                &state.deletion_fence_released,
                &state.deletion_fenced_resources,
            ))
            .expect("serializes")
        })
        .await
}

/// Deploys on partition 0 through `apply_logged`, returning the key.
async fn deploy_logged(server: &ServerImpl, id: &'static str, log: &mut Vec<Event>) -> Key {
    let process = nanobpmn_engine_core::ProcessBuilder::new(id)
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    apply_logged(server, 0, Command::DeployProcess(process), log)
        .await
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .expect("deployed")
}

/// #2447 review regression: partition 1 still holds attempt 1's fence
/// (its release was lost) while partition 0's watermark has moved on to
/// attempt 2. The owed release in the durable outbox is the monotone
/// release through 2, which lifts the older fence; the record is then
/// acknowledged and dropped, and another resource's in-flight attempt is
/// never touched.
#[tokio::test]
async fn outbox_release_through_watermark_lifts_an_older_held_fence() {
    let server = build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        single_node(2),
    );
    let mut log = Vec::new();
    let k77 = deploy_logged(&server, "aborted", &mut log).await;
    let k88 = deploy_logged(&server, "in_flight", &mut log).await;
    let begin = |k| Command::BeginResourceDeletion { resource_key: k };
    let fence = |k, release, attempt| Command::FenceResourceDeletion {
        resource_key: k,
        release,
        attempt,
    };
    apply_logged(&server, 0, begin(k77), &mut log).await;
    apply_on_partition(&server, 1, fence(k77, false, 1)).await;
    apply_logged(&server, 0, fence(k77, true, 1), &mut log).await;
    apply_logged(&server, 0, begin(k77), &mut log).await;
    apply_logged(&server, 0, fence(k77, true, 2), &mut log).await;
    apply_logged(&server, 0, begin(k88), &mut log).await;
    apply_on_partition(&server, 1, fence(k88, false, 1)).await;
    assert_eq!(fenced_on(&server, 1, k77).await, Some(1));

    assert_eq!(server.drain_resource_deletion_release_outbox().await, 1);
    assert_eq!(fenced_on(&server, 1, k77).await, None);
    assert_eq!(fenced_on(&server, 1, k88).await, Some(1), "in flight: kept");
    // Drained: a repeat pass delivers and acknowledges nothing.
    assert_eq!(server.drain_resource_deletion_release_outbox().await, 0);
}

/// #2486: under a saturated deploy pipeline (a deployment or deletion
/// always in flight, so the recovery pass never gets the pipeline), a
/// committed release must still be delivered: the reconciler tick drains
/// the outbox first, and the fence lifts within one bounded pass.
#[tokio::test]
async fn committed_release_lifts_within_a_bound_under_a_saturated_pipeline() {
    let server = build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        single_node(2),
    );
    let mut log = Vec::new();
    let k = deploy_logged(&server, "contended", &mut log).await;
    apply_logged(
        &server,
        0,
        Command::BeginResourceDeletion { resource_key: k },
        &mut log,
    )
    .await;
    apply_on_partition(
        &server,
        1,
        Command::FenceResourceDeletion {
            resource_key: k,
            release: false,
            attempt: 1,
        },
    )
    .await;
    apply_logged(
        &server,
        0,
        Command::FenceResourceDeletion {
            resource_key: k,
            release: true,
            attempt: 1,
        },
        &mut log,
    )
    .await;
    assert_eq!(fenced_on(&server, 1, k).await, Some(1));

    // Saturate the pipeline, and park a reconcile pass on it: the
    // release retry must not wait behind either.
    let busy = server.deploy_pipeline.clone().lock_owned().await;
    // Drive the production registration (no direct drain or retry-loop
    // call), so dropping the retry loop from it, or re-coupling it to the
    // reconcile tick, turns this red.
    let loops = server.spawn_background_reconcilers(std::time::Duration::from_millis(10), true);
    let lifted = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        // Wait for the acknowledgement too, not just the lifted fence:
        // aborting a pass between delivery and its ack would leave the
        // record owed and make the final assertion scheduling-dependent.
        while fenced_on(&server, 1, k).await.is_some() || release_owed(&server).await {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    for l in &loops {
        l.abort();
    }
    assert!(
        lifted.is_ok(),
        "a committed release must not wait for a free deploy pipeline"
    );
    assert!(
        server.deploy_pipeline.try_lock().is_err(),
        "the fence lifted while the pipeline stayed held"
    );
    assert_eq!(server.drain_resource_deletion_release_outbox().await, 0);
    drop(busy);
}

/// #2486 review: drain passes are serialized, so a pass started while
/// another is in flight waits for it instead of interleaving its outbox
/// snapshot (and tracker observation) with the other's.
#[tokio::test]
async fn release_drain_passes_are_serialized() {
    let server = build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        single_node(2),
    );
    let in_flight = server.release_drain.clone().lock_owned().await;
    let second = {
        let server = server.clone();
        tokio::spawn(async move { server.drain_resource_deletion_release_outbox().await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!second.is_finished(), "overlapping pass must wait");
    drop(in_flight);
    let done = tokio::time::timeout(std::time::Duration::from_secs(5), second).await;
    assert!(matches!(done, Ok(Ok(0))));
}

/// #2486 review: only an ack that emitted `ResourceDeletionReleaseAcked`
/// for this exact record retires its delay clock; a no-op ack (the
/// watermark advanced during delivery) or another record's ack does not.
#[test]
fn release_ack_confirmation_requires_the_matching_event() {
    let acked = |k, t| Event::ResourceDeletionReleaseAcked {
        partition: 0,
        resource_key: k,
        target: t,
        through: 1,
        tombstone: false,
    };
    assert!(release_ack_confirmed(&[acked(7, 1)], 7, 1));
    assert!(!release_ack_confirmed(&[], 7, 1), "no-op ack");
    assert!(!release_ack_confirmed(&[acked(7, 2)], 7, 1), "other target");
    assert!(
        !release_ack_confirmed(&[acked(8, 1)], 7, 1),
        "other resource"
    );
}

/// #2486: the release-delay tracker starts a record's clock when it is
/// first seen owed, keeps it across passes, reports the oldest owed age,
/// forgets records acknowledged elsewhere and reports the delay on ack.
#[test]
fn release_delay_tracker_measures_owed_time() {
    let t0 = std::time::Instant::now();
    let s = std::time::Duration::from_secs;
    let mut tracker = ReleaseDelayTracker::default();
    assert_eq!(tracker.observe(&[(7, 1)], t0), s(0));
    assert_eq!(tracker.observe(&[(7, 1), (8, 2)], t0 + s(3)), s(3));
    assert_eq!(tracker.oldest(t0 + s(4)), s(4));
    assert_eq!(tracker.acked((7, 1), t0 + s(4)), Some(s(4)));
    assert_eq!(tracker.oldest(t0 + s(4)), s(1), "only (8, 2) left");
    assert_eq!(tracker.acked((7, 1), t0 + s(5)), None, "acked once");
    // (8, 2) acknowledged by another leader: forgotten.
    assert_eq!(tracker.observe(&[], t0 + s(6)), s(0));
    assert_eq!(tracker.acked((8, 2), t0 + s(7)), None);
    // Leadership lost and regained: the time away is not owed time.
    assert_eq!(tracker.observe(&[(9, 1)], t0 + s(8)), s(0));
    tracker.reset();
    assert_eq!(tracker.observe(&[(9, 1)], t0 + s(100)), s(0));
    assert_eq!(tracker.acked((9, 1), t0 + s(101)), Some(s(1)));
    // The final ack leaves nothing owed: the gauge republishes zero.
    assert_eq!(tracker.oldest(t0 + s(101)), s(0));
}

/// #2447 review regression: the journal applies an entry to engine
/// state before its write is durable, so the outbox snapshot can hold a
/// decision whose persistence failed. The drain must not deliver such a
/// record: with partition 0's writer gone, partition 1's fence stays held
/// and the record stays owed, so no remote partition acts on a decision
/// partition 0 could lose on restart.
#[tokio::test]
async fn outbox_is_not_delivered_until_partition_zero_is_durable() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-2447-outbox-barrier-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 2,
        replication_factor: 1,
    };
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 2, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);
    let mut log = Vec::new();
    let k = deploy_logged(&server, "undurable_abort", &mut log).await;
    apply_logged(
        &server,
        0,
        Command::BeginResourceDeletion { resource_key: k },
        &mut log,
    )
    .await;
    apply_on_partition(
        &server,
        1,
        Command::FenceResourceDeletion {
            resource_key: k,
            release: false,
            attempt: 1,
        },
    )
    .await;
    apply_logged(
        &server,
        0,
        Command::FenceResourceDeletion {
            resource_key: k,
            release: true,
            attempt: 1,
        },
        &mut log,
    )
    .await;
    assert_eq!(fenced_on(&server, 1, k).await, Some(1));
    server
        .engine_handle_for(0)
        .expect("single node hosts all")
        .with(|j| j.kill_writer())
        .await;

    assert_eq!(server.drain_resource_deletion_release_outbox().await, 0);
    assert_eq!(
        fenced_on(&server, 1, k).await,
        Some(1),
        "a release must not outrun partition 0's durability"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #2447: the release owed to a target partition that is down stays
/// queued in partition 0's committed outbox; a new deployment-partition
/// leader that replays the same log (a leadership change mid-drain)
/// holds a byte-identical outbox and, once the target is reachable
/// again, delivers and acknowledges it.
#[tokio::test]
async fn outbox_survives_a_down_target_and_a_leader_change_mid_drain() {
    // The first owner hosts partition 0 only; partition 1's node is down.
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:1".to_string(),
        ],
        num_partitions: 2,
        replication_factor: 1,
    };
    let first = build_server_in_memory(vec![Journal::in_memory_partition(0)], topology);
    let mut log = Vec::new();
    let key = deploy_logged(&first, "orders", &mut log).await;
    apply_logged(
        &first,
        0,
        Command::BeginResourceDeletion { resource_key: key },
        &mut log,
    )
    .await;
    let abort = Command::FenceResourceDeletion {
        resource_key: key,
        release: true,
        attempt: 1,
    };
    apply_logged(&first, 0, abort, &mut log).await;
    assert!(first.leads_deployment_partition());
    assert_eq!(
        first.drain_resource_deletion_release_outbox().await,
        0,
        "target down"
    );
    assert_eq!(
        first.drain_resource_deletion_release_outbox().await,
        0,
        "still down"
    );
    let owed = release_outbox_bytes(&first).await;
    assert!(
        owed.contains(&key.to_string()),
        "the release stays owed: {owed}"
    );

    // A new leader replays partition 0's log and reaches partition 1,
    // which still holds the attempt's fence.
    let second = build_server_in_memory(
        vec![
            Journal::in_memory_from_events(0, log),
            Journal::in_memory_partition(1),
        ],
        single_node(2),
    );
    assert_eq!(
        release_outbox_bytes(&second).await,
        owed,
        "replicas byte-identical"
    );
    apply_on_partition(
        &second,
        1,
        Command::FenceResourceDeletion {
            resource_key: key,
            release: false,
            attempt: 1,
        },
    )
    .await;
    assert_eq!(fenced_on(&second, 1, key).await, Some(1));
    assert_eq!(second.drain_resource_deletion_release_outbox().await, 1);
    assert_eq!(fenced_on(&second, 1, key).await, None);
    assert_eq!(second.drain_resource_deletion_release_outbox().await, 0);
}

/// #2447: a deciding deletion queues the deletion copy each other
/// partition is owed; draining tombstones the target (which also ends
/// its fence) and acknowledges it, and a tombstoned target is never
/// re-sent anything.
#[tokio::test]
async fn outbox_delivers_owed_tombstones() {
    let server = build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        single_node(2),
    );
    let mut log = Vec::new();
    let key = deploy_logged(&server, "deleted", &mut log).await;
    apply_logged(
        &server,
        0,
        Command::BeginResourceDeletion { resource_key: key },
        &mut log,
    )
    .await;
    apply_on_partition(
        &server,
        1,
        Command::FenceResourceDeletion {
            resource_key: key,
            release: false,
            attempt: 1,
        },
    )
    .await;
    let decide = Command::DeleteResource {
        resource_key: key,
        distributed: None,
        attempt: 1,
        delete_history: false,
    };
    apply_logged(&server, 0, decide, &mut log).await;
    assert_eq!(server.drain_resource_deletion_release_outbox().await, 1);
    let tombstoned = server
        .engine_handle_for(1)
        .expect("hosted")
        .with(move |j| j.engine().state().deleted_resources.contains_key(&key))
        .await;
    assert!(tombstoned);
    assert_eq!(fenced_on(&server, 1, key).await, None);
    assert_eq!(server.drain_resource_deletion_release_outbox().await, 0);
}

/// #2447 review: a node that does not own the deployment partition never
/// runs recovery or keeps retrying an abort it cannot log.
#[tokio::test]
async fn a_node_off_the_deployment_partition_does_not_drive_attempts() {
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 2,
        replication_factor: 1,
    };
    let server = build_server_in_memory(vec![Journal::in_memory_partition(1)], topology);
    assert!(!server.leads_deployment_partition());
    assert_eq!(server.reconcile_resource_deletion_attempts().await, 0);
    assert_eq!(server.drain_resource_deletion_release_outbox().await, 0);
}

/// #2387 review: a failed partition-0 latch proposal must NOT yield
/// "stage" (staging without a durable latch is unrecoverable after a
/// partition-0-only leader restarts); it fails so the install defers.
#[test]
fn staged_install_decision_fails_closed_on_latch_failure() {
    let err = (503, "no leader".to_string());
    assert_eq!(
        super::staged_install_decision(true, Err(err.clone())),
        Err(err)
    );
    assert_eq!(super::staged_install_decision(true, Ok(())), Ok(true));
    assert_eq!(super::staged_install_decision(false, Ok(())), Ok(false));
}

/// #2387 human decision: the staged-install latch is a replicated
/// partition-0 record, so a node that hosts ONLY the deployment partition
/// (no target partition, hence no `DeploymentInstallStaged` history)
/// recovers it after a restart and keeps staging while a peer is down.
#[tokio::test]
async fn staged_install_stays_enabled_after_restart_from_partition_zero_latch() {
    use nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL as F;
    let journal = Journal::in_memory_from_events(
        0,
        vec![Event::DeploymentInstallStagingActivated { partition: 0 }],
    );
    assert!(journal.engine().deployment_install_staging_ever_used());
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    server.peers.fail_node(1).await;
    assert!(!server.peers.requires_feature(F), "precondition");
    assert!(!server.peers.all_peers_support(F).await, "precondition");
    assert!(server.staged_install_enabled().await == Ok(true));
    assert!(server.peers.requires_feature(F));
    assert_eq!(server.required_cluster_features().await, Some(vec![F]));
}

/// #2280 review: in a mixed-version group a legacy replica drops the
/// `deleteHistory` intent and its `ResourceDeleted` diverges the replica
/// digest, so the owner refuses a `deleteHistory` deletion (503) unless
/// every peer records the intent, and never latches that requirement for
/// it; a recovered intent re-derives the sticky requirement.
#[tokio::test]
async fn delete_history_intent_is_gated_on_peer_support_and_recovered() {
    use nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_HISTORY_INTENT as H;
    let topology = || cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    use nano_falcon_protocol::cluster_join::{
        FEATURE_RESOURCE_DELETION as F, FEATURE_RESOURCE_DELETION_FENCE as FF,
    };
    // Peers on the #2279 binary: they decode `ResourceDeleted` and the
    // fence, but drop the `deleteHistory` intent. Only the new gate can
    // refuse here — the pre-existing deletion/fence check passes.
    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server.peers.seed_link_with_features(node, &[F, FF]).await;
    }
    assert!(
        server.resource_deletion_cluster_ready(false).await.is_ok(),
        "a plain deletion must not be refused by the history-intent gate"
    );
    let err = server
        .resource_deletion_cluster_ready(true)
        .await
        .expect_err("deleteHistory against legacy peers must be refused");
    assert_eq!(err.0, 503, "{err:?}");
    let err = server
        .delete_resource_local(7, None, true)
        .await
        .expect_err("unsupported cluster must refuse");
    assert_eq!(err.0, 503, "{err:?}");
    assert!(!server.peers.requires_feature(H));
    assert!(!server.peers.requires_feature(F));
    assert!(!server.peers.requires_feature(FF));
    // Once every peer records the intent, the gate admits it.
    for node in [1, 2] {
        server
            .peers
            .seed_link_with_features(node, &[F, FF, H])
            .await;
    }
    assert!(server.resource_deletion_cluster_ready(true).await.is_ok());

    let journal = Journal::in_memory_from_events(
        0,
        vec![Event::ResourceDeleted {
            resource_key: 7,
            kind: nanobpmn_engine_core::DeletedResourceKind::Process,
            delete_history: true,
        }],
    );
    assert!(
        journal
            .engine()
            .resource_deletion_history_intent_ever_used(),
        "precondition"
    );
    let server = build_server_in_memory(vec![journal], topology());
    assert!(!server.peers.requires_feature(H), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(H));
}

/// #1954 review: a node recovering persisted resource-deletion tombstones
/// re-establishes the sticky `resource-deletion-v1` requirement before
/// Raft start / peer admission, so an older peer is never admitted and
/// handed a seed carrying `ResourceDeleted` it cannot decode.
#[tokio::test]
async fn raft_start_requires_resource_deletion_from_recovered_tombstones() {
    use nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION as F;
    let journal = Journal::in_memory_from_events(
        0,
        vec![Event::ResourceDeleted {
            resource_key: 7,
            kind: nanobpmn_engine_core::DeletedResourceKind::Form,
            delete_history: false,
        }],
    );
    assert!(
        journal.engine().resource_deletion_ever_used(),
        "precondition"
    );
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![journal], topology);
    assert!(!server.peers.requires_feature(F), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(F));
    assert_eq!(server.required_cluster_features().await, Some(vec![F]));
}

/// #2660: a node whose recovered state ever recorded a chunked fan-out
/// continuation re-establishes the sticky `fanout-bounds-v1` requirement
/// before Raft start / peer admission, even after the continuation
/// cleared, so a pre-#2578 peer is never admitted and handed a snapshot
/// whose `pending_fanouts` it would silently drop.
#[tokio::test]
async fn raft_start_requires_fanout_bounds_from_a_recovered_fanout_latch() {
    use nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BOUNDS as F;
    let continuation = nanobpmn_engine_core::FanoutContinuation::CancelInstance {
        instance_key: 7,
        operation_reference: None,
    };
    let journal = Journal::in_memory_from_events(
        0,
        vec![
            Event::FanoutContinuationRecorded {
                partition: 0,
                key: 7,
                continuation,
            },
            Event::FanoutContinuationCleared {
                partition: 0,
                key: 7,
            },
        ],
    );
    assert!(journal.engine().state().pending_fanouts.is_empty());
    // Snapshot-only restart: compaction covered the cleared continuation.
    let mut restarted = Journal::in_memory();
    restarted
        .restore_engine_from_snapshot(journal.engine_snapshot())
        .expect("restore");
    assert!(
        restarted.engine().fanout_continuations_required(),
        "precondition: the latch survives the snapshot"
    );
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![restarted], topology);
    assert!(!server.peers.requires_feature(F), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(F));
    assert_eq!(server.required_cluster_features().await, Some(vec![F]));
}

/// #2827 review: a node restarted from a snapshot whose policy-bearing
/// entries were compacted away re-establishes the sticky
/// `authz-enforcement-policy-v1` requirement (from the policy in the
/// recovered state) before Raft start / peer admission, so an older
/// identity-capable peer is never admitted and handed a snapshot whose
/// enforcement policy it would silently drop.
#[tokio::test]
async fn raft_start_requires_enforcement_policy_from_a_snapshot_only_recovery() {
    use nano_falcon_protocol::cluster_join::{
        FEATURE_AUTHZ_ENFORCEMENT_POLICY as EP, FEATURE_IDENTITY as ID,
    };
    let journal = Journal::in_memory_from_events(
        0,
        vec![Event::IdentityChanged {
            revision: 0,
            record: nanobpmn_engine_core::identity::IdentityRecord::EnforcementPolicySet(
                nanobpmn_engine_core::identity::authz::AuthorizationPolicy {
                    authorizations_enabled: true,
                    multi_tenancy_checks_enabled: false,
                },
            ),
        }],
    );
    // Snapshot-only restart: compaction covered the policy entry.
    let mut restarted = Journal::in_memory();
    restarted
        .restore_engine_from_snapshot(journal.engine_snapshot())
        .expect("restore");
    assert!(
        restarted.engine().enforcement_policy_required(),
        "precondition: the policy survives the snapshot"
    );
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![restarted], topology);
    assert!(!server.peers.requires_feature(EP), "precondition");
    let _transport = server.raft_transport_for_start().await;
    assert!(server.peers.requires_feature(EP));
    assert_eq!(server.required_cluster_features().await, Some(vec![ID, EP]));
}

/// #1661 review finding: the requirement probe runs on the partition-recovery
/// path BEFORE a failed actor is replaced, so a DEAD engine actor must yield
/// `None` (unknown — join admission fails closed) instead of panicking the
/// recovery supervisor via `with()`; and Raft start must not panic either.
#[tokio::test]
async fn required_features_probe_is_unknown_not_panic_on_a_dead_actor() {
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
    };
    let server = build_server_in_memory(vec![Journal::in_memory()], topology);
    assert_eq!(server.required_cluster_features().await, Some(Vec::new()));
    let handle = server.engine_handle_for(0).expect("partition 0 hosted");
    handle.spawn_job(|_journal| panic!("kill the engine actor"));
    // Bounded by wall time, not iterations: under full-suite load the
    // actor thread's unwind can take well over a second to be observed.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while handle.is_alive() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(!handle.is_alive(), "precondition: actor is dead");
    assert_eq!(server.required_cluster_features().await, None);
    let _transport = server.raft_transport_for_start().await;
}

/// #1479 review finding: when a hosted partition's recovery FAILS at boot
/// (a Raft `bootstrap_member` error — e.g. its durable snapshot failed to
/// restore — after `replica_engine_for` already registered the fresh,
/// empty engine), that partition's live set is not authoritative: sweeping
/// with it would reap the partition's rows, including legacy spill payloads
/// a successful later restart still needs. The node-wide sweep must SKIP
/// itself (retaining every row) until the next boot retries recovery.
#[tokio::test]
async fn node_scoped_gc_skips_the_sweep_when_a_partitions_recovery_failed() {
    let store = Arc::new(varspill::VarSpillStore::open(None).expect("in-memory store"));

    let mut j0 = Journal::in_memory_partition(0);
    j0.set_cold_spill(Arc::clone(&store), 1, 0);
    let live0 = deploy_and_create(&mut j0);
    assert_eq!(j0.force_cold_spill_all(), 1);
    // A crash-orphaned row whose owning partition failed to recover: no
    // hosted engine references it, so an unguarded sweep would reap it.
    // Seed it in a HOSTED-but-EMPTY partition (1) — a partition whose
    // recovered live set is legitimately empty, exactly the state a failed
    // recovery leaves behind — so the orphan key is DISTINCT from every
    // live key: seeding it in partition 0 would collide with `live0` (both
    // journals mint the same first key) and the test would pass even
    // without the guard, because the normal sweep preserves that live key
    // (#1479 review finding).
    //
    // The scratch instance must be TERMINAL in its engine, not merely
    // dropped: `deploy_and_create` leaves it Active in the scratch engine's
    // hot state, and the spilled cold index then keeps its key in the
    // scratch journal's live set — so even an UNGUARDED sweep preserves
    // the row and the test cannot detect a missing latch. Drive the crash
    // window exactly as the storage crate's crash-orphan test does:
    // capture the cold row, cancel the instance (its eviction forget drops
    // the row), then re-write the row the crash left behind — the terminal
    // instance's key is now in NO live set, so only the latch keeps the
    // row alive.
    let failed_partition_orphan = {
        let mut scratch = Journal::in_memory_partition(1);
        scratch.set_cold_spill(Arc::clone(&store), 1, 0);
        let key = deploy_and_create(&mut scratch);
        assert_eq!(scratch.force_cold_spill_all(), 1);
        let orphan_row = store
            .try_get_cold(key)
            .unwrap()
            .expect("cold row present before the cancel");
        scratch
            .apply_command(Command::cancel_instance(key))
            .unwrap()
            .1
            .blocking_wait();
        assert!(
            store.try_get_cold(key).unwrap().is_none(),
            "the cancel's eviction forget dropped the row"
        );
        store.put_cold(key, &orphan_row).unwrap();
        key
    };
    assert_ne!(
        failed_partition_orphan, live0,
        "the orphan must be a distinct key, or the test cannot detect an unguarded sweep"
    );

    // Partition 1 is hosted but EMPTY (its recovered live set is
    // legitimately empty — as a failed recovery would leave it), so only
    // the recovery-failure latch keeps its orphaned row alive. Its journal
    // still attaches the shared cold store (a hosted partition always
    // does), so an unguarded sweep WOULD enumerate and reap the orphan.
    let mut j1 = Journal::in_memory_partition(1);
    j1.set_cold_spill(Arc::clone(&store), 1, 0);
    let mut server = build_server_in_memory(
        vec![j0, j1],
        cluster::Topology {
            node_id: 0,
            peers: vec!["http://127.0.0.1:1".to_string()],
            num_partitions: 2,
            replication_factor: 1,
        },
    );
    server.spill_config = Some(SpillConfig {
        store: Arc::clone(&store),
        var: None,
        cold: Some((1, 0)),
    });
    // As raft_bootstrap does when hosting a member fails.
    server.gc_recovery_incomplete.store(true, Ordering::Relaxed);

    let collected = server.gc_offheap_orphans_once().await;
    assert_eq!(collected, 0, "the sweep skipped itself");
    assert!(
        store
            .try_get_cold(failed_partition_orphan)
            .unwrap()
            .is_some(),
        "the unrecovered partition's row is retained for the next boot"
    );
    assert!(
        store.try_get_cold(live0).unwrap().is_some(),
        "the recovered partition's live row is untouched"
    );
}

/// #1479 review finding: with `NANOBPMN_RECLAIM_HANDOFF=1` an owned
/// partition is hosted by the DEFERRED hosting loop (after the incumbent
/// probe), whose error branch must set the SAME `gc_recovery_incomplete`
/// latch the non-deferred loop sets — a failure opening the Raft log there
/// leaves the partition's recovery incomplete while its rows sit in the
/// shared store, and an unlatched sweep would reap them. This drives the
/// latch's effect directly: a deferred-owned partition's orphan row is in
/// the store, the latch is set as the deferred error branch does, and the
/// node-wide sweep must skip itself even though every hosted engine's live
/// set is authoritative for its own partition.
#[tokio::test]
async fn node_scoped_gc_skips_the_sweep_when_a_deferred_owned_partitions_hosting_failed() {
    let store = Arc::new(varspill::VarSpillStore::open(None).expect("in-memory store"));

    // This node owns partitions 0 and 1. Partition 1's deferred hosting
    // (NANOBPMN_RECLAIM_HANDOFF=1) FAILED, so its engine was never
    // recovered: only its crash-orphaned cold row remains in the store.
    let mut j0 = Journal::in_memory_partition(0);
    j0.set_cold_spill(Arc::clone(&store), 1, 0);
    let live0 = deploy_and_create(&mut j0);
    assert_eq!(j0.force_cold_spill_all(), 1);
    let deferred_partition_orphan = {
        let mut scratch = Journal::in_memory_partition(1);
        scratch.set_cold_spill(Arc::clone(&store), 1, 0);
        let key = deploy_and_create(&mut scratch);
        assert_eq!(scratch.force_cold_spill_all(), 1);
        // Terminal in the scratch engine (see the recovery-failure test
        // above): otherwise its key stays in the scratch live set and even
        // an unguarded sweep preserves the row. Capture the cold row,
        // cancel (the eviction forget drops it), then re-write the row the
        // crash left behind.
        let orphan_row = store
            .try_get_cold(key)
            .unwrap()
            .expect("cold row present before the cancel");
        scratch
            .apply_command(Command::cancel_instance(key))
            .unwrap()
            .1
            .blocking_wait();
        store.put_cold(key, &orphan_row).unwrap();
        key
    };
    assert_ne!(
        deferred_partition_orphan, live0,
        "the orphan must be a distinct key, or the test cannot detect an unguarded sweep"
    );

    // Partition 1 is hosted but EMPTY (its deferred hosting failed before
    // any recovery ran, so its live set is empty), and its journal attaches
    // the shared cold store as a hosted partition always does — so an
    // UNGUARDED sweep would enumerate partition 1's band and reap the
    // orphan. Hosting it requires a two-partition topology: with
    // `num_partitions == 1` the sweep never visits partition 1 and the
    // band-bounded partition-0 sweep cannot reach the row, so the test
    // would pass even without the latch (#1479 review finding).
    let mut j1 = Journal::in_memory_partition(1);
    j1.set_cold_spill(Arc::clone(&store), 1, 0);
    let mut server = build_server_in_memory(
        vec![j0, j1],
        cluster::Topology {
            node_id: 0,
            peers: vec!["http://127.0.0.1:1".to_string()],
            num_partitions: 2,
            replication_factor: 1,
        },
    );
    server.spill_config = Some(SpillConfig {
        store: Arc::clone(&store),
        var: None,
        cold: Some((1, 0)),
    });
    // As the deferred hosting loop's error branch does (NANOBPMN_RECLAIM_HANDOFF=1).
    server.gc_recovery_incomplete.store(true, Ordering::Relaxed);

    let collected = server.gc_offheap_orphans_once().await;
    assert_eq!(collected, 0, "the sweep skipped itself");
    assert!(
        store
            .try_get_cold(deferred_partition_orphan)
            .unwrap()
            .is_some(),
        "the deferred-owned partition's row is retained for the next boot"
    );
    assert!(
        store.try_get_cold(live0).unwrap().is_some(),
        "the recovered partition's live row is untouched"
    );
}

#[test]
fn retry_until_ok_retries_transient_failures_then_returns_without_dropping() {
    // The read-model exporter must never drop a batch on a transient store
    // write failure (SQLite `database is locked`) — dropping desyncs the
    // projection from the durable journal irrecoverably. Assert the retry
    // combinator re-attempts until success, sleeps once per failure (never
    // after success), and surfaces the eventual value.
    use std::cell::Cell;
    let calls = Cell::new(0u32);
    let retries = Cell::new(0u32);
    let sleeps = Cell::new(0u32);

    let out = retry_until_ok(
        || {
            let n = calls.get() + 1;
            calls.set(n);
            // Fail twice (as a transient lock would), then succeed.
            if n < 3 {
                Err("database is locked")
            } else {
                Ok(42u32)
            }
        },
        |attempt, _e: &str| {
            retries.set(retries.get() + 1);
            assert_eq!(
                attempt,
                retries.get(),
                "attempt count is 1-based and monotonic"
            );
        },
        |_backoff| sleeps.set(sleeps.get() + 1),
    );

    assert_eq!(
        out, 42,
        "the eventual Ok value is returned, batch not dropped"
    );
    assert_eq!(calls.get(), 3, "op invoked until it succeeded");
    assert_eq!(retries.get(), 2, "on_retry fired once per failure");
    assert_eq!(
        sleeps.get(),
        2,
        "backoff slept per failure, never after success"
    );
}

#[test]
fn spill_default_scales_with_memory_limit() {
    // 65% of the limit, above the floor.
    let limit = 8 * 1024 * 1024 * 1024; // 8 GiB
    assert_eq!(spill_default_from_limit(limit), limit / 100 * 65);

    // 200 MiB -> 65% = 130 MiB, still above the 128 MiB floor.
    let small = 200 * 1024 * 1024;
    assert_eq!(spill_default_from_limit(small), small / 100 * 65);

    // 100 MiB -> 65% = 65 MiB, floored to 128 MiB but capped at the limit.
    let tiny = 100 * 1024 * 1024;
    assert_eq!(spill_default_from_limit(tiny), tiny);

    // Large host: watermark is a big fraction, so spill stays dormant under
    // a normal working set.
    let big = 64 * 1024 * 1024 * 1024; // 64 GiB
    assert_eq!(spill_default_from_limit(big), big / 100 * 65);
    assert!(spill_default_from_limit(big) > MIN_SPILL_HIGH_BYTES);
}

#[test]
fn activation_policy_parses_explicit_values() {
    use ActivationPolicy::*;
    // Explicit values resolve the same regardless of replication mode.
    for mode in [ReplicationMode::Quorum, ReplicationMode::LeaderDurable] {
        assert_eq!(parse_activation_policy(Some("1"), mode), Always);
        assert_eq!(parse_activation_policy(Some("true"), mode), Always);
        assert_eq!(parse_activation_policy(Some("quorum"), mode), Always);
        assert_eq!(parse_activation_policy(Some(" ON "), mode), Always);
        assert_eq!(parse_activation_policy(Some("digest"), mode), Digest);
        assert_eq!(parse_activation_policy(Some("Auto"), mode), Auto);
        assert_eq!(parse_activation_policy(Some("0"), mode), LeaderLocal);
        assert_eq!(parse_activation_policy(Some("off"), mode), LeaderLocal);
        assert_eq!(
            parse_activation_policy(Some("leader-local"), mode),
            LeaderLocal
        );
        // Unrecognised -> conservative off switch (leader-local).
        assert_eq!(parse_activation_policy(Some("banana"), mode), LeaderLocal);
    }
}

#[test]
fn activation_policy_default_is_mode_dependent() {
    use ActivationPolicy::*;
    // Unset: quorum auto-tunes; leader-durable stays leader-local.
    assert_eq!(parse_activation_policy(None, ReplicationMode::Quorum), Auto);
    assert_eq!(
        parse_activation_policy(None, ReplicationMode::LeaderDurable),
        LeaderLocal
    );
}

#[test]
fn activation_policy_structural_flags() {
    use ActivationPolicy::*;
    // Digest broadcast runs under digest and auto (both can go leader-local).
    assert!(Digest.broadcasts_lease_digest());
    assert!(Auto.broadcasts_lease_digest());
    assert!(!Always.broadcasts_lease_digest());
    assert!(!LeaderLocal.broadcasts_lease_digest());
    // Followers must run lenient completion for every policy except Always.
    assert!(!Always.may_be_leader_local());
    assert!(LeaderLocal.may_be_leader_local());
    assert!(Digest.may_be_leader_local());
    assert!(Auto.may_be_leader_local());
}

#[test]
fn spill_floor_scales_and_stays_below_low() {
    // 64 GiB host: floor ~10% (6.4 GiB) — well below the 65% pressure band and
    // its 7/8 low-water, so a growth reclaim to the floor bounds a burst far
    // under the OOM guard.
    let big = 64 * 1024 * 1024 * 1024;
    let high = spill_default_from_limit(big);
    let low = high / 8 * 7;
    let floor = spill_floor_from_limit(big, low);
    assert_eq!(floor, big / 100 * SPILL_FLOOR_FRACTION_PCT);
    assert!(floor < low, "floor must sit below the low-water band");
    assert!(floor >= MIN_SPILL_FLOOR_BYTES);

    // Tiny limit: the 10% fraction underflows the 256 MiB floor, but the
    // clamp to low/2 keeps the two bands from inverting.
    let tiny = 1024 * 1024 * 1024; // 1 GiB
    let low_t = spill_default_from_limit(tiny) / 8 * 7;
    let floor_t = spill_floor_from_limit(tiny, low_t);
    assert!(floor_t <= low_t / 2);
    assert!(floor_t >= 1);

    // Reserve is a smaller fraction of the limit (the free-memory guard).
    assert_eq!(
        spill_reserve_from_limit(big),
        big / 100 * SPILL_RESERVE_FRACTION_PCT
    );
}

#[test]
fn mem_watermark_default_scales_with_memory_limit() {
    // 80% of the limit, above the floor.
    let limit = 8 * 1024 * 1024 * 1024; // 8 GiB
    assert_eq!(
        mem_watermark_default_from_limit(limit),
        limit / 100 * MEM_WATERMARK_FRACTION_PCT
    );

    // 64 GiB host: 80% = ~51 GiB, well above the floor and below the limit,
    // so a normal working set never sheds while a runaway burst does.
    let big = 64 * 1024 * 1024 * 1024;
    let wm = mem_watermark_default_from_limit(big);
    assert_eq!(wm, big / 100 * MEM_WATERMARK_FRACTION_PCT);
    assert!(wm > MIN_MEM_WATERMARK_BYTES);
    assert!(wm < big);

    // Tiny limit: 80% below the 256 MiB floor -> floored, but never above
    // the limit itself.
    let tiny = 128 * 1024 * 1024; // 128 MiB
    assert_eq!(mem_watermark_default_from_limit(tiny), tiny);
}

#[test]
fn pipeline_bytes_watermark_default_scales_and_clamps() {
    // 64 GiB host: 8% = ~5.1 GiB, clamped to the 8 GiB ceiling? No — 8% of
    // 64 GiB is 5.12 GiB, within [512 MiB, 8 GiB], so it passes through.
    let big = 64 * 1024 * 1024 * 1024;
    let wm = pipeline_bytes_watermark_default_from_limit(big);
    assert_eq!(wm, big / 100 * PIPELINE_BYTES_FRACTION_PCT);
    assert!((MIN_PIPELINE_BYTES..=MAX_PIPELINE_BYTES).contains(&wm));
    // Far below the coarse OOM watermark (80% of RAM), so the two rails are
    // ordered: the precise byte gate bites well before the resident backstop.
    assert!(wm < mem_watermark_default_from_limit(big));

    // Huge host: 8% would exceed the 8 GiB ceiling -> clamped down.
    let huge = 256 * 1024 * 1024 * 1024; // 256 GiB
    assert_eq!(
        pipeline_bytes_watermark_default_from_limit(huge),
        MAX_PIPELINE_BYTES
    );

    // Small host: 8% below the 512 MiB floor -> floored up, but never above
    // the limit itself.
    let small = 2 * 1024 * 1024 * 1024; // 2 GiB, 8% = 160 MiB < floor
    let wsmall = pipeline_bytes_watermark_default_from_limit(small);
    assert_eq!(wsmall, MIN_PIPELINE_BYTES);
    assert!(wsmall <= small);

    // Tiny limit below the floor -> capped at the limit, never above it.
    let tiny = 128 * 1024 * 1024; // 128 MiB
    assert_eq!(pipeline_bytes_watermark_default_from_limit(tiny), tiny);
}

#[test]
fn create_queue_cap_default_scales_and_clamps() {
    // 64 GiB host: byte budget 8% = ~5.1 GiB; /8 KiB per create is ~670k,
    // clamped down to the 500k ceiling.
    let big = 64 * 1024 * 1024 * 1024;
    assert_eq!(
        create_queue_cap_default_from_limit(big),
        MAX_CREATE_QUEUE_CAP
    );

    // Mid host where the derived count lands inside the band: 4 GiB -> byte
    // rail floored at MIN_PIPELINE_BYTES (512 MiB) -> 512 MiB / 8 KiB = 65_536,
    // within [20k, 500k].
    let mid = 4 * 1024 * 1024 * 1024;
    let cap = create_queue_cap_default_from_limit(mid);
    assert_eq!(cap, (MIN_PIPELINE_BYTES / NOMINAL_CREATE_BYTES) as usize);
    assert!((MIN_CREATE_QUEUE_CAP..=MAX_CREATE_QUEUE_CAP).contains(&cap));

    // Tiny limit -> byte budget = the whole tiny limit; /8 KiB is far below
    // the 20k floor -> clamped up to MIN_CREATE_QUEUE_CAP.
    let tiny = 64 * 1024 * 1024; // 64 MiB
    assert_eq!(
        create_queue_cap_default_from_limit(tiny),
        MIN_CREATE_QUEUE_CAP
    );
}

#[test]
fn active_backlog_cap_default_scales_and_clamps() {
    // 64 GiB host: byte budget 8% = ~5.1 GiB; /16 KiB per active is ~335k,
    // within [50k, 1M].
    let big = 64 * 1024 * 1024 * 1024;
    let cap = active_backlog_cap_default_from_limit(big);
    assert_eq!(
        cap,
        (pipeline_bytes_watermark_default_from_limit(big) / NOMINAL_ACTIVE_BYTES) as usize
    );
    assert!((MIN_ACTIVE_BACKLOG_CAP..=MAX_ACTIVE_BACKLOG_CAP).contains(&cap));

    // Mid host: 4 GiB -> byte budget floored at MIN_PIPELINE_BYTES (512 MiB);
    // 512 MiB / 16 KiB = 32_768, below the 50k floor -> clamped up.
    let mid = 4 * 1024 * 1024 * 1024;
    assert_eq!(
        active_backlog_cap_default_from_limit(mid),
        ((MIN_PIPELINE_BYTES / NOMINAL_ACTIVE_BYTES) as usize)
            .clamp(MIN_ACTIVE_BACKLOG_CAP, MAX_ACTIVE_BACKLOG_CAP)
    );

    // Tiny limit -> budget is the whole tiny limit; /16 KiB is far below the
    // 50k floor -> clamped up to MIN_ACTIVE_BACKLOG_CAP.
    let tiny = 64 * 1024 * 1024; // 64 MiB
    assert_eq!(
        active_backlog_cap_default_from_limit(tiny),
        MIN_ACTIVE_BACKLOG_CAP
    );
}

/// Builds an in-memory clustered `ServerImpl` for `node_id` of a 2-node,
/// 4-partition cluster (node 0 owns partitions 0 & 2; node 1 owns 1 & 3),
/// exactly as `main()` would on that node.
fn clustered_node(node_id: u32) -> ServerImpl {
    let topology = cluster::Topology {
        node_id,
        peers: vec!["http://n0".into(), "http://n1".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    build_server_in_memory(journals, topology)
}

/// #2054: the tick dispatch is keyed on the replication MODE alone — a
/// Raft node whose registry is still empty (mid-bootstrap) must take the
/// Raft path, never the local one.
#[test]
fn tick_path_follows_replication_mode_not_registry() {
    assert_eq!(tick_path(true), TickPath::Raft);
    assert_eq!(tick_path(false), TickPath::Local);
}

/// Jobs currently held under an activation (lease) on `j`.
fn activated_jobs(j: &Journal) -> usize {
    j.state()
        .jobs
        .values()
        .filter(|job| job.state == nanobpmn_engine_core::JobState::Activated)
        .count()
}

/// Seeds every owned partition of `node` with a due-able timer and a
/// durably-leased job (lease `lease_ms` from `now`), marking each journal
/// replicated-apply as a Raft node's startup does.
async fn seed_due_timer_and_lease(node: &ServerImpl, now: u64, lease_ms: u64) {
    for handle in node.engine.all() {
        handle
            .with(move |j| {
                j.set_replicated_apply(true);
                let timed = ProcessBuilder::new("timed")
                    .start_event("s")
                    .timer_intermediate_catch_event("wait", 1)
                    .end_event("e")
                    .connect("s", "wait")
                    .connect("wait", "e")
                    .build()
                    .expect("valid timer process");
                let leased = ProcessBuilder::new("leased")
                    .start_event("s")
                    .service_task("work", "leased-work")
                    .end_event("e")
                    .connect("s", "work")
                    .connect("work", "e")
                    .build()
                    .expect("valid leased process");
                for cmd in [
                    Command::DeployProcess(timed),
                    Command::DeployProcess(leased),
                    Command::create_instance("timed"),
                    Command::create_instance("leased"),
                    Command::ActivateJobs {
                        job_type: "leased-work".into(),
                        worker: "w".into(),
                        max_jobs: 1,
                        timeout: lease_ms,
                        now,
                        fetch_variables: Vec::new(),
                        with_lease: true,
                    },
                ] {
                    j.apply_command_at(cmd, now).expect("seed").1.detach();
                }
            })
            .await;
    }
}

/// #1888 (review): a Raft-mode node whose registry is still empty must
/// answer a by-key mutation with a retryable 503 (not a 500), and must not
/// apply it locally. Every "no Raft group for this partition" site shares
/// [`raft_group_missing`], so the class is pinned here and by the guard
/// below.
#[tokio::test]
async fn raft_mode_by_key_mutation_with_empty_registry_is_retryable_503() {
    let node = ServerImpl {
        raft_configured: true,
        ..ServerImpl::default()
    };
    assert!(node.raft.is_empty() && node.raft_replicated());
    let before = node.engine.all()[0]
        .with(|j| j.state().instances.len())
        .await;
    let err = node
        .propose_partition_command_ref(1, Command::cancel_instance(1), false, None)
        .await
        .err()
        .expect("no Raft group hosted yet");
    assert_eq!(err.0, 503, "missing Raft group must be retryable: {err:?}");
    let after = node.engine.all()[0]
        .with(|j| j.state().instances.len())
        .await;
    assert_eq!(before, after, "nothing may be applied outside the Raft log");
    assert_eq!(raft_group_missing(7).0, 503);
    assert!(!include_str!("../main.rs").contains(concat!(
        "(500, format!(\"partition {p} has no ",
        "Raft group"
    )));
}

/// #1888 red/green: a Raft-mode node whose registry is still empty
/// (`raft_bootstrap` runs after the HTTP listener is up) must NOT serve a
/// REST create through the Raft-off direct-apply path. Pre-fix the create
/// was gated on `!self.raft.is_empty()`, so during the boot window it was
/// applied locally, unreplicated, and acknowledged 200 before any leader
/// existed; the next by-key write then hit `503 partition 0 leader
/// unavailable`. Now it is a retryable 503 and nothing is journaled.
#[tokio::test]
async fn raft_mode_create_with_empty_registry_is_not_applied_locally() {
    // Non-vacuity: the same create on a Raft-off node is applied (200).
    let local = ServerImpl::default();
    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        models::ProcessInstanceCreationInstructionById::new("demo".to_string()),
    );
    assert!(matches!(
            local.create_process_instance_impl(&body).await,
            Ok(apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(_))
        ));

    let node = ServerImpl {
        raft_configured: true,
        ..ServerImpl::default()
    };
    assert!(
        node.raft.is_empty(),
        "mid-bootstrap: no Raft partition registered"
    );
    assert!(
        node.raft_replicated(),
        "a configured Raft node is replicated"
    );
    let before = node.engine.all()[0]
        .with(|j| j.state().instances.len())
        .await;
    let resp = node
        .create_process_instance_impl(&body)
        .await
        .expect("create returns a response");
    assert!(
            matches!(
                resp,
                apis::process_instance::CreateProcessInstanceResponse::Status503_TheServiceIsCurrentlyUnavailable(_)
            ),
            "a Raft-mode create before any group is hosted must be a retryable 503"
        );
    let after = node.engine.all()[0]
        .with(|j| j.state().instances.len())
        .await;
    assert_eq!(
        before, after,
        "no instance may be applied outside the Raft log"
    );
}

/// #1888 defect-class guard: the replication mode is decided ONLY by
/// [`ServerImpl::raft_replicated`]. A bare `raft.is_empty()` check misreads
/// the asynchronous `raft_bootstrap` window as Raft-off. A site that truly
/// needs registry occupancy (work over hosted groups) must say so with a
/// `raft-registry-occupancy:` comment on the line above.
#[test]
fn raft_mode_checks_go_through_raft_replicated() {
    // Scan every file that dispatches on Raft mode, for both spellings of
    // the registry-occupancy check.
    let files: [(&str, &str); 3] = [
        ("main.rs", include_str!("../main.rs")),
        ("falcon.rs", include_str!("../falcon.rs")),
        ("console_api.rs", include_str!("../console_api.rs")),
    ];
    let needles = [
        concat!("raft", ".is_empty()"),
        concat!("raft_registry()", ".is_empty()"),
    ];
    let mut offenders = Vec::new();
    for (name, src) in files {
        let lines: Vec<&str> = src.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            let code = line.trim_start();
            if !needles.iter().any(|n| line.contains(n)) || code.starts_with("//") {
                continue;
            }
            let in_predicate = code.starts_with("self.raft_configured ||");
            let marked =
                (i.saturating_sub(2)..i).any(|j| lines[j].contains("raft-registry-occupancy:"));
            let in_test_assert = code.starts_with("node.raft.is_empty()")
                || code.starts_with("assert!(node.raft.is_empty()");
            if !(in_predicate || marked || in_test_assert) {
                offenders.push(format!("{name}:{}: {}", i + 1, code));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "use `raft_replicated()` for replication-mode decisions (#1888):\n{}",
        offenders.join("\n")
    );
}

/// Fences every journal `node` hosts, as an aborted Raft entry (#1405) or a
/// refused non-Raft batch (#2447) leaves it.
async fn fence_all_journals(node: &ServerImpl) {
    for h in node.engine.all() {
        h.with(|j| {
            j.begin_raft_entry();
            j.abort_raft_entry();
            assert!(j.is_fenced());
        })
        .await;
    }
}

/// Every journal's full engine snapshot, to prove a refusal mutated nothing.
async fn engine_fingerprint(node: &ServerImpl) -> Vec<String> {
    let mut out = Vec::new();
    for h in node.engine.all() {
        out.push(h.with(|j| format!("{:?}", j.engine_snapshot())).await);
    }
    out
}

/// #2447 (human decision A): a fenced partition is OUT OF SERVICE — the
/// local (non-Raft) tick skips it whole: no timer fires, no lease is
/// reclaimed, nothing is routed. The same seed unfenced fires (the
/// non-vacuity half of `raft_tick_with_empty_registry_journals_nothing`).
#[tokio::test]
async fn fenced_partition_tick_mutates_nothing() {
    let node = clustered_node(0);
    let t0 = 1_000_000;
    seed_due_timer_and_lease(&node, t0, 10).await;
    fence_all_journals(&node).await;
    let before = engine_fingerprint(&node).await;
    let outcomes = node.clock_tick(TickPath::Local, t0 + 60_000, true).await;
    assert!(
        outcomes.iter().all(|(p, r)| !p && r.is_empty()),
        "a fenced partition's tick must produce and route nothing: {outcomes:?}"
    );
    assert_eq!(engine_fingerprint(&node).await, before);
}

/// #2447: a REST create into a fenced partition is a retryable 503 naming
/// the fence, and applies nothing.
#[tokio::test]
async fn fenced_partition_rest_create_is_503_and_mutates_nothing() {
    let node = ServerImpl::default();
    fence_all_journals(&node).await;
    let before = engine_fingerprint(&node).await;
    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        models::ProcessInstanceCreationInstructionById::new("demo".to_string()),
    );
    let resp = node
        .create_process_instance_impl(&body)
        .await
        .expect("create returns a response");
    match resp {
            apis::process_instance::CreateProcessInstanceResponse::Status503_TheServiceIsCurrentlyUnavailable(p) => {
                assert!(format!("{p:?}").contains("fenced"), "503 must name the fence: {p:?}");
            }
            other => panic!("a fenced create must be a 503, got {other:?}"),
        }
    assert_eq!(engine_fingerprint(&node).await, before);
}

/// #2447 review: a replicated deployment install into a fenced owner
/// partition is refused BEFORE any engine (owner or sibling) is touched,
/// and reported as a 503 instead of an acknowledged install.
#[tokio::test]
async fn fenced_owner_refuses_replicated_deployment_install() {
    let node1 = clustered_node(1);
    fence_all_journals(&node1).await;
    let before = engine_fingerprint(&node1).await;
    let outcome = node1
        .install_replicated_deployment(demo_deployment_events().await, None)
        .await;
    match outcome {
        Err((503, detail)) => assert!(detail.contains("fenced"), "{detail}"),
        other => panic!("a fenced install must be refused with 503, got {other:?}"),
    }
    assert_eq!(engine_fingerprint(&node1).await, before);
}

/// #2447: a fenced SIBLING partition leaves the install refused (503)
/// even though the healthy owner took its durable copy; the fenced
/// sibling itself is untouched.
#[tokio::test]
async fn fenced_sibling_refuses_replicated_deployment_install() {
    let node1 = clustered_node(1);
    let sibling = node1.engine.all()[1].clone();
    sibling
        .with(|j| {
            j.begin_raft_entry();
            j.abort_raft_entry();
        })
        .await;
    let before = sibling.with(|j| format!("{:?}", j.engine_snapshot())).await;
    let outcome = node1
        .install_replicated_deployment(demo_deployment_events().await, None)
        .await;
    assert!(matches!(outcome, Err((503, _))), "{outcome:?}");
    assert_eq!(
        sibling.with(|j| format!("{:?}", j.engine_snapshot())).await,
        before
    );
}

/// #2447 review: over the wire, the Falcon `InstallDeployment` receiver
/// answers a fenced install with a non-2xx (503 naming the fence) instead
/// of the unconditional 200 it used to send.
#[tokio::test]
async fn falcon_install_deployment_into_fenced_peer_is_503() {
    let node1 = clustered_node(1);
    let registry = falcon::Registry::new();
    falcon::spawn_dispatcher(node1.clone(), registry.clone());
    let app = peer_facing_app(node1.clone(), registry);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), crate::test_peer_url::peer_url(port)],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node0 = build_server_in_memory(journals, topology);
    fence_all_journals(&node1).await;
    let before = engine_fingerprint(&node1).await;
    let link = node0.peers.link(1).await.expect("link to the peer");
    let reply = link
        .install_deployment(demo_deployment_events().await, None)
        .await
        .expect("the peer answers");
    assert_eq!(reply.status, 503, "{reply:?}");
    assert!(format!("{:?}", reply.body).contains("fenced"), "{reply:?}");
    assert_eq!(engine_fingerprint(&node1).await, before);
}

/// #2054 red/green: a Raft-mode node ticked mid-bootstrap (EMPTY Raft
/// registry) through the real tick body with a due timer and an expired
/// durable lease journals NOTHING: the timer and lease are untouched and
/// no capability latch is recorded. The pre-fix dispatch
/// (`!raft.is_empty()`) took the local path here and fired them outside
/// the log. The local path over the same seed does fire (non-vacuity).
#[tokio::test]
async fn raft_tick_with_empty_registry_journals_nothing() {
    let node = clustered_node(0);
    assert!(
        node.raft.is_empty(),
        "mid-bootstrap: no Raft partition registered"
    );
    let t0 = 1_000_000;
    seed_due_timer_and_lease(&node, t0, 10).await;
    let later = t0 + 60_000;
    let fingerprint = |node: &ServerImpl| {
        let handles = node.engine.all().to_vec();
        async move {
            let mut out = Vec::new();
            for h in handles {
                out.push(
                    h.with(move |j| {
                        assert!(j.has_due_timers(later), "seed armed a due timer");
                        assert!(activated_jobs(j) > 0, "seed leased a job");
                        assert!(!j.engine().message_correlation_ack_required());
                        assert!(!j.engine().message_correlation_ack_v2_required());
                        format!("{:?}", j.engine_snapshot())
                    })
                    .await,
                );
            }
            out
        }
    };
    let before = fingerprint(&node).await;

    let outcomes = node.clock_tick(TickPath::Raft, later, true).await;
    assert!(
        outcomes.iter().all(|(p, r)| !p && r.is_empty()),
        "a Raft tick on an unregistered node must produce nothing: {outcomes:?}"
    );
    assert_eq!(
        fingerprint(&node).await,
        before,
        "a Raft tick on an unregistered node journaled state outside the log"
    );

    // Non-vacuity: the local body over the same seed fires the timer and
    // reclaims the lease.
    let outcomes = node.clock_tick(TickPath::Local, later, true).await;
    assert!(
        outcomes.iter().any(|(p, _)| *p),
        "the local tick fires the seed"
    );
    for h in node.engine.all() {
        h.with(move |j| {
            assert!(!j.has_due_timers(later));
            assert_eq!(activated_jobs(j), 0, "the expired lease is reclaimed");
        })
        .await;
    }
}

#[test]
fn clustered_node_owns_only_its_partition_subset() {
    let node0 = clustered_node(0);
    let node1 = clustered_node(1);
    // Each node spawns an engine actor only for the two partitions it owns.
    assert_eq!(node0.engine.all().len(), 2);
    assert_eq!(node1.engine.all().len(), 2);
    // The cluster is not collapsed to the single-partition fast path.
    assert!(!node0.engine.is_single());
    assert_eq!(node0.engine.len(), 4); // total cluster partitions
}

#[test]
fn for_create_stays_on_owned_partitions() {
    // `createProcessInstance` on a clustered node must mint keys only on the
    // partitions that node owns — never on a peer's partition (which it holds
    // no engine actor for). Round-robining `for_create` many times must only
    // ever return one of this node's own handles.
    let node0 = clustered_node(0);
    let owned: Vec<*const DeepthiHandle> =
        node0.engine.all().iter().map(|h| h as *const _).collect();
    let mut seen = std::collections::HashSet::new();
    for _ in 0..16 {
        let h = node0.engine.for_create() as *const DeepthiHandle;
        assert!(
            owned.contains(&h),
            "for_create returned a handle this node does not own"
        );
        seen.insert(h);
    }
    // Over many calls it must exercise BOTH owned partitions (round-robin),
    // not collapse onto one.
    assert_eq!(
        seen.len(),
        2,
        "for_create should spread across both owned partitions"
    );
}

/// The `ProcessDeployed` events the deployment-partition owner broadcasts: the
/// definitions registered on a fresh single-node server (which seeds `demo`).
async fn demo_deployment_events() -> Vec<Event> {
    let owner = ServerImpl::default();
    owner
        .engine
        .deploy_partition()
        .with(|journal| deployment_replication_events(journal))
        .await
}

/// #1473 (review): `install_replicated_deployment` holds the owner's
/// lifecycle lock SHARED across its durable commit, so a rebuild's
/// exclusive acquisition (retire → durable read → journal swap) cannot
/// interleave with it — a broadcast landing mid-rebuild can no longer slip
/// an acknowledged definition between the read and the swap, where the swap
/// would silently discard it.
///
/// Deterministic: with the owner partition's lifecycle held EXCLUSIVE (the
/// rebuild's hold), the install's durable commit cannot acquire its shared
/// guard, so it does not complete; once the exclusive hold releases, the
/// install proceeds and the definition lands.
#[tokio::test]
async fn replicated_install_is_serialized_with_an_owned_partition_rebuild() {
    let node1 = clustered_node(1);
    let events = demo_deployment_events().await;
    assert!(!events.is_empty());
    // The first owned partition is the durable owner (handles[0]).
    let owner = node1.engine.all()[0].clone();

    // Hold the owner's lifecycle EXCLUSIVE — the rebuild's hold during its
    // durable read → journal swap.
    let exclusive = owner.lifecycle_exclusive().await;

    // The install cannot complete its durable commit while the rebuild
    // holds the lock: poll it in-line and assert it is still pending.
    let mut install = Box::pin(node1.install_replicated_deployment(events, None));
    use std::future::Future;
    use std::task::Poll;
    let pending =
        std::future::poll_fn(|cx| Poll::Ready(install.as_mut().poll(cx).is_pending())).await;
    assert!(
        pending,
        "the durable commit must wait for the rebuild's exclusive hold"
    );

    // Release the rebuild hold: the install proceeds and the definition
    // lands on every owned partition.
    drop(exclusive);
    install.await.expect("deployment install");
    for handle in node1.engine.all() {
        let n = handle.with(|j| j.state().processes.len()).await;
        assert!(
            n >= 1,
            "the broadcast definition landed on an owned partition"
        );
    }
}

/// #1855 review: cancelling `install_replicated_deployment` after the
/// durable owner has applied (its receipt is pending) while a sibling
/// install is blocked must neither panic (dropped pending `Commit`) nor
/// abandon the sibling fan-out.
#[tokio::test]
async fn cancelled_replicated_install_still_fans_out_to_siblings() {
    let node1 = clustered_node(1);
    let events = demo_deployment_events().await;
    assert!(!events.is_empty());
    let handles = node1.engine.all();
    assert!(handles.len() >= 2, "needs a sibling partition");
    let exclusive = handles[1].lifecycle_exclusive().await;
    {
        let mut install = Box::pin(node1.install_replicated_deployment(events, None));
        loop {
            use std::future::Future;
            let done = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(install.as_mut().poll(cx).is_ready())
            })
            .await;
            assert!(!done, "the blocked sibling install must hold the install");
            if handles[0].with(|j| !j.state().processes.is_empty()).await {
                break;
            }
            tokio::task::yield_now().await;
        }
        drop(install);
    }
    drop(exclusive);
    // No reliance on scheduling or lock fairness: poll every partition
    // (bounded) until the detached owner's install has landed there.
    for handle in handles.iter() {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while handle.with(|j| j.state().processes.is_empty()).await {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the cancelled install still reached every partition");
    }
}

/// #1473 (review): the rebuild supervisor's health probe must SURVIVE the
/// engine actor dying with the probe queued — the actor's death drains the
/// mailbox, so an infallible `with` would panic here and unwind the
/// supervisor, halting recovery for EVERY partition. The probe instead
/// resolves to `None` (unhealthy), so the rebuild falls back to the durable
/// reconstruction and the supervisor lives to retry.
#[tokio::test]
async fn rebuild_health_probe_survives_the_actors_death() {
    let node1 = clustered_node(1);
    let p = node1.engine.topology().local_partitions()[0];
    let handle = node1.engine_handle_for(p).expect("owned partition");

    // Park the actor inside a job that panics once released, so the probe
    // below is queued behind it when the actor dies.
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    handle.spawn_job(move |_journal| {
        let _ = rx.recv_timeout(std::time::Duration::from_secs(5));
        panic!("boom");
    });

    // Probe while the actor is parked inside the panicking job: the probe
    // is queued behind it, the job panics, the queue drains — and the
    // probe must return None rather than panic this task. Either ordering
    // (probe queued before the death, or submitted after it) must resolve
    // to None, so no synchronization with the enqueue is needed.
    let probe = tokio::spawn({
        let node = node1.clone();
        async move { node.healthy_engine_for_rebuild(p).await }
    });
    // Release the parked job: it panics, unwinding the actor.
    drop(tx);
    let resolved = probe.await.expect("the supervisor task must not panic");
    assert!(
        resolved.is_none(),
        "a dead actor resolves to None (rebuild from durable state)"
    );
}

#[tokio::test]
async fn peer_cannot_create_until_deployment_is_installed() {
    // A peer owns no deployment partition, so it has no demo definition and a
    // create is rejected — the live-observed node-1 create→400.
    let node1 = clustered_node(1);
    assert!(
        node1
            .create_for_stream(Some("demo".into()), None, Default::default())
            .await
            .is_err(),
        "peer must reject a create before any deployment reaches it"
    );

    // Installing the broadcast deployment makes the peer able to create.
    let events = demo_deployment_events().await;
    assert!(!events.is_empty());
    node1
        .install_replicated_deployment(events, None)
        .await
        .expect("deployment install");

    let (key, completed) = node1
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("peer creates after the deployment is installed");
    assert!(!completed, "the demo parks at its service task");
    // The instance lives on one of node 1's owned partitions (1 or 3) — the
    // definition is partition-agnostic but the instance is minted locally.
    let p = nanobpmn_engine_core::partition_of(key);
    assert!(
        p == 1 || p == 3,
        "instance must live on an owned partition, got {p}"
    );
}

#[tokio::test]
async fn deploy_broadcast_over_the_wire_reaches_a_peer() {
    // Serve a real peer node (node 1) on an ephemeral falcon endpoint.
    let node1 = clustered_node(1);
    let registry = falcon::Registry::new();
    falcon::spawn_dispatcher(node1.clone(), registry.clone());
    let app = peer_facing_app(node1.clone(), registry);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let node1_url = crate::test_peer_url::peer_url(port);

    // Build the deployment-partition owner (node 0) pointing at the served
    // peer. It seeds `demo` on partition 0 and broadcasts it to node 1.
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), node1_url],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node0 = build_server_in_memory(journals, topology);

    // The peer has no definition yet.
    assert!(
        node1
            .create_for_stream(Some("demo".into()), None, Default::default())
            .await
            .is_err()
    );

    // Broadcast node 0's seeded deployment to its peers over the Falcon protocol.
    let events = node0
        .engine
        .deploy_partition()
        .with(|journal| deployment_replication_events(journal))
        .await;
    node0.broadcast_deployment(&Arc::new(events), None).await;

    // The peer can now create the demo (the install rode the wire end-to-end).
    let (_, completed) = node1
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("peer creates after the wire broadcast");
    assert!(!completed);
}

/// #2282: the `ResourceDeleted` fan-out to peers is acked and retried,
/// never fire-and-forget like a best-effort broadcast. A peer that is
/// down when the deletion is distributed (it disconnected after the
/// preflight) must still converge once it is reachable again: the copy
/// for its partitions keeps being retried until the peer acknowledges,
/// so it never keeps a definition the cluster reported deleted.
#[tokio::test]
async fn resource_deletion_fan_out_reaches_a_peer_that_was_down() {
    // Node 1's endpoint is served, but refuses every request (503) until
    // `up` flips, like a peer that disconnected after the preflight.
    let node1 = clustered_node(1);
    let up = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let registry = falcon::Registry::new();
    falcon::spawn_dispatcher(node1.clone(), registry.clone());
    let gate = up.clone();
    let app = peer_facing_app(node1.clone(), registry).layer(axum::middleware::from_fn(
        move |req: axum::extract::Request, next: axum::middleware::Next| {
            let gate = gate.clone();
            async move {
                if gate.load(std::sync::atomic::Ordering::SeqCst) {
                    next.run(req).await
                } else {
                    axum::response::IntoResponse::into_response(
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    )
                }
            }
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let node1_url = crate::test_peer_url::peer_url(port);
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), node1_url],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node0 = build_server_in_memory(journals, topology);
    let events = node0
        .engine
        .deploy_partition()
        .with(|journal| deployment_replication_events(journal))
        .await;
    let def = events
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .expect("the seeded demo deployment");
    node1
        .install_replicated_deployment(events, None)
        .await
        .expect("deployment install");

    // The call returns once its inline attempts are exhausted; the peer
    // was down for all of them, so only a retry can still reach it.
    node0
        .distribute_resource_deletion(
            def,
            nanobpmn_engine_core::DeletedResourceKind::Process,
            None,
        )
        .await;
    let deleted_on_node1 = || async {
        let mut all = true;
        for p in [1u64, 3] {
            let handle = node1.engine_handle_for(p).expect("node 1 owns p");
            all &= handle
                .with(move |j| j.engine().state().deleted_resources.contains_key(&def))
                .await;
        }
        all
    };
    assert!(
        !deleted_on_node1().await,
        "the peer is down: it cannot have applied the deletion yet"
    );

    // The peer comes back; the retried fan-out must reach it.
    up.store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while !deleted_on_node1().await {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the retried fan-out reaches the recovered peer");
}

/// #1855 review: the peer broadcast must survive caller cancellation too.
/// A deploy cancelled mid-fan-out on the partition-0 owner, followed by an
/// identical retry (which emits no definition events), must still leave
/// the peer node able to create the process.
#[tokio::test]
async fn cancelled_deploy_still_broadcasts_to_peers() {
    let node1 = clustered_node(1);
    let registry = falcon::Registry::new();
    falcon::spawn_dispatcher(node1.clone(), registry.clone());
    let app = peer_facing_app(node1.clone(), registry);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), crate::test_peer_url::peer_url(port)],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node0 = build_server_in_memory(journals, topology);
    let proc = ProcessBuilder::new("cancel-bcast")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert("cancel-bcast".to_string(), "cancel-bcast.bpmn".to_string());
    let empty = std::collections::HashMap::new();
    let handles = node0.engine.all();
    assert!(handles.len() >= 2, "node 0 owns a sibling partition");
    let exclusive = handles[1].lifecycle_exclusive().await;
    {
        let mut deploy = Box::pin(node0.deploy_resources_locally(
            vec![proc.clone()],
            &names,
            Vec::new(),
            &empty,
            "<default>",
        ));
        loop {
            use std::future::Future;
            let done = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(deploy.as_mut().poll(cx).is_ready())
            })
            .await;
            assert!(!done, "the blocked sibling install must hold the deploy");
            if handles[0]
                .with(|j| j.state().processes.contains_key("cancel-bcast"))
                .await
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        drop(deploy);
    }
    drop(exclusive);
    // Owners are serialized, so the retry returns only after the cancelled
    // owner's fan-out and broadcast have completed.
    node0
        .deploy_resources_locally(vec![proc], &names, Vec::new(), &empty, "<default>")
        .await
        .expect("retry deploy");
    node1
        .create_for_stream(Some("cancel-bcast".into()), None, Default::default())
        .await
        .expect("peer creates after cancel + retry");
}

/// A runtime SLA switch on one node propagates over the Falcon peer link to
/// its peers, so the whole cluster converges on one admission policy.
#[cfg(feature = "console")]
#[tokio::test]
async fn sla_mode_switch_propagates_over_the_wire_to_a_peer() {
    // node 1 serves its falcon endpoint; it starts in the default Latency mode.
    let node1 = clustered_node(1);
    assert_eq!(node1.sla_mode(), crate::backpressure::SlaMode::Latency);
    let node1_url = serve_node(&node1).await;

    // node 0 points at the served peer and is the node an operator switches.
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), node1_url],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node0 = build_server_in_memory(journals, topology);

    // The operator flips node 0 to Admission; it applies locally and fans out.
    node0
        .switch_sla_mode(crate::backpressure::SlaMode::Admission)
        .await;
    assert_eq!(node0.sla_mode(), crate::backpressure::SlaMode::Admission);

    // The switch rode the wire: the peer adopted Admission too. Poll briefly —
    // the fan-out is fire-and-forget over an async socket.
    let mut adopted = false;
    for _ in 0..50 {
        if node1.sla_mode() == crate::backpressure::SlaMode::Admission {
            adopted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(adopted, "peer should adopt the cluster-wide SLA switch");
}

#[test]
fn placement_avoiding_skips_tried_owners_then_falls_back_local() {
    // On node 0 (owns 2 of 4 partitions), the only remote owner is node 1.
    let node0 = clustered_node(0);
    // Avoiding node 1 (the sole remote owner) must fall back to a local
    // placement (`None`) rather than loop forever or return a tried owner.
    for _ in 0..8 {
        assert_eq!(node0.engine.next_create_placement_avoiding(&[1]), None);
    }
    // With nothing excluded, a full rotation still places on the remote owner.
    let mut saw_remote = false;
    for _ in 0..8 {
        if node0.engine.next_create_placement_avoiding(&[]) == Some(1) {
            saw_remote = true;
        }
    }
    assert!(
        saw_remote,
        "without exclusions the remote owner is still a placement target"
    );
}

#[test]
fn create_load_index_reflects_intake_headroom_not_resident_backlog() {
    use super::CREATE_OCCUPANCY_SCALE;

    // A recovered node holding a HUGE resident active-instance backlog but
    // with an idle create pipeline and RAM below any watermark has full
    // create-acceptance capacity: its load index must be ~0 (eligible for
    // creates), NOT the raw backlog count that would freeze it out of
    // weighted placement.
    let mut node = clustered_node(0);
    node.inflight.store(5_000_000, Ordering::Relaxed);
    assert_eq!(
        node.active_backlog(),
        5_000_000,
        "active_backlog still reports the raw resident count (unchanged)"
    );
    let idle = node.create_load_index();
    assert!(
        idle < CREATE_OCCUPANCY_SCALE && idle < node.active_backlog(),
        "a deep-but-idle backlog must yield a low intake-headroom index \
             (got {idle}), not the resident backlog"
    );
    assert_ne!(
        idle,
        crate::placement::SHED_LOAD,
        "an idle recovered node must not be shed out of placement"
    );

    // Graded steer: at ~50% of the memory watermark the index sits mid-band
    // (between full headroom and the hard shed), so placement steers *some*
    // creates away without freezing the node.
    node.mem_watermark_bytes = 1000;
    node.mem_pressure_bytes.store(500, Ordering::Relaxed);
    let mid = node.create_load_index();
    assert_eq!(
        mid,
        CREATE_OCCUPANCY_SCALE / 2,
        "50% memory occupancy must map to half the occupancy scale"
    );
    assert!(mid > 0 && mid < crate::placement::SHED_LOAD);

    // The hard OOM backstop is unchanged: resident at/above the watermark
    // reports SHED_LOAD (weight 0 — never placed on), regardless of intake
    // headroom.
    node.mem_watermark_bytes = 1;
    node.mem_pressure_bytes.store(1 << 20, Ordering::Relaxed);
    assert_eq!(
        node.create_load_index(),
        crate::placement::SHED_LOAD,
        "a node past its memory watermark must still hard-shed"
    );
}

#[test]
fn create_load_index_polling_never_counts_admission_sheds() {
    // Defect class: an observational evaluation of the admission rails
    // (placement load polling) recorded `nanobpm_admission_shed_total` as if
    // a create had been rejected, inflating the metric on every poll while
    // a rail was tripped. Only an enforcing evaluation may count.
    let mut node = clustered_node(0);
    node.mem_watermark_bytes = 1;
    node.mem_pressure_bytes.store(1 << 20, Ordering::Relaxed);
    let before = crate::metrics::provisioning_signals().admission_shed_total;
    let probes_before = crate::metrics::admission_shed_probe_count("mem_watermark");
    for _ in 0..5 {
        assert_eq!(node.create_load_index(), crate::placement::SHED_LOAD);
    }
    assert_eq!(
        crate::metrics::provisioning_signals().admission_shed_total,
        before,
        "polling the load index must not count sheds"
    );
    // #2304: the polls are counted, but separately as probes.
    assert!(
        crate::metrics::admission_shed_probe_count("mem_watermark") >= probes_before + 5,
        "each tripped load probe is counted in nanobpm_admission_shed_probe_total"
    );
    assert!(node.admission_shed().is_some());
    assert!(
        crate::metrics::provisioning_signals().admission_shed_total > before,
        "an enforcing evaluation still counts the shed"
    );
}

#[test]
fn weighted_placement_steers_away_from_loaded_and_shedding_peers() {
    let node0 = clustered_node(0);

    // A shedding peer (SHED_LOAD) is never placed on: weighted placement
    // returns a local slot every time.
    node0.record_peer_pressure(1, crate::placement::SHED_LOAD);
    for _ in 0..32 {
        assert_eq!(
            node0.next_create_placement_weighted(&[]),
            None,
            "a shedding peer must never receive a weighted placement"
        );
    }

    // A healthy peer (load 0) receives a meaningful share of creates...
    node0.record_peer_pressure(1, 0);
    let healthy = (0..1_000)
        .filter(|_| node0.next_create_placement_weighted(&[]) == Some(1))
        .count();
    assert!(healthy > 0, "a healthy peer must receive some creates");

    // ...but a heavily-loaded peer receives strictly fewer than a healthy one,
    // so creates are steered toward the node with headroom.
    node0.record_peer_pressure(1, 100_000);
    let loaded = (0..1_000)
        .filter(|_| node0.next_create_placement_weighted(&[]) == Some(1))
        .count();
    assert!(
        loaded < healthy,
        "a loaded peer ({loaded}) must receive fewer creates than a healthy one ({healthy})"
    );
}

#[test]
fn stale_peer_pressure_expires_to_full_headroom_on_rejoin() {
    // Rejoin regression (#1 zero-creates): a peer that shed (SHED_LOAD) just
    // before it died must not be steered away from forever. Once its last
    // gossip is older than the TTL, weighted placement reverts it to full
    // headroom so a returning node re-enters create placement — even if its
    // fresh post-restart gossip is briefly delayed on a saturated link.
    let node0 = clustered_node(0);

    // Fresh SHED reading → never placed on (baseline: the pre-death state).
    node0.record_peer_pressure(1, crate::placement::SHED_LOAD);
    assert_eq!(node0.peer_load(1), Some(crate::placement::SHED_LOAD));
    assert_eq!(
        node0.next_create_placement_weighted(&[]),
        None,
        "a freshly-shedding peer must not receive weighted placement"
    );

    // Backdate that SHED reading beyond the TTL: the peer has gone silent.
    let stale = std::time::Instant::now() - (peer_pressure_ttl() + Duration::from_secs(1));
    node0.record_peer_pressure_at(1, crate::placement::SHED_LOAD, stale);
    assert_eq!(
        node0.peer_load(1),
        None,
        "a peer-pressure reading older than the TTL must read as absent (full headroom)"
    );

    // With the stale SHED expired, the returning peer is treated as headroom
    // and receives a meaningful share of creates again.
    let recovered = (0..1_000)
        .filter(|_| node0.next_create_placement_weighted(&[]) == Some(1))
        .count();
    assert!(
        recovered > 0,
        "a peer whose stale SHED expired must re-enter create placement ({recovered} creates)"
    );
}

#[test]
fn peer_pressure_snapshot_flags_expired_readings_for_debug_peers() {
    // The /debug/peers diagnostic must faithfully report whether a peer's
    // gossiped reading has aged past the TTL — that expired flag is exactly
    // what tells an operator "placement now treats this peer as headroom",
    // distinguishing a still-pinned fresh SHED from an expired-and-eligible
    // one during a rejoin soak.
    let node0 = clustered_node(0);

    // A fresh reading is present and not expired.
    node0.record_peer_pressure(1, crate::placement::SHED_LOAD);
    let snap = node0.peer_pressure_snapshot();
    let row = snap
        .iter()
        .find(|(n, ..)| *n == 1)
        .expect("peer 1 present in snapshot");
    assert_eq!(row.1, crate::placement::SHED_LOAD, "load reported verbatim");
    assert!(!row.3, "a fresh reading must not be flagged expired");

    // Backdate it past the TTL: the snapshot must now flag it expired.
    let stale = std::time::Instant::now() - (peer_pressure_ttl() + Duration::from_secs(1));
    node0.record_peer_pressure_at(1, crate::placement::SHED_LOAD, stale);
    let row = node0
        .peer_pressure_snapshot()
        .into_iter()
        .find(|(n, ..)| *n == 1)
        .expect("peer 1 still present in snapshot");
    assert!(
        row.3,
        "a reading older than the TTL must be flagged expired in the debug snapshot"
    );
    assert!(
        row.2 >= peer_pressure_ttl().as_millis(),
        "reported age must reflect the backdated timestamp"
    );
}

#[tokio::test]
async fn protected_create_reroutes_around_a_shedding_owner() {
    // A saturated owner, in `protect` mode, sheds a forwarded create back to
    // the ingress node, which reroutes it to a node with headroom (here,
    // itself) — so the client sees a successful create, never the owner's
    // saturation. Without protection the forwarded create would be applied on
    // the saturated owner regardless (the gap ADR 0014 closes).
    let mut node1 = clustered_node(1);
    // Force node 1 to shed every create via the resident-memory admission rail
    // (watermark 1 byte, sampled resident well above it), and enable protection
    // so it sheds *forwarded* creates back for rerouting.
    node1.placement_mode = crate::placement::PlacementMode::Protect;
    node1.mem_watermark_bytes = 1;
    node1.mem_pressure_bytes.store(1 << 20, Ordering::Relaxed);
    let node1_url = serve_node(&node1).await;

    // node 0 is the deployment-partition owner (seeds `demo` on partition 0),
    // the ingress the client hits, also in protect mode, pointing at node 1.
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), node1_url],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let mut node0 = build_server_in_memory(journals, topology);
    node0.placement_mode = crate::placement::PlacementMode::Protect;

    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        models::ProcessInstanceCreationInstructionById::new("demo".to_string()),
    );

    // Drive enough creates that placement lands on node 1 several times; every
    // one must succeed (200) — rerouted to node 0 when node 1 sheds — rather
    // than surfacing node 1's 503.
    for i in 0..8 {
        let resp = node0
            .create_process_instance_impl(&body)
            .await
            .expect("create returns a response");
        assert!(
                matches!(
                    resp,
                    apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(_)
                ),
                "create #{i} must succeed via reroute, got a non-200 response"
            );
    }
}

/// Test harness router mirroring the production default (ADR 0039): a node
/// serves both the public client `/falcon` channel and the intra-cluster
/// `/cluster` channel (secret disabled) on one listener, so peer uplinks —
/// which now dial `/cluster` — reach it exactly as in a real cluster.
fn peer_facing_app(server: ServerImpl, registry: std::sync::Arc<falcon::Registry>) -> axum::Router {
    falcon::router(server.clone(), registry.clone())
        .merge(falcon::cluster_router(server, registry, None))
}

/// Serves a node's falcon endpoint on an ephemeral port and returns
/// its HTTP base URL, so a peer can forward to it exactly as in a cluster.
async fn serve_node(server: &ServerImpl) -> String {
    let registry = falcon::Registry::new();
    falcon::spawn_dispatcher(server.clone(), registry.clone());
    let app = peer_facing_app(server.clone(), registry);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    crate::test_peer_url::peer_url(port)
}

/// Serves a router on an ephemeral port; returns `(base_url, port)`.
async fn serve_router(app: axum::Router) -> (String, u16) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    (crate::test_peer_url::peer_url(port), port)
}

/// Reads text frames from a peer socket until a `commandResult` arrives,
/// returning its `status`. Skips the `welcome`/`submissionCredits` greeting.
async fn next_command_status(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> u64 {
    use futures_util::StreamExt;
    for _ in 0..10 {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
            .await
            .expect("frame within timeout")
            .expect("stream open")
            .expect("valid ws frame");
        if let tokio_tungstenite::tungstenite::Message::Text(txt) = msg {
            let v: serde_json::Value = serde_json::from_str(&txt).expect("json frame");
            if v["type"] == "commandResult" {
                return v["status"].as_u64().expect("status");
            }
        }
    }
    panic!("no commandResult received");
}

#[tokio::test]
async fn update_job_distinguishes_malformed_keys_from_missing_jobs() {
    use futures_util::SinkExt;

    let server = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    let (_, port) = serve_router(peer_facing_app(server, falcon::Registry::new())).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(versioned_cluster_request(&format!(
        "ws://127.0.0.1:{port}/cluster"
    )))
    .await
    .unwrap();
    for (corr, key, status) in [
        (1, "not-a-key", 400),
        (2, "", 400),
        (3, "-1", 400),
        (4, "18446744073709551616", 400),
        (5, "42", 404),
    ] {
        let frame = serde_json::json!({
            "type": "updateJob", "corr": corr, "jobKey": key,
        });
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            frame.to_string().into(),
        ))
        .await
        .unwrap();
        assert_eq!(next_command_status(&mut ws).await, status, "{key}");
    }
}

/// ADR 0039: the public client `/falcon` channel must refuse intra-cluster
/// control frames (a client cannot reach the cluster control plane) while
/// still serving ordinary client commands.
#[tokio::test]
async fn client_channel_refuses_intra_cluster_frames() {
    use futures_util::SinkExt;
    let server = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    let registry = falcon::Registry::new();
    falcon::spawn_dispatcher(server.clone(), registry.clone());
    let app = falcon::router(server.clone(), registry);
    let (_, port) = serve_router(app).await;

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/falcon"))
        .await
        .expect("client connects to /falcon");

    // A peer/control frame must be refused with 403 and NOT dispatched.
    let promote = serde_json::json!({
        "type": "promote", "partition": 0, "epoch": 1,
        "leaderNode": 2, "leaderAddr": "http://n2"
    });
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        promote.to_string().into(),
    ))
    .await
    .expect("send peer frame");
    assert_eq!(
        next_command_status(&mut ws).await,
        403,
        "an intra-cluster frame on /falcon must be refused with 403"
    );

    // An ordinary client command still works on the same channel.
    let create =
        serde_json::json!({"type": "createInstance", "corr": 1, "processDefinitionId": "missing"});
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        create.to_string().into(),
    ))
    .await
    .expect("send client frame");
    // The definition is unknown, so the create is rejected — but with a
    // command-level status (not 403), proving the frame was dispatched.
    assert_ne!(
        next_command_status(&mut ws).await,
        403,
        "a documented client frame must be dispatched on /falcon"
    );
}

/// ADR 0039: the intra-cluster `/cluster` channel refuses a handshake that
/// omits or mismatches the shared secret, and admits one that matches.
#[tokio::test]
async fn cluster_channel_enforces_the_shared_secret() {
    let server = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    let registry = falcon::Registry::new();
    falcon::spawn_dispatcher(server.clone(), registry.clone());
    let app = falcon::cluster_router(
        server.clone(),
        registry,
        Some(Arc::new(
            nano_server_net::secret::SharedClusterSecrets::new(
                nano_server_net::secret::ClusterSecretSet::single("s3cr3t"),
            ),
        )),
    );
    let (_, port) = serve_router(app).await;
    let url = format!("ws://127.0.0.1:{port}/cluster");

    // No secret → 401, upgrade refused.
    match tokio_tungstenite::connect_async(&url).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
            assert_eq!(resp.status().as_u16(), 401, "missing secret must be 401");
        }
        other => panic!("expected 401 Http error, got {other:?}"),
    }

    // Wrong secret → 401.
    let bad = build_secret_request(&url, "wrong");
    match tokio_tungstenite::connect_async(bad).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
            assert_eq!(resp.status().as_u16(), 401, "wrong secret must be 401");
        }
        other => panic!("expected 401 Http error, got {other:?}"),
    }

    // Correct secret → upgrade succeeds.
    let good = build_secret_request(&url, "s3cr3t");
    let (ws, _) = tokio_tungstenite::connect_async(good)
        .await
        .expect("correct secret admits the peer");
    drop(ws);
}

/// Builds a `/cluster` WS handshake request carrying THIS build's release
/// version, as a real peer of the same release does. A versionless
/// joiner fails closed at every determinism boundary on a stamped release
/// build (#1702), so every raw handshake that is meant to SUCCEED must go
/// through here (versionless-rejection tests build their own request).
fn versioned_cluster_request(
    url: &str,
) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    use nano_falcon_protocol::cluster_join;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut req = url.into_client_request().expect("client request");
    req.headers_mut().insert(
        cluster_join::CLUSTER_VERSION_HEADER,
        tokio_tungstenite::tungstenite::http::HeaderValue::from_str(
            &cluster_join::local_version_header(),
        )
        .expect("version header"),
    );
    req
}

/// Builds a versioned WS handshake request carrying the cluster secret header.
fn build_secret_request(
    url: &str,
    secret: &str,
) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    let mut req = versioned_cluster_request(url);
    req.headers_mut().insert(
        tokio_tungstenite::tungstenite::http::HeaderName::from_static(
            falcon::CLUSTER_SECRET_HEADER,
        ),
        tokio_tungstenite::tungstenite::http::HeaderValue::from_str(secret).unwrap(),
    );
    req
}

#[tokio::test]
async fn published_message_fans_out_to_the_owners_message_start_subscription() {
    // The deployment-partition owner (node 0) holds every message-start
    // subscription. A message published at a DIFFERENT gateway (node 1) must
    // still reach it, creating an instance — the cross-node fan-out.
    let node0 = clustered_node(0);
    let proc = ProcessBuilder::new("order-flow")
        .message_start_event("start", "order-placed")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("order-flow".to_string(), "order.bpmn".to_string());
    node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy message-start process on the owner");

    let node0_url = serve_node(&node0).await;

    // node 1 is the gateway the client hits; it points at the served owner.
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);

    // Publishing at node 1 fans out to node 0, whose message-start
    // subscription fires and creates a new instance on partition 0.
    // The message's businessId rides the fan-out and is stamped on the
    // message-start instance the owner creates.
    let (_message_key, instance) = node1
        .correlate_message_cluster(
            "order-placed".into(),
            String::new(),
            None,
            Some("order-7".into()),
            None,
        )
        .await
        .expect("correlation with a valid business id");
    let instance = instance.expect("message-start must create an instance via fan-out");
    assert_eq!(
        nanobpmn_engine_core::partition_of(instance),
        0,
        "the message-start instance lives on the owner's partition 0"
    );
    let mut stamped = types::Nullable::Null;
    for _ in 0..200 {
        stamped = node0.business_id_of(instance);
        if stamped != types::Nullable::Null {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(stamped, types::Nullable::Present("order-7".to_string()));
}

/// #1943 (red-first): a duplicate `messageId` whose hash partition lives on
/// a PEER must be rejected before the gateway's own partition 0 applies it
/// — otherwise the message-start subscription there starts an instance and
/// the client is still told ALREADY_EXISTS.
#[tokio::test]
async fn duplicate_message_id_with_remote_hash_partition_has_no_local_side_effect() {
    let proc = ProcessBuilder::new("order-flow")
        .message_start_event("start", "order-placed")
        .service_task("work", "dedup-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("order-flow".to_string(), "order.bpmn".to_string());
    // The EMPTY correlation key: a message start with no key has no
    // one-active-instance-per-key guard, so an unguarded duplicate would
    // visibly start a second instance. Pick a partition count where its
    // hash partition is owned by node 1 (owner_of(p) = p % 2).
    let key = String::new();
    let partitions = (2..64u64)
        .find(|n| nanobpmn_engine_core::subscription_partition("", *n) % 2 == 1)
        .expect("a partition count placing the empty key on node 1");

    let node1_topology = cluster::Topology {
        node_id: 1,
        peers: vec!["unused".into(), "unused".into()],
        num_partitions: partitions,
        replication_factor: 1,
    };
    let node1 = build_server_in_memory(
        node1_topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        node1_topology,
    );
    let node1_url = serve_node(&node1).await;

    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), node1_url],
        num_partitions: partitions,
        replication_factor: 1,
    };
    let node0 = build_server_in_memory(
        topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        topology,
    );
    node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy message-start process on the partition-0 owner");
    let buffering = MessageBuffering {
        time_to_live: Some(60_000),
        message_id: Some("dup-1".into()),
        deadline: None,
    };
    // A message start may place its instance on any partition of either
    // node (and routes it asynchronously), so count cluster-wide after the
    // routing settles.
    let instances = || async {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let mut n = 0;
        for node in [&node0, &node1] {
            for h in node.engine.all() {
                n += h.with(|j| j.engine().state().instances.len()).await;
            }
        }
        n
    };
    node0
        .publish_message_cluster(
            "order-placed".into(),
            key.clone(),
            None,
            None,
            None,
            buffering.clone(),
        )
        .await
        .expect("first publication succeeds");
    let after_first = instances().await;
    assert_eq!(after_first, 1, "the first publication starts one instance");
    let duplicate = node0
        .publish_message_cluster("order-placed".into(), key, None, None, None, buffering)
        .await;
    assert!(
        matches!(
            duplicate,
            Err(CorrelateError::Engine(
                EngineError::MessageAlreadyExists { .. }
            ))
        ),
        "a duplicate messageId is ALREADY_EXISTS, got {duplicate:?}"
    );
    assert_eq!(
        instances().await,
        after_first,
        "a rejected duplicate must not start an instance on partition 0"
    );
}

/// #1943 review: a positive-TTL publication WITHOUT a `messageId` must
/// also pre-flight its remote hash partition. Otherwise partition 0 applies
/// locally first (starting an instance) and the client gets a 200 even
/// though the hash writer cannot buffer and the message was never buffered.
#[tokio::test]
async fn ttl_only_publication_with_unsupported_hash_writer_has_no_local_side_effect() {
    let proc = ProcessBuilder::new("order-flow")
        .message_start_event("start", "order-placed")
        .service_task("work", "ttl-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("order-flow".to_string(), "order.bpmn".to_string());
    let partitions = (2..64u64)
        .find(|n| nanobpmn_engine_core::subscription_partition("", *n) % 2 == 1)
        .expect("a partition count placing the empty key on node 1");
    // Node 1 owns the hash partition and advertises no buffering
    // capability (a rolling-upgrade peer), so it cannot buffer.
    let node1_topology = cluster::Topology {
        node_id: 1,
        peers: vec!["unused".into(), "unused".into()],
        num_partitions: partitions,
        replication_factor: 1,
    };
    let node1 = build_server_in_memory(
        node1_topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        node1_topology,
    );
    node1
        .advertise_cluster_features
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let node1_url = serve_node(&node1).await;
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), node1_url],
        num_partitions: partitions,
        replication_factor: 1,
    };
    let node0 = build_server_in_memory(
        topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        topology,
    );
    node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy message-start process on the partition-0 owner");
    let res = node0
        .publish_message_cluster(
            "order-placed".into(),
            String::new(),
            None,
            None,
            None,
            MessageBuffering {
                time_to_live: Some(60_000),
                message_id: None,
                deadline: None,
            },
        )
        .await;
    assert!(
        res.is_err(),
        "an unbufferable TTL publication must not succeed, got {res:?}"
    );
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let mut n = 0;
    for h in node0.engine.all() {
        n += h.with(|j| j.engine().state().instances.len()).await;
    }
    assert_eq!(
        n, 0,
        "partition 0 must not apply before the hash pre-flight"
    );
}

/// #1943 review: a leaderless Raft group this node statically owns must
/// not count as a confirmed local writer (the static-owner fallback).
#[test]
fn leaderless_partition_is_not_a_confirmed_local_writer() {
    assert!(!local_write_confirmed_decision(Some(None), true, 1, 1));
    assert!(!local_write_confirmed_decision(Some(Some(0)), true, 1, 1));
    assert!(local_write_confirmed_decision(Some(Some(1)), true, 0, 1));
    // Raft off: static ownership is authoritative.
    assert!(local_write_confirmed_decision(None, false, 1, 1));
    assert!(!local_write_confirmed_decision(None, false, 0, 1));
    // Raft on but the group is not registered here (async bootstrap):
    // apply_routed_command answers NotHere, so never a confirmed writer.
    assert!(!local_write_confirmed_decision(None, true, 1, 1));
    assert!(!local_write_confirmed_decision(None, true, 0, 1));
}

/// #1943 review: when this gateway writes the hash partition but the
/// partition-0 writer cannot buffer, nothing may apply: otherwise the hash
/// partition buffers the message, partition 0 is skipped, and the client
/// gets a 200 although message-start subscriptions never see it.
#[tokio::test]
async fn buffered_publication_with_unsupported_partition_zero_writer_applies_nothing() {
    let partitions = (2..64u64)
        .find(|n| nanobpmn_engine_core::subscription_partition("", *n) % 2 == 1)
        .expect("a partition count placing the empty key on node 1");
    // Node 0 owns partition 0 and advertises no buffering capability.
    let node0_topology = cluster::Topology {
        node_id: 0,
        peers: vec!["unused".into(), "unused".into()],
        num_partitions: partitions,
        replication_factor: 1,
    };
    let node0 = build_server_in_memory(
        node0_topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        node0_topology,
    );
    node0
        .advertise_cluster_features
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let node0_url = serve_node(&node0).await;
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: partitions,
        replication_factor: 1,
    };
    let node1 = build_server_in_memory(
        topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        topology,
    );
    let res = node1
        .publish_message_cluster(
            "order-placed".into(),
            String::new(),
            None,
            None,
            None,
            MessageBuffering {
                time_to_live: Some(60_000),
                message_id: Some("m-1".into()),
                deadline: None,
            },
        )
        .await;
    assert!(
        res.is_err(),
        "a publication partition 0 cannot buffer must not succeed, got {res:?}"
    );
    let mut buffered = 0;
    for h in node1.engine.all() {
        buffered += h.with(|j| j.engine().state().buffered_messages.len()).await;
    }
    assert_eq!(buffered, 0, "the hash partition must not buffer it");
}

/// A buffered publication is delivered only where an apply PROVABLY
/// landed (#1943 review): a partition this node writes but failed to
/// apply stays undelivered.
#[test]
fn buffered_publication_is_delivered_only_where_an_apply_landed() {
    use std::collections::HashSet;
    let done = |ps: &[u64]| ps.iter().copied().collect::<HashSet<u64>>();
    assert_eq!(buffered_publication_undelivered(5, &done(&[5])), vec![0]);
    assert_eq!(buffered_publication_undelivered(5, &done(&[])), vec![5, 0]);
    assert!(buffered_publication_undelivered(5, &done(&[5, 0])).is_empty());
    assert!(buffered_publication_undelivered(0, &done(&[0])).is_empty());
    assert_eq!(buffered_publication_undelivered(0, &done(&[3])), vec![0]);
}

/// #1943 review: on a SINGLE-node Raft deployment (no peers) a buffered
/// publication must still run the local-writer readiness pre-flight. With a
/// leaderless group during bootstrap, partition 0 could otherwise start an
/// instance while the hash partition skips, and a retry after bootstrap
/// would start another instance under a new key.
#[tokio::test]
async fn buffered_publication_on_single_node_raft_checks_local_readiness() {
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let mut server = build_server_in_memory(
        topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        topology,
    );
    server.raft_configured = true;
    let res = server
        .publish_message_cluster(
            "order-placed".into(),
            "k-1".into(),
            None,
            None,
            None,
            MessageBuffering {
                time_to_live: Some(60_000),
                message_id: Some("m-1".into()),
                deadline: None,
            },
        )
        .await;
    assert!(
        matches!(res, Err(CorrelateError::SubscriptionOpenPending)),
        "an unconfirmed local writer must fail the pre-flight, got {res:?}"
    );
    let mut buffered = 0;
    for h in server.engine.all() {
        buffered += h.with(|j| j.engine().state().buffered_messages.len()).await;
    }
    assert_eq!(
        buffered, 0,
        "nothing may apply before every writer is ready"
    );
}

/// #2220: a gateway hosting NO replica of the target partitions has no
/// leadership view, so the buffered-publication pre-flight must not pin
/// the static owner (a dead former leader after failover): it resolves the
/// writer through the replica set and reaches the replacement leader.
#[tokio::test]
async fn buffered_preflight_on_non_replica_gateway_fails_over_to_another_replica() {
    // 3 nodes, RF 2: partitions owned by node 0 replicate to [0, 1], so
    // node 2 (the gateway) hosts no replica of partition 0 or the hash
    // partition.
    let (partitions, key) = (4..64u64)
        .find_map(|n| {
            (0..64).map(|i| format!("k-{i}")).find_map(|k| {
                let h = nanobpmn_engine_core::subscription_partition(&k, n);
                (h != 0 && h.is_multiple_of(3)).then_some((n, k))
            })
        })
        .expect("a hash partition owned by node 0");
    // Node 1 has taken over as leader of node 0's partitions.
    let leader_topology = cluster::Topology {
        node_id: 0,
        peers: vec!["unused".into(), "unused".into(), "unused".into()],
        num_partitions: partitions,
        replication_factor: 1,
    };
    let leader = build_server_in_memory(
        leader_topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        leader_topology,
    );
    let leader_url = serve_node(&leader).await;
    // The static owner (node 0) is dead: nothing listens on its address.
    let dead = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let dead_url = crate::test_peer_url::peer_url(dead.local_addr().expect("addr").port());
    drop(dead);
    let topology = cluster::Topology {
        node_id: 2,
        peers: vec![dead_url, leader_url, "http://unused".into()],
        num_partitions: partitions,
        replication_factor: 2,
    };
    let mut gateway = build_server_in_memory(
        topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        topology,
    );
    gateway.raft_configured = true;
    let res = gateway
        .publish_message_cluster(
            "order-placed".into(),
            key,
            None,
            None,
            None,
            MessageBuffering {
                time_to_live: Some(60_000),
                message_id: Some("m-1".into()),
                deadline: None,
            },
        )
        .await;
    let (message_key, _) = res.expect("the pre-flight must reach the replacement leader");
    assert!(message_key.is_some(), "the leader mints the message key");
    let mut buffered = 0;
    for h in leader.engine.all() {
        buffered += h.with(|j| j.engine().state().buffered_messages.len()).await;
    }
    assert!(
        buffered >= 1,
        "the replacement leader buffered the publication"
    );
}

/// #2228 review: the attempt budget covers a full pass over the largest replica set.
#[test]
fn publish_fanout_budget_covers_a_full_replica_pass() {
    assert_eq!(super::publish_fanout_attempt_budget(8, &[]), 8);
    assert_eq!(super::publish_fanout_attempt_budget(8, &[3, 2]), 8);
    // RF 9 with the leader the ninth candidate: it must be reached.
    assert_eq!(super::publish_fanout_attempt_budget(8, &[9, 2]), 9);
}

/// #2228 review: rotation only while a single partition is owed.
#[test]
fn publish_fanout_rotates_only_a_single_owed_partition() {
    assert!(super::publish_fanout_may_rotate(1));
    assert!(!super::publish_fanout_may_rotate(2));
    assert!(!super::publish_fanout_may_rotate(0));
}

/// #2220: the pre-flight candidate set is the replica set minus this node,
/// falling back to the static owner only when nothing else remains.
#[test]
fn preflight_candidates_are_the_other_replicas() {
    assert_eq!(ServerImpl::replica_candidates(&[0, 1], 2, 0), vec![0, 1]);
    assert_eq!(ServerImpl::replica_candidates(&[1, 2], 2, 1), vec![1]);
    assert_eq!(ServerImpl::replica_candidates(&[2], 2, 2), vec![2]);
}

/// #1943 review: when the partition-0 writer is remote and NOT ready (it
/// leads no partition 0, so it no-ops with a null key), a buffered
/// publication must not report success after the hash partition buffered
/// it. It answers a retryable error, and a retry with the same messageId is
/// not blocked by the hash partition's dedup (no 409, no second buffer).
#[tokio::test]
async fn buffered_publication_with_unready_remote_partition_zero_is_retryable() {
    let partitions = (3..64u64)
        .find(|n| nanobpmn_engine_core::subscription_partition("", *n) % 2 == 1)
        .expect("a partition count placing the empty key on node 1");
    // The server node 1 believes writes partition 0 supports buffering but
    // does not lead partition 0 (its own view is a 3-node cluster in which
    // it is node 2): a stale/not-ready writer that no-ops with a null key.
    let node0_topology = cluster::Topology {
        node_id: 2,
        peers: vec!["unused".into(), "unused".into(), "unused".into()],
        num_partitions: partitions,
        replication_factor: 1,
    };
    let node0 = build_server_in_memory(
        node0_topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        node0_topology,
    );
    let node0_url = serve_node(&node0).await;
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: partitions,
        replication_factor: 1,
    };
    let node1 = build_server_in_memory(
        topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        topology,
    );
    for attempt in 0..2 {
        let res = node1
            .publish_message_cluster(
                "order-placed".into(),
                String::new(),
                None,
                None,
                None,
                MessageBuffering {
                    time_to_live: Some(60_000),
                    message_id: Some("m-1".into()),
                    deadline: None,
                },
            )
            .await;
        assert!(
            matches!(res, Err(CorrelateError::SubscriptionOpenPending)),
            "attempt {attempt}: an undelivered partition 0 must be a retryable \
                 error (never success, never ALREADY_EXISTS), got {res:?}"
        );
    }
    let mut buffered = 0;
    for h in node1.engine.all() {
        buffered += h.with(|j| j.engine().state().buffered_messages.len()).await;
    }
    assert_eq!(buffered, 1, "the retry must not buffer the message twice");
}

/// #1943 review: a resumed partition-0 delivery carries the ORIGINAL
/// publication's absolute deadline, read from the hash partition's
/// rendered ALREADY_EXISTS, onto the delivery command — so partition 0
/// rejects it at the point of instance start once that deadline passed.
/// #1943 review: a SUCCESSFUL pre-flight's buffered deadline (local
/// `MessageBuffered`, or a peer's reply field) reaches partition 0's
/// first-attempt delivery, keeping the TTL.
#[test]
fn successful_preflight_deadline_reaches_the_partition_zero_delivery() {
    let events = vec![Event::MessageBuffered {
        message_key: 7,
        partition: 1,
        message_name: "m".into(),
        correlation_key: "k".into(),
        deadline: 1_500,
        message_id: Some("m-1".into()),
        variables: Default::default(),
        correlated_instances: Vec::new(),
        time_to_live: 500,
        business_id: None,
    }];
    assert_eq!(buffered_deadline_of(&events), Some(1_500));
    assert_eq!(buffered_deadline_of(&[]), None);
    let buffering = MessageBuffering {
        time_to_live: Some(500),
        message_id: Some("m-1".into()),
        deadline: None,
    };
    let delivery = buffering.with_deadline(Some(1_500));
    assert_eq!(delivery.deadline, Some(1_500));
    assert_eq!(delivery.time_to_live, Some(500));
    assert_eq!(buffering.with_deadline(None), buffering);
}

/// #1943 review: a keyed partition-0 delivery that applied as an
/// event-free expiry no-op keeps the supplied key, so the peer reply
/// is never a keyless "not delivered".
#[test]
fn applied_expired_keyed_delivery_keeps_the_supplied_key() {
    assert_eq!(applied_publication_key(None, true, None, Some(7)), Some(7));
    assert_eq!(
        applied_publication_key(None, true, Some(5), Some(7)),
        Some(5)
    );
    assert_eq!(
        applied_publication_key(Some(3), true, Some(5), Some(7)),
        Some(3)
    );
    assert_eq!(applied_publication_key(None, false, Some(5), Some(7)), None);
    assert_eq!(applied_publication_key(None, true, None, None), None);
}

#[test]
fn resumed_delivery_carries_the_original_absolute_deadline() {
    let buffering = MessageBuffering {
        time_to_live: Some(60_000),
        message_id: Some("m-1".into()),
        deadline: None,
    };
    let detail = EngineError::MessageAlreadyExists {
        message_name: "m".into(),
        correlation_key: "k".into(),
        message_id: "m-1".into(),
        message_key: 7,
        remaining_ttl: 500,
        deadline: Some(1_500),
    }
    .to_string();
    let Some(EngineError::MessageAlreadyExists {
        message_key,
        remaining_ttl,
        deadline,
        ..
    }) = buffering.already_exists("m", "k", &detail)
    else {
        panic!("a rendered ALREADY_EXISTS round-trips");
    };
    assert_eq!(
        (message_key, remaining_ttl, deadline),
        (7, 500, Some(1_500))
    );
    let resumed = buffering.resumed(Some(remaining_ttl), deadline);
    assert_eq!(resumed.time_to_live, Some(500));
    assert_eq!(resumed.deadline, Some(1_500));
}

/// #1943 adversarial review: when neither the peer's rejection nor this
/// publication knows the deadline, the rebuilt ALREADY_EXISTS keeps it
/// unknown (`None`) through a render/parse round trip, never "expires at
/// 0" — which a re-parsing node would treat as already expired and drop.
#[test]
fn already_exists_with_unknown_deadline_never_reads_as_expired() {
    let buffering = MessageBuffering {
        time_to_live: Some(60_000),
        message_id: Some("m-1".into()),
        deadline: None,
    };
    let rebuilt = buffering
        .already_exists_with_key("m", "k", 7, Some(500), None)
        .expect("a message_id publication rebuilds ALREADY_EXISTS");
    let text = rebuilt.to_string();
    let Some(EngineError::MessageAlreadyExists { deadline, .. }) =
        buffering.already_exists("m", "k", &text)
    else {
        panic!("a rendered ALREADY_EXISTS round-trips");
    };
    assert_eq!(deadline, None);
    assert_eq!(
        nanobpmn_engine_core::message_already_exists_deadline(&text),
        None
    );
}

/// #1943 review: a retry through ANOTHER gateway (one holding no
/// in-memory state from the first attempt — equally, a restarted node)
/// completes the owed partition-0 delivery under the publication's
/// original key, starts the message-start instance exactly once, and a
/// further retry is ALREADY_EXISTS. The pending delivery is reconstructed
/// from replicated engine state: the hash partition's 409 names the key,
/// partition 0's `MessageDeliveryRecorded` dedups it.
#[tokio::test]
async fn buffered_publication_retry_through_another_gateway_completes_delivery_once() {
    let partitions = (3..64u64)
        .find(|n| nanobpmn_engine_core::subscription_partition("", *n) % 2 == 1)
        .expect("a partition count placing the empty key on node 1");
    let buffering = || MessageBuffering {
        time_to_live: Some(60_000),
        message_id: Some("m-1".into()),
        deadline: None,
    };
    let in_memory = |topology: cluster::Topology| {
        build_server_in_memory(
            topology
                .local_partitions()
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect(),
            topology,
        )
    };
    // A partition-0 writer that is not ready (it leads no partition 0).
    let unready = in_memory(cluster::Topology {
        node_id: 2,
        peers: vec!["unused".into(), "unused".into(), "unused".into()],
        num_partitions: partitions,
        replication_factor: 1,
    });
    let unready_url = serve_node(&unready).await;
    // Node 1 writes the hash partition; its view of partition 0's writer
    // is the unready node.
    let node1 = in_memory(cluster::Topology {
        node_id: 1,
        peers: vec![unready_url, "http://unused".into()],
        num_partitions: partitions,
        replication_factor: 1,
    });
    let node1_url = serve_node(&node1).await;
    let first = node1
        .publish_message_cluster(
            "order-placed".into(),
            String::new(),
            None,
            None,
            None,
            buffering(),
        )
        .await;
    assert!(
        matches!(first, Err(CorrelateError::SubscriptionOpenPending)),
        "{first:?}"
    );
    let mut buffered_key = None;
    for h in node1.engine.all() {
        if let Some(k) = h
            .with(|j| j.engine().state().buffered_messages.keys().next().copied())
            .await
        {
            buffered_key = Some(k);
        }
    }
    let buffered_key = buffered_key.expect("the hash partition buffered it");
    let mut original_deadline = None;
    for h in node1.engine.all() {
        if let Some(d) = h
            .with(move |j| {
                j.engine()
                    .state()
                    .buffered_messages
                    .get(&buffered_key)
                    .map(|m| m.deadline)
            })
            .await
        {
            original_deadline = Some(d);
        }
    }
    let original_deadline = original_deadline.expect("the buffered deadline");
    // Let the original's window visibly run down before the retry: a
    // resume that restarted the TTL would push partition 0's deadline a
    // full second past the original's (#1943 review).
    tokio::time::sleep(std::time::Duration::from_millis(1_000)).await;

    // Node 0 writes partition 0 (where the message-start subscription
    // lives) and is a different gateway with no memory of attempt one.
    let proc = ProcessBuilder::new("order-flow")
        .message_start_event("start", "order-placed")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("order-flow".to_string(), "order.bpmn".to_string());
    let node0 = in_memory(cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), node1_url],
        num_partitions: partitions,
        replication_factor: 1,
    });
    node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy on the partition-0 writer");
    let retried = node0
        .publish_message_cluster(
            "order-placed".into(),
            String::new(),
            None,
            None,
            None,
            buffering(),
        )
        .await
        .expect("the retry completes the owed partition-0 delivery");
    assert_eq!(retried.0, Some(buffered_key), "the original key is reused");
    assert!(retried.1.is_some(), "the message-start instance started");
    let mut resumed_deadline = None;
    for h in node0.engine.all() {
        if let Some(d) = h
            .with(move |j| {
                j.engine()
                    .state()
                    .delivered_messages
                    .get(&buffered_key)
                    .copied()
            })
            .await
        {
            resumed_deadline = Some(d);
        }
    }
    let resumed_deadline = resumed_deadline.expect("partition 0 recorded the delivery");
    assert!(
        resumed_deadline < original_deadline.saturating_add(500),
        "the resumed delivery keeps the original window: {resumed_deadline} vs \
             {original_deadline}"
    );
    let again = node0
        .publish_message_cluster(
            "order-placed".into(),
            String::new(),
            None,
            None,
            None,
            buffering(),
        )
        .await;
    assert!(
        matches!(
            again,
            Err(CorrelateError::Engine(EngineError::MessageAlreadyExists { message_key, .. }))
                if message_key == buffered_key
        ),
        "a completed publication is ALREADY_EXISTS, got {again:?}"
    );
    let mut instances = 0u64;
    let mut buffered = 0;
    for h in node0.engine.all().iter().chain(node1.engine.all()) {
        // The monotonic creation counter, not the live `instances` map: the
        // started instance completes at once and may already be evicted.
        instances += h
            .with(|j| j.engine().state().created_by_process.values().sum::<u64>())
            .await;
        buffered += h.with(|j| j.engine().state().buffered_messages.len()).await;
    }
    assert_eq!(instances, 1, "partition 0 delivered exactly once");
    assert_eq!(buffered, 1, "the hash partition buffered it once");
}

#[tokio::test]
async fn publish_from_a_node_owning_no_target_partition_sources_the_key_from_a_peer() {
    // Regression: when the gateway node owns NEITHER the correlation-key hash
    // partition NOR partition 0, its local correlate applies no command and
    // produces no `MessagePublished`, so the old `message_key_of(...).expect()`
    // panicked. The publish must instead fan out and take the minted key from
    // the owning peer's response. With 2 partitions and 3 nodes, node 2 owns
    // no partition at all (owner_of(p) = p % 3 ∈ {0,1}), so it is the
    // no-local-target gateway.
    let proc = ProcessBuilder::new("order-flow")
        .message_start_event("start", "order-placed")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("order-flow".to_string(), "order.bpmn".to_string());

    // Node 0 owns partition 0, where every message-start subscription lives.
    let node0_topology = cluster::Topology {
        node_id: 0,
        peers: vec!["unused".into(), "unused".into(), "unused".into()],
        num_partitions: 3,
        replication_factor: 1,
    };
    let node0 = build_server_in_memory(
        node0_topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        node0_topology,
    );
    node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy message-start process on the partition-0 owner");
    let node0_url = serve_node(&node0).await;

    // The gateway the client hits must own SOME partition (so it has a read
    // model shard) but NEITHER of the two publish targets: partition 0 (the
    // message-start home) nor the empty correlation key's hash partition. With
    // 3 nodes / 3 partitions (owner_of(p) = p % 3), partition 0 is node 0 and
    // the hash partition is node `hp`; the remaining node owns only its own
    // partition and is the no-local-target gateway.
    let hp = nanobpmn_engine_core::subscription_partition("", 3);
    let gateway: u32 = if hp == 1 { 2 } else { 1 };
    let mut peers = vec![
        "http://unused".to_string(),
        "http://unused".to_string(),
        "http://unused".to_string(),
    ];
    peers[0] = node0_url;
    // The hash-partition owner must be reachable too: the cluster
    // publication gate (#1845) probes every peer and fails closed on an
    // unreachable one, so an `unused` peer would turn this publish into a
    // retryable `SubscriptionOpenPending` instead of exercising the
    // no-local-target key-sourcing path under test.
    let hp_node = (hp % 3) as u32;
    if hp_node != 0 {
        let hp_topology = cluster::Topology {
            node_id: hp_node,
            peers: vec!["unused".into(), "unused".into(), "unused".into()],
            num_partitions: 3,
            replication_factor: 1,
        };
        let hp_server = build_server_in_memory(
            hp_topology
                .local_partitions()
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect(),
            hp_topology,
        );
        peers[hp_node as usize] = serve_node(&hp_server).await;
    }
    let topology = cluster::Topology {
        node_id: gateway,
        peers,
        num_partitions: 3,
        replication_factor: 1,
    };
    assert_eq!(
        topology.local_partitions(),
        vec![gateway as u64],
        "the gateway owns only its own partition"
    );
    assert!(
        !topology.local_partitions().contains(&0)
            && !topology.local_partitions().contains(&(hp as u64)),
        "the gateway must own neither publish-target partition for this regression"
    );
    let node2 = build_server_in_memory(
        topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect(),
        topology,
    );

    let (message_key, instance) = node2
        .correlate_message_cluster("order-placed".into(), String::new(), None, None, None)
        .await
        .expect("correlation with a valid business id never panics on a no-local-target node");
    assert!(
        message_key.is_some(),
        "the message key is sourced from the owning peer, not minted locally"
    );
    let instance = instance.expect("the owner's message-start subscription creates an instance");
    assert_eq!(
        nanobpmn_engine_core::partition_of(instance),
        0,
        "the message-start instance lives on the owner's partition 0"
    );
}

#[tokio::test]
async fn cross_node_message_catch_routes_open_and_correlation_over_the_wire() {
    // The full canonical-placement protocol across a NODE boundary:
    //  - the instance is created on node 0 (instance owner),
    //  - its correlation key hashes to a partition owned by node 1 (the
    //    subscription's canonical home), so the Opening is routed node0->node1,
    //  - the publish, fanned to node 1, correlates the canonical sub and emits
    //    a RemoteMessageCorrelation whose continuation is routed node1->node0,
    //    advancing the parked token to completion.
    // Both nodes must serve each other, so we pre-bind both listeners, embed
    // each other's real URL, then serve.
    let l0 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 0");
    let p0 = l0.local_addr().expect("addr0").port();
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 1");
    let p1 = l1.local_addr().expect("addr1").port();
    let peers = vec![
        crate::test_peer_url::peer_url(p0),
        crate::test_peer_url::peer_url(p1),
    ];

    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 4,
            replication_factor: 1,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let node0 = build_node(0);
    let node1 = build_node(1);

    // Deploy the message-catch process on the deployment owner (node 0) and
    // replicate the definition to node 1 so it can mint instances too.
    let proc = ProcessBuilder::new("await-payment")
        .start_event("s")
        .message_intermediate_catch_event("await", "payment-received", "orderId")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process");
    let mut names = std::collections::HashMap::new();
    names.insert("await-payment".to_string(), "await.bpmn".to_string());
    let (_result, events) = node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy on the owner");
    node1
        .install_replicated_deployment(events.to_vec(), None)
        .await
        .expect("deployment install");

    // Serve both nodes' falcon endpoints on their pre-bound ports.
    for (server, listener) in [(node0.clone(), l0), (node1.clone(), l1)] {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }

    // A correlation key that hashes onto a node-1 partition (1 or 3), so the
    // canonical subscription is placed off the instance's node.
    let order = (0..)
        .map(|i| format!("ord-{i}"))
        .find(|k| {
            let p = nanobpmn_engine_core::subscription_partition(k, 4);
            p == 1 || p == 3
        })
        .expect("a key hashing to a node-1 partition exists");

    // Create the instance via node 0; it lands on a node-0 partition (0 or 2)
    // and parks at the catch. The create path routes the Opening to node 1.
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.clone()));
    let (instance_key, completed) = node0
        .create_for_stream(Some("await-payment".into()), None, variables)
        .await
        .expect("create on node 0");
    assert!(!completed, "the instance parks at the message catch");
    let p_inst = nanobpmn_engine_core::partition_of(instance_key);
    assert!(
        p_inst == 0 || p_inst == 2,
        "instance on a node-0 partition, got {p_inst}"
    );

    // Publish at node 0: it has no local match (the canonical sub is on node
    // 1), so the publish fans to node 1, which correlates and routes the
    // continuation back to node 0 to advance the parked token.
    let (_message_key, correlated) = node0
        .correlate_message_cluster("payment-received".into(), order.clone(), None, None, None)
        .await
        .expect("correlation with a valid business id");
    assert_eq!(
        correlated,
        Some(instance_key),
        "the cross-node publish correlates the parked instance"
    );

    // The token really advanced on node 0 (the instance owner): it completes.
    let (_vars, completed) = node0
        .await_completion_for_stream(instance_key, None, Some(2000))
        .await;
    assert!(
        completed,
        "the instance completes after the correlation is routed back over the wire"
    );
}

#[tokio::test]
async fn deploys_dmn_and_business_rule_task_evaluates_decision() {
    // End-to-end server-side DMN parity check: a mixed `.dmn` + `.bpmn`
    // deployment lands on the deployment partition, and an instance whose
    // businessRuleTask calls the deployed decision evaluates it synchronously
    // and runs straight through to completion.
    let server = ServerImpl::default();

    // A greeting decision table: `lang` in -> `result` string out.
    let dmn_xml = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greeting-drg" name="Greeting DRG">
          <decision id="greeting" name="Greeting">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
              <rule id="r2"><inputEntry id="ie2"><text>"de"</text></inputEntry>
                <outputEntry id="oe2"><text>"hallo"</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##;
    let drg = nanobpmn_engine_core::dmn::parse_dmn(dmn_xml).expect("valid DMN");
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "greeting.dmn".to_string());

    // A process with a businessRuleTask calling the `greeting` decision and
    // binding its output under the `greeting` variable.
    let proc = ProcessBuilder::new("greeter")
        .start_event("s")
        .business_rule_task("decide", "greeting", Some("greeting".to_string()))
        .end_event("e")
        .connect("s", "decide")
        .connect("decide", "e")
        .build()
        .expect("valid businessRuleTask process");
    let mut proc_names = std::collections::HashMap::new();
    proc_names.insert("greeter".to_string(), "greeter.bpmn".to_string());

    let (result, _events) = server
        .deploy_resources_locally(vec![proc], &proc_names, vec![drg], &drg_names, "<default>")
        .await
        .expect("mixed dmn+bpmn deploy succeeds");

    // The deployment result reports the process, the DRG, and its decision.
    use nanobpm_gateway_rest::types::Nullable;
    assert!(
        result
            .deployments
            .iter()
            .any(|m| matches!(m.process_definition, Nullable::Present(_))),
        "process metadata present"
    );
    assert!(
        result
            .deployments
            .iter()
            .any(|m| matches!(m.decision_requirements, Nullable::Present(_))),
        "decision-requirements metadata present"
    );
    assert!(
        result
            .deployments
            .iter()
            .any(|m| matches!(m.decision_definition, Nullable::Present(_))),
        "decision-definition metadata present"
    );

    // Creating an instance evaluates the decision synchronously: the
    // businessRuleTask has no job to wait on, so the instance completes.
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("lang".to_string(), Value::Str("de".into()));
    let (_instance_key, completed) = server
        .create_for_stream(Some("greeter".into()), None, variables)
        .await
        .expect("create the businessRuleTask instance");
    assert!(
        completed,
        "the businessRuleTask evaluates the decision and completes synchronously"
    );
}

#[tokio::test]
async fn evaluate_decision_api_returns_native_dmn_result() {
    // The standalone EvaluateDecision API (POST /v2/decision-definitions/
    // evaluation) resolves a deployed decision by id, evaluates it natively,
    // and maps the DMN result (output + audit trail) onto the REST result.
    use nanobpm_gateway_rest::apis::decision_definition::EvaluateDecisionResponse as Resp;
    let server = ServerImpl::default();

    let dmn_xml = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greeting-drg" name="Greeting DRG">
          <decision id="greeting" name="Greeting">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
              <rule id="r2"><inputEntry id="ie2"><text>"de"</text></inputEntry>
                <outputEntry id="oe2"><text>"hallo"</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##;
    let drg = nanobpmn_engine_core::dmn::parse_dmn(dmn_xml).expect("valid DMN");
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "greeting.dmn".to_string());
    server
        .deploy_resources_locally(
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![drg],
            &drg_names,
            "<default>",
        )
        .await
        .expect("DMN-only deploy succeeds");

    // Evaluate by id with `lang = "de"`.
    let mut variables = std::collections::HashMap::new();
    variables.insert(
        "lang".to_string(),
        nanobpm_gateway_rest::types::Object(serde_json::json!("de")),
    );
    let mut by_id = models::DecisionEvaluationById::new("greeting".to_string());
    by_id.variables = Some(variables);
    let body = models::DecisionEvaluationInstruction::DecisionEvaluationById(by_id);

    let resp = server
        .evaluate_decision_impl(&body)
        .await
        .expect("handler returns a response");
    let result = match resp {
        Resp::Status200_TheDecisionWasEvaluated(r) => r,
        other => panic!("expected 200 evaluation, got {other:?}"),
    };
    assert_eq!(result.decision_definition_id, "greeting");
    assert_eq!(result.decision_definition_name, "Greeting");
    assert_eq!(result.output, "\"hallo\"");
    assert_eq!(result.decision_requirements_id, "greeting-drg");
    assert!(
        matches!(
            result.failure_message,
            nanobpm_gateway_rest::types::Nullable::Null
        ),
        "a successful evaluation carries no failure message"
    );
    assert_eq!(result.evaluated_decisions.len(), 1);
    let evaluated = &result.evaluated_decisions[0];
    assert_eq!(evaluated.decision_definition_type, "DECISION_TABLE");
    assert_eq!(evaluated.matched_rules.len(), 1);
    assert_eq!(evaluated.evaluated_inputs.len(), 1);
    assert_eq!(evaluated.evaluated_inputs[0].input_value, "\"de\"");

    // An unknown decision id is a 404.
    let unknown = models::DecisionEvaluationInstruction::DecisionEvaluationById(
        models::DecisionEvaluationById::new("nope".to_string()),
    );
    let resp = server
        .evaluate_decision_impl(&unknown)
        .await
        .expect("handler returns a response");
    assert!(
        matches!(resp, Resp::Status404_TheDecisionIsNotFound(_)),
        "an unknown decision id is a 404"
    );
}

/// Camunda 8.10 `JobCompletionRequest.businessId` over REST: assigned to
/// the job's root instance; empty → 400; a differing id → 409 with the job
/// left open; the identical id → idempotent 204.
#[tokio::test]
async fn complete_job_assigns_business_id_and_maps_rejections() {
    use apis::job::CompleteJobResponse as R;
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("two-steps")
        .start_event("s")
        .service_task("t1", "step")
        .service_task("t2", "step")
        .end_event("e")
        .connect("s", "t1")
        .connect("t1", "t2")
        .connect("t2", "e")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert("two-steps".to_string(), "two.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let (instance, _) = server
        .create_for_stream(Some("two-steps".into()), None, Default::default())
        .await
        .expect("instance created");
    let complete = |job_key: String, business_id: &str| {
        let server = server.clone();
        let body: models::JobCompletionRequest =
            serde_json::from_value(serde_json::json!({ "businessId": business_id }))
                .expect("valid completion body");
        async move {
            server
                .complete_job_impl(&models::CompleteJobPathParams { job_key }, &Some(body))
                .await
                .expect("handler returns Ok")
        }
    };
    let activate = || async {
        server
            .activate_for_stream("step", "w", 1, 60_000, None)
            .await
            .into_iter()
            .next()
            .expect("a job activates")
            .job_key
            .0
    };

    let first = activate().await;
    let first_key = first.clone();
    assert!(matches!(
        complete(first.clone(), "").await,
        R::Status400_TheProvidedDataIsNotValid(_)
    ));
    assert!(matches!(
        complete(first, "order-1").await,
        R::Status204_TheJobWasCompletedSuccessfully
    ));
    let mut stamped = types::Nullable::Null;
    for _ in 0..200 {
        stamped = server.business_id_of(instance);
        if stamped != types::Nullable::Null {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(stamped, types::Nullable::Present("order-1".to_string()));

    let second = activate().await;
    // Each job snapshots the business id current at its creation: the first
    // job predates the assignment, the second was created after it.
    let job_bid = |key: &str| {
        let key: u64 = key.parse().expect("numeric job key");
        server
            .store
            .jobs()
            .into_iter()
            .find(|j| j.key == key)
            .expect("job row projected")
            .business_id
    };
    assert_eq!(job_bid(&first_key), None);
    assert_eq!(job_bid(&second).as_deref(), Some("order-1"));
    assert!(matches!(
        complete(second.clone(), "order-2").await,
        R::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(_)
    ));
    assert!(
        matches!(
            complete(second, "order-1").await,
            R::Status204_TheJobWasCompletedSuccessfully
        ),
        "the rejected completion left the job open; the identical id completes it"
    );
}

/// Camunda 8.10 `businessId` on publish/correlate (upstream #1291
/// re-sync): both REST paths stamp it on the instance a message start
/// event creates.
#[tokio::test]
async fn publish_and_correlate_stamp_business_id_on_message_start_instances() {
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("order-flow")
        .message_start_event("start", "order-placed")
        .user_task("review")
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("order-flow".to_string(), "order.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let apis::message::CorrelateMessageResponse::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(r) = server
            .correlate_message_impl(&models::MessageCorrelationRequest {
                business_id: Some("via-correlate".to_string()),
                name: "order-placed".to_string(),
                correlation_key: None,
                variables: None,
                tenant_id: None,
            })
            .await
            .unwrap()
        else {
            panic!("expected the message start to correlate");
        };
    let correlated: u64 = r.process_instance_key.0.parse().unwrap();

    let publish: models::MessagePublicationRequest = serde_json::from_value(serde_json::json!({
            "name": "order-placed", "businessId": "via-publish"}))
    .expect("valid publication");
    assert!(matches!(
        server.publish_message_impl(&publish).await.unwrap(),
        apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_)
    ));

    let mut stamped = Vec::new();
    for _ in 0..200 {
        stamped = server
            .store
            .process_instances()
            .into_iter()
            .map(|pi| (pi.key, pi.business_id))
            .collect();
        if stamped.len() == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    stamped.sort();
    assert_eq!(stamped.len(), 2, "both messages started an instance");
    assert!(stamped.contains(&(correlated, Some("via-correlate".to_string()))));
    assert!(
        stamped
            .iter()
            .any(|(_, b)| b.as_deref() == Some("via-publish"))
    );
}

/// #1300: a message that starts an instance through a message start event
/// is returned by `/correlated-message-subscriptions/search`, with the
/// businessId stamped on the created instance (returned and filterable).
#[tokio::test]
async fn message_start_correlations_are_searchable_with_business_id() {
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Resp;
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("order-flow")
        .message_start_event("start", "order-placed")
        .user_task("review")
        .end_event("end")
        .connect("start", "review")
        .connect("review", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("order-flow".to_string(), "order.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let publish: models::MessagePublicationRequest = serde_json::from_value(serde_json::json!({
            "name": "order-placed", "correlationKey": "c-9", "businessId": "biz-9"}))
    .expect("valid publication");
    assert!(matches!(
        server.publish_message_impl(&publish).await.unwrap(),
        apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_)
    ));

    let query: models::CorrelatedMessageSubscriptionSearchQuery =
        serde_json::from_value(serde_json::json!({"filter": {"businessId": "biz-9"}}))
            .expect("valid query");
    let mut items = Vec::new();
    for _ in 0..200 {
        let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(r) = server
            .search_correlated_message_subscriptions_impl(&Some(query.clone()))
            .await
            .unwrap()
        else {
            panic!("expected a search result");
        };
        items = r.items;
        if !items.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(items.len(), 1, "the message-start correlation is recorded");
    let item = &items[0];
    assert_eq!(item.message_name, "order-placed");
    assert_eq!(item.element_id, "start");
    assert_eq!(item.process_definition_id, "order-flow");
    assert_eq!(
        item.correlation_key,
        types::Nullable::Present("c-9".to_string())
    );
    assert_eq!(item.element_instance_key, types::Nullable::Null);
    assert_eq!(
        item.business_id,
        nullable_business_id(Some("biz-9".to_string()))
    );

    // The null elementInstanceKey must be absent to existence filters.
    for (exists, expected) in [(false, 1usize), (true, 0usize)] {
        let query: models::CorrelatedMessageSubscriptionSearchQuery =
            serde_json::from_value(serde_json::json!({"filter": {
                    "businessId": "biz-9",
                    "elementInstanceKey": {"$exists": exists}}}))
            .expect("valid query");
        let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(r) = server
            .search_correlated_message_subscriptions_impl(&Some(query))
            .await
            .unwrap()
        else {
            panic!("expected a search result");
        };
        assert_eq!(r.items.len(), expected, "$exists: {exists}");
    }
}

/// `ProcessDefinitionFilter.state` (upstream #1291 re-sync): Nano never
/// drains or deletes a definition, so `ACTIVE` matches every definition,
/// `DRAINING`/`DELETED` match none, and an out-of-enum value is a 400.
#[tokio::test]
async fn process_definition_search_honours_state_filter() {
    use apis::process_definition::SearchProcessDefinitionsResponse as Resp;
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("p")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert("p".to_string(), "p.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    // The read-model projection is asynchronous: wait until the deployed
    // definition is projected, or the unfiltered baseline below can race
    // the projection and undercount (seen under full-suite load).
    let mut projected = false;
    for _ in 0..300 {
        if server
            .store
            .process_definitions()
            .iter()
            .any(|pd| pd.process_id == "p")
        {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(projected, "the deployed definition is projected");
    let search = |state: &str| {
        let server = &server;
        let state = state.to_string();
        async move {
            server
                .search_process_definitions_impl(&Some(models::ProcessDefinitionSearchQuery {
                    page: None,
                    sort: None,
                    filter: Some(models::ProcessDefinitionFilter {
                        state: Some(state),
                        ..models::ProcessDefinitionFilter::new()
                    }),
                }))
                .await
                .unwrap()
        }
    };
    let count = |r: Resp| match r {
        Resp::Status200_TheProcessDefinitionSearchResult(r) => r.items.len(),
        other => panic!("expected 200, got {other:?}"),
    };
    let all = count(server.search_process_definitions_impl(&None).await.unwrap());
    assert!(all >= 1, "the deployed definition is searchable");
    assert_eq!(
        count(search("ACTIVE").await),
        all,
        "every definition is ACTIVE"
    );
    assert_eq!(count(search("DRAINING").await), 0);
    assert_eq!(count(search("DELETED").await), 0);
    assert!(matches!(
        search("BOGUS").await,
        Resp::Status400_TheProvidedDataIsNotValid(_)
    ));
}

/// `POST /v2/process-definitions/suspension` and `/resumption` (#2177):
/// suspend by key reports `SUSPENDED`, a repeat `ALREADY_SUSPENDED`; the
/// suspended version is `SUSPENDED` in search (excluded by `ACTIVE`) and
/// rejects new instances; `includeProcessInstances` suspends running
/// instances through a batch operation; resume by id reverses all of it;
/// an unknown definition is a 404.
#[tokio::test]
async fn process_definition_suspension_and_resumption() {
    use apis::process_definition::ResumeProcessDefinitionsResponse as Resume;
    use apis::process_definition::SearchProcessDefinitionsResponse as Search;
    use apis::process_definition::SuspendProcessDefinitionsResponse as Suspend;
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("susp")
        .start_event("s")
        .service_task("t", "susp-work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert("susp".to_string(), "susp.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let create_body =
        models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
            models::ProcessInstanceCreationInstructionById::new("susp".to_string()),
        );
    let created = match server.create_process_instance_impl(&create_body).await {
            Ok(apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(r)) => r,
            other => panic!("expected 200 create, got {other:?}"),
        };
    let def_key = created.process_definition_key.0.clone();
    let instance_key: u64 = created.process_instance_key.0.parse().expect("key");
    // Wait for the read model to project the definition and the instance.
    let mut projected = false;
    for _ in 0..400 {
        if server
            .store
            .process_definitions()
            .iter()
            .any(|d| d.process_id == "susp")
            && server
                .store
                .process_instances()
                .iter()
                .any(|i| i.key == instance_key)
        {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(projected, "definition and instance are projected");

    let suspend = |include: bool| {
        let server = &server;
        let key = def_key.clone();
        async move {
            let mut b = models::ProcessDefinitionSuspensionInstructionByKey::new(
                models::ProcessDefinitionKey(key),
            );
            b.include_process_instances = Some(include);
            server
                    .suspend_process_definitions_impl(
                        &models::ProcessDefinitionSuspensionInstruction::ProcessDefinitionSuspensionInstructionByKey(b),
                    )
                    .await
                    .unwrap()
        }
    };
    let state_of = |server: &ServerImpl, state: &str| {
        let state = state.to_string();
        let server = server.clone();
        async move {
            match server
                .search_process_definitions_impl(&Some(models::ProcessDefinitionSearchQuery {
                    page: None,
                    sort: None,
                    filter: Some(models::ProcessDefinitionFilter {
                        state: Some(state),
                        process_definition_id: Some(models::StringFilterProperty::String(
                            "susp".to_string(),
                        )),
                        ..models::ProcessDefinitionFilter::new()
                    }),
                }))
                .await
                .unwrap()
            {
                Search::Status200_TheProcessDefinitionSearchResult(r) => r.items.len(),
                other => panic!("expected 200, got {other:?}"),
            }
        }
    };

    // Suspend by key, with the running instances.
    let r = match suspend(true).await {
        Suspend::Status200_TheSuspensionRequestWasAccepted(r) => r,
        other => panic!("expected 200 suspension, got {other:?}"),
    };
    assert_eq!(r.process_definitions.len(), 1);
    assert_eq!(r.process_definitions[0].process_definition_key.0, def_key);
    assert_eq!(r.process_definitions[0].process_definition_version, 1);
    assert_eq!(r.process_definitions[0].outcome, "SUSPENDED");
    assert!(matches!(r.batch_operation_key, types::Nullable::Present(_)));

    // Creation is rejected while suspended.
    assert!(!matches!(
            server.create_process_instance_impl(&create_body).await,
            Ok(apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(_))
        ));
    // The running instance is suspended by the batch.
    let mut suspended = false;
    for _ in 0..400 {
        if server
            .store
            .process_instances()
            .iter()
            .any(|i| i.key == instance_key && i.state == ProcessInstanceState::Suspended)
        {
            suspended = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(
        suspended,
        "includeProcessInstances suspends the running instance"
    );

    // Search reports SUSPENDED and ACTIVE excludes it.
    let mut searched = false;
    for _ in 0..400 {
        if state_of(&server, "SUSPENDED").await == 1 {
            searched = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(searched, "the suspended version is SUSPENDED in search");
    assert_eq!(state_of(&server, "ACTIVE").await, 0);

    // Repeat: ALREADY_SUSPENDED, no batch without includeProcessInstances.
    let r = match suspend(false).await {
        Suspend::Status200_TheSuspensionRequestWasAccepted(r) => r,
        other => panic!("expected 200 suspension, got {other:?}"),
    };
    assert_eq!(r.process_definitions[0].outcome, "ALREADY_SUSPENDED");
    assert!(matches!(r.batch_operation_key, types::Nullable::Null));

    // Resume by id (all versions), with the instances.
    let mut by_id = models::ProcessDefinitionResumptionInstructionById::new("susp".to_string());
    by_id.include_process_instances = Some(true);
    let resume_body =
        models::ProcessDefinitionResumptionInstruction::ProcessDefinitionResumptionInstructionById(
            by_id,
        );
    let r = match server
        .resume_process_definitions_impl(&resume_body)
        .await
        .unwrap()
    {
        Resume::Status200_TheResumptionRequestWasAccepted(r) => r,
        other => panic!("expected 200 resumption, got {other:?}"),
    };
    assert_eq!(r.process_definitions.len(), 1);
    assert_eq!(r.process_definitions[0].outcome, "RESUMED");
    assert!(matches!(r.batch_operation_key, types::Nullable::Present(_)));
    assert!(matches!(
            server.create_process_instance_impl(&create_body).await,
            Ok(apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(_))
        ));
    let mut resumed = false;
    for _ in 0..400 {
        if server
            .store
            .process_instances()
            .iter()
            .any(|i| i.key == instance_key && i.state == ProcessInstanceState::Active)
        {
            resumed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(
        resumed,
        "includeProcessInstances resumes the suspended instance"
    );
    // Repeat resume: ALREADY_RESUMED.
    let r = match server
        .resume_process_definitions_impl(&resume_body)
        .await
        .unwrap()
    {
        Resume::Status200_TheResumptionRequestWasAccepted(r) => r,
        other => panic!("expected 200 resumption, got {other:?}"),
    };
    assert_eq!(r.process_definitions[0].outcome, "ALREADY_RESUMED");

    // Unknown definition: 404 (by key and by id), malformed key: 400.
    let unknown =
        models::ProcessDefinitionSuspensionInstruction::ProcessDefinitionSuspensionInstructionByKey(
            models::ProcessDefinitionSuspensionInstructionByKey::new(models::ProcessDefinitionKey(
                "999999".to_string(),
            )),
        );
    assert!(matches!(
        server
            .suspend_process_definitions_impl(&unknown)
            .await
            .unwrap(),
        Suspend::Status404_NoProcessDefinitionMatchesTheRequest(_)
    ));
    let unknown_id =
        models::ProcessDefinitionResumptionInstruction::ProcessDefinitionResumptionInstructionById(
            models::ProcessDefinitionResumptionInstructionById::new("nope".to_string()),
        );
    assert!(matches!(
        server
            .resume_process_definitions_impl(&unknown_id)
            .await
            .unwrap(),
        Resume::Status404_NoProcessDefinitionMatchesTheRequest(_)
    ));
    let malformed =
        models::ProcessDefinitionSuspensionInstruction::ProcessDefinitionSuspensionInstructionByKey(
            models::ProcessDefinitionSuspensionInstructionByKey::new(models::ProcessDefinitionKey(
                "abc".to_string(),
            )),
        );
    assert!(matches!(
        server
            .suspend_process_definitions_impl(&malformed)
            .await
            .unwrap(),
        Suspend::Status400_TheProvidedDataIsNotValid(_)
    ));
}

/// `businessId` filters on the message-subscription, correlated
/// message-subscription and decision-instance searches (upstream #1291
/// re-sync). The id is the owning process instance's, so each filter must
/// select exactly the rows of the tagged instance.
#[tokio::test]
async fn business_id_filters_select_rows_of_the_tagged_instance() {
    use apis::decision_instance::SearchDecisionInstancesResponse as DecResp;
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as CorrResp;
    use apis::message_subscription::SearchMessageSubscriptionsResponse as SubResp;
    let server = ServerImpl::default();

    let dmn_xml = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greeting-drg" name="Greeting DRG">
          <decision id="greeting" name="Greeting">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
            </decisionTable>
          </decision>
          <decision id="farewell" name="Farewell">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i2"><inputExpression id="e2" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o2" name="result" typeRef="string" />
              <rule id="r2"><inputEntry id="ie2"><text>"en"</text></inputEntry>
                <outputEntry id="oe2"><text>"bye"</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##;
    let drg = nanobpmn_engine_core::dmn::parse_dmn(dmn_xml).expect("valid DMN");
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "greeting.dmn".to_string());
    // Tagged and untagged instances evaluate *different* decisions: repeat
    // evaluations of one decision currently collide in the read model
    // (#1292), which would hide the untagged row this test must exclude.
    let parter = ProcessBuilder::new("parter")
        .start_event("s")
        .business_rule_task("decide", "farewell", Some("farewell".to_string()))
        .end_event("e")
        .connect("s", "decide")
        .connect("decide", "e")
        .build()
        .expect("valid businessRuleTask process");
    let greeter = ProcessBuilder::new("greeter")
        .start_event("s")
        .business_rule_task("decide", "greeting", Some("greeting".to_string()))
        .end_event("e")
        .connect("s", "decide")
        .connect("decide", "e")
        .build()
        .expect("valid businessRuleTask process");
    let waiter = ProcessBuilder::new("waiter")
        .start_event("s")
        .message_intermediate_catch_event("await", "OrderPlaced", "orderId")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process");
    let mut names = std::collections::HashMap::new();
    names.insert("greeter".to_string(), "greeter.bpmn".to_string());
    names.insert("parter".to_string(), "parter.bpmn".to_string());
    names.insert("waiter".to_string(), "waiter.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![greeter, parter, waiter],
            &names,
            vec![drg],
            &drg_names,
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let create = |body: serde_json::Value| {
        let server = &server;
        async move {
            let body: models::ProcessInstanceCreationInstruction =
                serde_json::from_value(body).expect("valid creation instruction");
            let apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(r) =
                    server.create_process_instance_impl(&body).await.unwrap()
                else {
                    panic!("create failed");
                };
            r.process_instance_key.0
        }
    };
    let tagged_waiter = create(serde_json::json!({
            "processDefinitionId": "waiter", "businessId": "biz-A",
            "variables": {"orderId": "A1"}}))
    .await;
    let untagged_waiter = create(serde_json::json!({
            "processDefinitionId": "waiter", "variables": {"orderId": "B1"}}))
    .await;
    let tagged_greeter = create(serde_json::json!({
            "processDefinitionId": "greeter", "businessId": "biz-G",
            "variables": {"lang": "en"}}))
    .await;
    let untagged_parter = create(serde_json::json!({
            "processDefinitionId": "parter", "variables": {"lang": "en"}}))
    .await;

    let biz = |v: &str| Some(models::StringFilterProperty::String(v.to_string()));
    let subs = |b: &str| {
        let server = &server;
        let b = b.to_string();
        async move {
            let q = models::MessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(models::MessageSubscriptionFilter {
                    business_id: biz(&b),
                    ..models::MessageSubscriptionFilter::new()
                }),
            };
            let SubResp::Status200_TheMessageSubscriptionSearchResult(r) = server
                .search_message_subscriptions_impl(&Some(q))
                .await
                .unwrap()
            else {
                panic!("expected 200");
            };
            r.items
                .into_iter()
                .map(|i| match i.process_instance_key {
                    types::Nullable::Present(k) => k.0,
                    types::Nullable::Null => String::new(),
                })
                .collect::<Vec<_>>()
        }
    };
    let decisions = |b: &str| {
        let server = &server;
        let b = b.to_string();
        async move {
            let q = models::DecisionInstanceSearchQuery {
                page: None,
                sort: None,
                filter: Some(models::DecisionInstanceFilter {
                    business_id: biz(&b),
                    ..models::DecisionInstanceFilter::new()
                }),
            };
            let DecResp::Status200_TheDecisionInstanceSearchResult(r) = server
                .search_decision_instances_impl(&Some(q))
                .await
                .unwrap()
            else {
                panic!("expected 200");
            };
            r.items
                .into_iter()
                .map(|i| match i.process_instance_key {
                    types::Nullable::Present(k) => k.0,
                    types::Nullable::Null => String::new(),
                })
                .collect::<Vec<_>>()
        }
    };
    // Wait until both subscriptions and both decision instances project.
    for _ in 0..200 {
        let all_subs = match server
            .search_message_subscriptions_impl(&None)
            .await
            .unwrap()
        {
            SubResp::Status200_TheMessageSubscriptionSearchResult(r) => r.items.len(),
            _ => 0,
        };
        let all_dec = match server.search_decision_instances_impl(&None).await.unwrap() {
            DecResp::Status200_TheDecisionInstanceSearchResult(r) => r.items.len(),
            _ => 0,
        };
        if all_subs == 2 && all_dec == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(subs("biz-A").await, vec![tagged_waiter.clone()]);
    assert!(subs("nope").await.is_empty());
    assert_eq!(decisions("biz-G").await, vec![tagged_greeter.clone()]);
    assert!(decisions("nope").await.is_empty());

    // `businessId` sort (new upstream sort value): an absent id sorts as
    // empty, so ASC puts untagged rows first — the reverse of the key order
    // (tagged instances were created first), which a wildcard fallback
    // would return.
    let by_business_id =
        |order: &str| serde_json::json!({"sort": [{"field": "businessId", "order": order}]});
    let sorted_subs = |order: &str| {
        let q: models::MessageSubscriptionSearchQuery =
            serde_json::from_value(by_business_id(order)).expect("valid query");
        let server = &server;
        async move {
            let SubResp::Status200_TheMessageSubscriptionSearchResult(r) = server
                .search_message_subscriptions_impl(&Some(q))
                .await
                .unwrap()
            else {
                panic!("expected 200");
            };
            r.items
                .into_iter()
                .map(|i| match i.process_instance_key {
                    types::Nullable::Present(k) => k.0,
                    types::Nullable::Null => String::new(),
                })
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        sorted_subs("ASC").await,
        vec![untagged_waiter.clone(), tagged_waiter.clone()]
    );
    assert_eq!(
        sorted_subs("DESC").await,
        vec![tagged_waiter.clone(), untagged_waiter.clone()]
    );
    let sorted_decisions = |order: &str| {
        let q: models::DecisionInstanceSearchQuery =
            serde_json::from_value(by_business_id(order)).expect("valid query");
        let server = &server;
        async move {
            let DecResp::Status200_TheDecisionInstanceSearchResult(r) = server
                .search_decision_instances_impl(&Some(q))
                .await
                .unwrap()
            else {
                panic!("expected 200");
            };
            r.items
                .into_iter()
                .map(|i| match i.process_instance_key {
                    types::Nullable::Present(k) => k.0,
                    types::Nullable::Null => String::new(),
                })
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        sorted_decisions("ASC").await,
        vec![untagged_parter.clone(), tagged_greeter.clone()]
    );
    assert_eq!(
        sorted_decisions("DESC").await,
        vec![tagged_greeter.clone(), untagged_parter.clone()]
    );
    let pis: models::ProcessInstanceSearchQuery =
        serde_json::from_value(by_business_id("ASC")).expect("valid query");
    let apis::process_instance::SearchProcessInstancesResponse::Status200_TheProcessInstanceSearchResult(r) =
            server.search_process_instances_impl(&Some(pis)).await.unwrap()
        else {
            panic!("expected 200");
        };
    let pi_order: Vec<String> = r
        .items
        .into_iter()
        .map(|i| i.process_instance_key.0)
        .collect();
    assert_eq!(
        pi_order,
        vec![
            untagged_waiter.clone(),
            untagged_parter.clone(),
            tagged_waiter.clone(),
            tagged_greeter.clone()
        ],
        "null ids first (key tie-break), then biz-A < biz-G"
    );

    // Correlate both waiters; only the tagged one matches the filter.
    for key in ["A1", "B1"] {
        let resp = server
            .correlate_message_impl(&models::MessageCorrelationRequest {
                business_id: None,
                name: "OrderPlaced".to_string(),
                correlation_key: Some(key.to_string()),
                variables: None,
                tenant_id: None,
            })
            .await
            .expect("correlate returns");
        assert!(matches!(
                resp,
                apis::message::CorrelateMessageResponse::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(_)
            ));
    }
    let corr = |b: &str| {
        let server = &server;
        let b = b.to_string();
        async move {
            let q = models::CorrelatedMessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(models::CorrelatedMessageSubscriptionFilter {
                    business_id: biz(&b),
                    ..models::CorrelatedMessageSubscriptionFilter::new()
                }),
            };
            let CorrResp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(r) = server
                .search_correlated_message_subscriptions_impl(&Some(q))
                .await
                .unwrap()
            else {
                panic!("expected 200");
            };
            r.items
                .into_iter()
                .map(|i| i.process_instance_key.0)
                .collect::<Vec<_>>()
        }
    };
    for _ in 0..200 {
        if match server
            .search_correlated_message_subscriptions_impl(&None)
            .await
            .unwrap()
        {
            CorrResp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(r) => r.items.len(),
            _ => 0,
        } == 2
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(corr("biz-A").await, vec![tagged_waiter.clone()]);
    assert!(corr("nope").await.is_empty());
    let sorted_corr = |order: &str| {
        let q: models::CorrelatedMessageSubscriptionSearchQuery =
            serde_json::from_value(by_business_id(order)).expect("valid query");
        let server = &server;
        async move {
            let CorrResp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(r) = server
                .search_correlated_message_subscriptions_impl(&Some(q))
                .await
                .unwrap()
            else {
                panic!("expected 200");
            };
            r.items
                .into_iter()
                .map(|i| i.process_instance_key.0)
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        sorted_corr("ASC").await,
        vec![untagged_waiter.clone(), tagged_waiter.clone()]
    );
    assert_eq!(
        sorted_corr("DESC").await,
        vec![tagged_waiter, untagged_waiter]
    );
}

#[tokio::test]
async fn business_rule_task_records_a_decision_instance_in_the_read_model() {
    // Phase 5 parity: a `businessRuleTask` evaluation emits a `DecisionEvaluated`
    // event that the read-model exporter projects into a queryable decision
    // instance, surfaced by the search + get DecisionInstance endpoints.
    use apis::decision_instance::GetDecisionInstanceResponse as GetResp;
    use apis::decision_instance::SearchDecisionInstancesResponse as SearchResp;
    let server = ServerImpl::default();

    let dmn_xml = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greeting-drg" name="Greeting DRG">
          <decision id="greeting" name="Greeting">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
              <rule id="r2"><inputEntry id="ie2"><text>"de"</text></inputEntry>
                <outputEntry id="oe2"><text>"hallo"</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##;
    let drg = nanobpmn_engine_core::dmn::parse_dmn(dmn_xml).expect("valid DMN");
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "greeting.dmn".to_string());

    let proc = ProcessBuilder::new("greeter")
        .start_event("s")
        .business_rule_task("decide", "greeting", Some("greeting".to_string()))
        .end_event("e")
        .connect("s", "decide")
        .connect("decide", "e")
        .build()
        .expect("valid businessRuleTask process");
    let mut proc_names = std::collections::HashMap::new();
    proc_names.insert("greeter".to_string(), "greeter.bpmn".to_string());

    server
        .deploy_resources_locally(vec![proc], &proc_names, vec![drg], &drg_names, "<default>")
        .await
        .expect("mixed dmn+bpmn deploy succeeds");

    let mut variables = std::collections::BTreeMap::new();
    variables.insert("lang".to_string(), Value::Str("de".into()));
    let (instance_key, completed) = server
        .create_for_stream(Some("greeter".into()), None, variables)
        .await
        .expect("create the businessRuleTask instance");
    assert!(completed, "the businessRuleTask completes synchronously");

    // The read model is populated by the async exporter thread; poll the
    // search endpoint until the decision instance is projected.
    let mut found = None;
    for _ in 0..200 {
        let resp = server
            .search_decision_instances_impl(&None)
            .await
            .expect("search returns a response");
        let SearchResp::Status200_TheDecisionInstanceSearchResult(result) = resp else {
            panic!("expected a 200 search result");
        };
        if let Some(item) = result.items.into_iter().next() {
            found = Some(item);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let item = found.expect("the decision instance is projected into the read model");
    assert_eq!(item.decision_definition_id, "greeting");
    assert_eq!(item.decision_definition_name, "Greeting");
    assert_eq!(
        item.decision_definition_type,
        models::DecisionDefinitionTypeEnum::DecisionTable
    );
    assert_eq!(item.result, "\"hallo\"");
    assert_eq!(item.state, models::DecisionInstanceStateEnum::Evaluated);
    assert!(
        matches!(&item.process_instance_key, nanobpm_gateway_rest::types::Nullable::Present(k) if k.0 == instance_key.to_string()),
        "the decision instance links back to its process instance"
    );
    assert!(
        matches!(
            &item.process_definition_key,
            nanobpm_gateway_rest::types::Nullable::Present(_)
        ),
        "the owning process definition key is resolved"
    );

    // Fetch the same instance by its composite id; the get result carries the
    // evaluated-input/matched-rule audit trail.
    let path = models::GetDecisionInstancePathParams {
        decision_evaluation_instance_key: item.decision_evaluation_instance_key.clone(),
    };
    let resp = server
        .get_decision_instance_impl(&path)
        .await
        .expect("get returns a response");
    let GetResp::Status200_TheDecisionInstanceIsSuccessfullyReturned(got) = resp else {
        panic!("expected a 200 get result");
    };
    assert_eq!(got.decision_definition_id, "greeting");
    assert_eq!(got.evaluated_inputs.len(), 1);
    assert_eq!(got.evaluated_inputs[0].input_value, "\"de\"");
    assert_eq!(got.matched_rules.len(), 1);
    assert_eq!(got.matched_rules[0].evaluated_outputs.len(), 1);
    assert_eq!(
        got.matched_rules[0].evaluated_outputs[0].output_value,
        "\"hallo\""
    );

    // An unknown composite id is a 404.
    let missing = models::GetDecisionInstancePathParams {
        decision_evaluation_instance_key: "999999-9".to_string(),
    };
    let resp = server
        .get_decision_instance_impl(&missing)
        .await
        .expect("get returns a response");
    assert!(
        matches!(
            resp,
            GetResp::Status404_TheDecisionInstanceWithTheGivenKeyWasNotFound(_)
        ),
        "an unknown decision instance id is a 404"
    );
}

/// #1292 (Copilot): the legacy (non-segmented) read-model rebuild must
/// demux a standalone evaluation (no process instance) to the shard its
/// evaluation key encodes — where live deletion routes — not `partition_of(0)`.
#[test]
fn legacy_rebuild_routes_standalone_decision_instances_to_the_evaluation_key_shard() {
    use nanobpmn_engine_core::{DecisionReference, Engine};
    let mut engine = Engine::with_partition(1);
    let mut events = engine
        .apply_command(Command::DeployDecisionRequirements(vec![issue_1292_drg(
            "hallo",
        )]))
        .expect("deploy the DRG");
    let mut variables = std::collections::BTreeMap::new();
    variables.insert(
        "lang".to_string(),
        nanobpmn_engine_core::Value::Str("de".into()),
    );
    let evaluated = engine
        .apply_command(Command::EvaluateDecision {
            decision: DecisionReference::Id("root".into()),
            variables,
        })
        .expect("evaluate");
    let evaluation_key = evaluated
        .iter()
        .find_map(Event::decision_evaluation_key)
        .expect("a journaled evaluation");
    assert_eq!(nanobpmn_engine_core::partition_of(evaluation_key), 1);
    events.extend(evaluated);

    let read_model = readstore::ReadModel::in_memory_partitions(&[0, 1]);
    let shards = read_model.shards();
    rebuild_read_model_legacy(&shards, &events, 2);
    let rows = |p: u64| {
        shards
            .iter()
            .find(|(pid, _)| *pid == p)
            .expect("shard")
            .1
            .decision_instances()
            .len()
    };
    assert_eq!(
        (rows(0), rows(1)),
        (0, 2),
        "rows live in the evaluation key's shard"
    );

    // ...so the deletion (routed the same way) retracts them on rebuild.
    events.push(Event::DecisionInstanceDeleted {
        instance_key: 0,
        decision_evaluation_key: evaluation_key,
    });
    rebuild_read_model_legacy(&shards, &events, 2);
    assert_eq!((rows(0), rows(1)), (0, 0));
}

/// PR #1786 review (#1434): the legacy read-model rebuild must route a
/// message-start correlation by its producing partition, not by a foreign
/// shared message key — otherwise a node owning partitions 0 and 2 loses
/// the correlation history of a key minted on partition 3.
#[test]
fn legacy_rebuild_ignores_a_foreign_shared_message_key() {
    let events = vec![Event::MessageStartEventCorrelated {
        message_key: nanobpmn_engine_core::compose_key(3, 1),
        subscription_key: nanobpmn_engine_core::compose_key(0, 1),
        process_definition_key: nanobpmn_engine_core::compose_key(0, 1),
        process_id: "p".to_string(),
        instance_key: nanobpmn_engine_core::compose_key(0, 2),
        element_id: "s".into(),
        message_name: "m".to_string(),
        correlation_key: "c".to_string(),
        lock_partition: None,
    }];
    let read_model = readstore::ReadModel::in_memory_partitions(&[0, 2]);
    let shards = read_model.shards();
    rebuild_read_model_legacy(&shards, &events, 4);
    let rows = |p: u64| {
        shards
            .iter()
            .find(|(pid, _)| *pid == p)
            .expect("shard")
            .1
            .correlated_message_subscriptions()
            .len()
    };
    assert_eq!((rows(0), rows(2)), (1, 0), "history kept on partition 0");
}

/// Issue #1292 fixture: a two-decision DRG (`root` requires `base`). `base`
/// maps `lang = "de"` to `base_output`; `root` echoes it, unless
/// `lang = "xx"`, where two `root` rules match under a UNIQUE hit policy so
/// `root` fails after `base` succeeded (Zeebe's FAILED-evaluation shape).
fn issue_1292_drg(base_output: &str) -> nanobpmn_engine_core::dmn::DecisionRequirementsGraph {
    let xml = format!(
        r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greet-drg" name="Greet DRG">
          <decision id="base" name="Base">
            <decisionTable hitPolicy="FIRST">
              <input id="bi"><inputExpression id="be" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="bo" name="base" typeRef="string" />
              <rule id="b1"><inputEntry id="bie1"><text>"de"</text></inputEntry>
                <outputEntry id="boe1"><text>"{base_output}"</text></outputEntry></rule>
              <rule id="b2"><inputEntry id="bie2"><text>-</text></inputEntry>
                <outputEntry id="boe2"><text>"other"</text></outputEntry></rule>
            </decisionTable>
          </decision>
          <decision id="root" name="Root">
            <informationRequirement id="ir"><requiredDecision href="#base" /></informationRequirement>
            <decisionTable hitPolicy="UNIQUE">
              <input id="ri"><inputExpression id="re" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="ro" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="rie1"><text>"xx"</text></inputEntry>
                <outputEntry id="roe1"><text>"a"</text></outputEntry></rule>
              <rule id="r2"><inputEntry id="rie2"><text>"xx"</text></inputEntry>
                <outputEntry id="roe2"><text>"b"</text></outputEntry></rule>
              <rule id="r3"><inputEntry id="rie3"><text>not("xx")</text></inputEntry>
                <outputEntry id="roe3"><text>base</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##
    );
    nanobpmn_engine_core::dmn::parse_dmn(&xml).expect("valid issue-1292 DMN")
}

/// Deploys [`issue_1292_drg`] plus, when `with_process`, a `greeter`
/// process whose businessRuleTask evaluates `root`.
async fn deploy_issue_1292(server: &ServerImpl, base_output: &str, with_process: bool) {
    let drg = issue_1292_drg(base_output);
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "greet.dmn".to_string());
    let mut procs = Vec::new();
    let mut proc_names = std::collections::HashMap::new();
    if with_process {
        procs.push(
            ProcessBuilder::new("greeter")
                .start_event("s")
                .business_rule_task("decide", "root", Some("greeting".to_string()))
                .end_event("e")
                .connect("s", "decide")
                .connect("decide", "e")
                .build()
                .expect("valid businessRuleTask process"),
        );
        proc_names.insert("greeter".to_string(), "greeter.bpmn".to_string());
    }
    server
        .deploy_resources_locally(procs, &proc_names, vec![drg], &drg_names, "<default>")
        .await
        .expect("deploy succeeds");
}

/// Starts a `greeter` instance with `lang`, returning its key.
async fn start_greeter(server: &ServerImpl, lang: &str) -> u64 {
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("lang".to_string(), Value::Str(lang.into()));
    server
        .create_for_stream(Some("greeter".into()), None, variables)
        .await
        .expect("create the businessRuleTask instance")
        .0
}

/// Polls the decision-instance search until `n` rows are projected (the read
/// model is fed by the async exporter thread), sorted by composite id.
async fn decision_rows(server: &ServerImpl, n: usize) -> Vec<models::DecisionInstanceResult> {
    use apis::decision_instance::SearchDecisionInstancesResponse as SearchResp;
    let mut items = Vec::new();
    for _ in 0..300 {
        let SearchResp::Status200_TheDecisionInstanceSearchResult(result) = server
            .search_decision_instances_impl(&None)
            .await
            .expect("search returns a response")
        else {
            panic!("expected a 200 search result");
        };
        items = result.items;
        // Exactly `n`: the projection is asynchronous, and rows may be
        // arriving (evaluations) or leaving (deletions).
        if items.len() == n {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(items.len(), n, "decision-instance rows: {items:#?}");
    items.sort_by(|a, b| {
        a.decision_evaluation_instance_key
            .cmp(&b.decision_evaluation_instance_key)
    });
    items
}

/// #2241: a partition-0 Raft leader that does NOT statically own partition
/// 0 (a failover leader) installs every deployment and definition
/// suspension into its owned partitions. The broadcast skips the sender
/// and its partition-0 replica journals nothing under an owned partition,
/// so the install must itself be durable: after the node's independent
/// restart (a cold durable recovery of only its own journal) every owned
/// partition still resolves the definition AND its suspension.
#[tokio::test]
async fn non_owning_partition0_leader_journals_deployments_and_suspensions() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-2241-failover-leader-durable-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    // Node 1 of 2: owns partitions 1 and 3, never partition 0.
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec!["http://n0".into(), "http://n1".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let owned = topology.local_partitions();
    assert!(!owned.contains(&0), "the node must not own partition 0");
    let (writer, recovery) = SharedWriter::open_segmented(&dir, &owned, 4, None).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);

    // The events partition 0's replica folded from the Raft log: a deploy
    // and then a suspension of the deployed version.
    let mut p0 = Journal::in_memory_partition(0);
    let proc = ProcessBuilder::new("failover-leader-2241")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    let (deployed, _) = p0
        .apply_command(Command::DeployResources(vec![proc]))
        .expect("deploy on partition 0");
    let pdk = deployed
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .expect("ProcessDeployed emitted");
    let (suspended, _) = p0
        .apply_command(Command::SetProcessDefinitionSuspension {
            process_definition_key: pdk,
            suspended: true,
        })
        .expect("suspend on partition 0");
    assert!(!suspended.is_empty(), "the suspension changed state");

    server
        .replicate_deployment(&Arc::new(deployed.to_vec()))
        .await;
    server
        .replicate_deployment(&Arc::new(suspended.to_vec()))
        .await;
    drop(server);
    drop(writer);

    // Independent restart: recover the node's own journal only.
    let recovery = seglog::recover_multi(&dir, &owned, 4, None).expect("recover");
    assert_eq!(recovery.engines.len(), owned.len());
    for (p, engine) in &recovery.engines {
        assert!(
            engine.state().process_by_key(pdk).is_some(),
            "partition {p} lost the failover leader's deployment on restart"
        );
        assert!(
            engine.state().suspended_process_definitions.contains(&pdk),
            "partition {p} lost the failover leader's suspension on restart"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1606: `DeleteDecisionInstanceRequest.operationReference` is threaded
/// through to the `_ref` funnel, so the journaled `DecisionInstanceDeleted`
/// record carries the request's reference. Disk-backed: asserts the
/// persisted envelope, so a regression back to `None` turns this red.
#[tokio::test]
async fn delete_decision_instance_stamps_operation_reference() {
    use apis::decision_instance::DeleteDecisionInstanceResponse as DelResp;
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-1606-delete-decision-ref-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://n0".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 4, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);

    deploy_issue_1292(&server, "hallo", true).await;
    start_greeter(&server, "de").await;
    let rows = decision_rows(&server, 2).await;
    let eval_key = rows[0].decision_evaluation_key.0.clone();
    let eval_key_num: u64 = eval_key.parse().expect("numeric evaluation key");

    const DELETE_REF: i64 = 0x0016_0605;
    let resp = server
        .delete_decision_instance_impl(
            &models::DeleteDecisionInstancePathParams {
                decision_evaluation_key: eval_key,
            },
            &Some(models::DeleteDecisionInstanceRequest {
                operation_reference: Some(DELETE_REF),
            }),
        )
        .await
        .expect("delete returns a response");
    assert!(
        matches!(
            resp,
            DelResp::Status204_TheDecisionInstanceIsMarkedForDeletion
        ),
        "delete must succeed: {resp:?}"
    );

    drop(server);
    let records: Vec<nanobpmn_engine_core::Record> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
        })
        .flat_map(|p| seglog::read_segment_records(&p).unwrap())
        .collect();
    let refs: Vec<Option<i64>> = records
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::DecisionInstanceDeleted { decision_evaluation_key, .. }
                    if *decision_evaluation_key == eval_key_num
            )
        })
        .map(|r| r.operation_reference)
        .collect();
    assert!(
        !refs.is_empty(),
        "no DecisionInstanceDeleted journaled: {records:?}"
    );
    assert!(
        refs.iter().all(|r| *r == Some(DELETE_REF)),
        "the deletion record carries the request's reference: {refs:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Issue #1292 (Zeebe parity): every evaluation of the same decision is its
/// own decision instance, keyed by a per-evaluation key minted from the
/// partition key generator (`BpmnDecisionBehavior` → `keyGenerator.nextKey()`)
/// — not by the decision definition key, which collided so every evaluation
/// after the first was silently dropped. Each evaluated decision is
/// `"{decisionEvaluationKey}-{n}"` (1-based, evaluation order) and deletion
/// retracts exactly one evaluation.
#[tokio::test]
async fn repeat_business_rule_task_evaluations_are_distinct_decision_instances() {
    use apis::decision_instance::DeleteDecisionInstanceResponse as DelResp;
    let server = ServerImpl::default();
    deploy_issue_1292(&server, "hallo", true).await;
    let first = start_greeter(&server, "de").await;
    let second = start_greeter(&server, "de").await;

    let rows = decision_rows(&server, 4).await;
    let mut evaluations: std::collections::BTreeMap<String, Vec<&models::DecisionInstanceResult>> =
        Default::default();
    for row in &rows {
        evaluations
            .entry(row.decision_evaluation_key.0.clone())
            .or_default()
            .push(row);
    }
    assert_eq!(
        evaluations.len(),
        2,
        "two evaluations, two evaluation keys: {rows:#?}"
    );
    let mut owners = Vec::new();
    for (eval_key, rows) in &evaluations {
        let ids: Vec<&str> = rows
            .iter()
            .map(|r| r.decision_evaluation_instance_key.as_str())
            .collect();
        assert_eq!(ids, vec![format!("{eval_key}-1"), format!("{eval_key}-2")]);
        assert_eq!(rows[0].decision_definition_id, "base");
        assert_eq!(rows[1].decision_definition_id, "root");
        assert_ne!(
            eval_key, &rows[1].decision_definition_key.0,
            "the evaluation key is minted per evaluation, not the definition key"
        );
        let nanobpm_gateway_rest::types::Nullable::Present(pi) = &rows[0].process_instance_key
        else {
            panic!("a businessRuleTask evaluation links to its process instance");
        };
        assert!(
            rows.iter()
                .all(|r| r.process_instance_key == rows[0].process_instance_key)
        );
        owners.push(pi.0.parse::<u64>().expect("numeric instance key"));
    }
    owners.sort_unstable();
    let mut expected = vec![first, second];
    expected.sort_unstable();
    assert_eq!(
        owners, expected,
        "each evaluation belongs to its own instance"
    );

    // Deleting one evaluation retracts exactly its rows.
    let (gone, kept) = {
        let mut keys = evaluations.keys();
        (keys.next().unwrap().clone(), keys.next().unwrap().clone())
    };
    let resp = server
        .delete_decision_instance_impl(
            &models::DeleteDecisionInstancePathParams {
                decision_evaluation_key: gone.clone(),
            },
            &None,
        )
        .await
        .expect("delete returns a response");
    assert!(matches!(
        resp,
        DelResp::Status204_TheDecisionInstanceIsMarkedForDeletion
    ));
    let mut remaining = Vec::new();
    for _ in 0..300 {
        remaining = server.store.decision_instances();
        if remaining.len() == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(remaining.len(), 2, "only the deleted evaluation's rows go");
    assert!(
        remaining
            .iter()
            .all(|r| r.decision_evaluation_key.to_string() == kept)
    );
}

/// Issue #1292 (Zeebe parity): each evaluated decision reports the exact
/// definition (key + version) that was evaluated, resolved within the
/// evaluated DRG (Zeebe stamps `decisionKey`/`decisionVersion` per evaluated
/// decision at evaluation time). A lookup by `decision_id` alone returned an
/// arbitrary version once a decision was redeployed.
#[tokio::test]
async fn decision_instance_reports_the_evaluated_version_after_redeploy() {
    let server = ServerImpl::default();
    deploy_issue_1292(&server, "hallo", true).await;
    deploy_issue_1292(&server, "servus", false).await;
    let mut defs = Vec::new();
    for _ in 0..300 {
        defs = server.store.decision_definitions();
        if defs.len() == 4 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let key_of = |id: &str, version: i32| {
        defs.iter()
            .find(|d| d.decision_id == id && d.version == version)
            .unwrap_or_else(|| panic!("{id} v{version} projected: {defs:#?}"))
            .decision_key
            .to_string()
    };
    start_greeter(&server, "de").await;

    let rows = decision_rows(&server, 2).await;
    let (base, root) = (&rows[0], &rows[1]);
    assert_eq!(
        root.result, "\"servus\"",
        "the latest DRG version is evaluated"
    );
    assert_eq!(base.decision_definition_id, "base");
    assert_eq!(base.decision_definition_version, 2);
    assert_eq!(base.decision_definition_key.0, key_of("base", 2));
    assert_eq!(root.decision_definition_version, 2);
    assert_eq!(root.decision_definition_key.0, key_of("root", 2));
    assert_eq!(base.root_decision_definition_key.0, key_of("root", 2));
}

/// Issue #1292 (Zeebe parity): a failed businessRuleTask evaluation still
/// records a decision instance next to its incident (Zeebe writes a
/// `DecisionEvaluation:FAILED` record). Like Camunda's exporter, the failed
/// decision — the last one evaluated — is FAILED and carries the failure
/// message; the required decisions that succeeded before it stay EVALUATED.
#[tokio::test]
async fn failed_business_rule_task_evaluation_records_a_failed_decision_instance() {
    let server = ServerImpl::default();
    deploy_issue_1292(&server, "hallo", true).await;
    let instance = start_greeter(&server, "xx").await;

    let rows = decision_rows(&server, 2).await;
    let (base, root) = (&rows[0], &rows[1]);
    assert_eq!(base.decision_evaluation_key, root.decision_evaluation_key);
    assert_eq!(base.decision_definition_id, "base");
    assert_eq!(base.state, models::DecisionInstanceStateEnum::Evaluated);
    assert_eq!(
        base.evaluation_failure,
        nanobpm_gateway_rest::types::Nullable::Null
    );
    assert_eq!(root.decision_definition_id, "root");
    assert_eq!(root.state, models::DecisionInstanceStateEnum::Failed);
    let nanobpm_gateway_rest::types::Nullable::Present(message) = &root.evaluation_failure else {
        panic!("the failed decision carries its failure message: {root:#?}");
    };
    assert!(!message.is_empty());
    assert_eq!(root.result, "null", "a failed decision has no output");
    assert_eq!(
        root.process_instance_key,
        nanobpm_gateway_rest::types::Nullable::Present(models::ProcessInstanceKey(
            instance.to_string()
        ))
    );
}

/// Issue #1292 (Zeebe parity): the standalone EvaluateDecision API is a
/// journaled command (`DecisionEvaluationEvaluateProcessor`): each call mints
/// a fresh evaluation key, returned as both `decisionEvaluationKey` and the
/// deprecated `decisionInstanceKey`, records a decision instance with no
/// process instance, and numbers each evaluated decision
/// `"{decisionEvaluationKey}-{n}"`, resolved within the evaluated DRG
/// version. A failed evaluation is still a 200 carrying the failure, and is
/// recorded as a FAILED decision instance.
#[tokio::test]
async fn standalone_decision_evaluation_is_journaled_with_a_minted_key() {
    use apis::decision_instance::GetDecisionInstanceResponse as GetResp;
    use nanobpm_gateway_rest::apis::decision_definition::EvaluateDecisionResponse as Resp;
    use nanobpm_gateway_rest::types::Nullable;
    let server = ServerImpl::default();
    deploy_issue_1292(&server, "hallo", false).await;
    let evaluate = |instruction: models::DecisionEvaluationInstruction| {
        let server = &server;
        async move {
            match server
                .evaluate_decision_impl(&instruction)
                .await
                .expect("handler returns a response")
            {
                Resp::Status200_TheDecisionWasEvaluated(r) => r,
                other => panic!("expected a 200 evaluation, got {other:?}"),
            }
        }
    };
    let by_id = |lang: &str| {
        let mut variables = std::collections::HashMap::new();
        variables.insert(
            "lang".to_string(),
            nanobpm_gateway_rest::types::Object(serde_json::json!(lang)),
        );
        let mut b = models::DecisionEvaluationById::new("root".to_string());
        b.variables = Some(variables);
        models::DecisionEvaluationInstruction::DecisionEvaluationById(b)
    };

    let one = evaluate(by_id("de")).await;
    let two = evaluate(by_id("de")).await;
    for r in [&one, &two] {
        assert_eq!(r.output, "\"hallo\"");
        assert_eq!(r.decision_evaluation_key.0, r.decision_instance_key.0);
        assert_ne!(r.decision_evaluation_key.0, r.decision_definition_key.0);
        let ids: Vec<&str> = r
            .evaluated_decisions
            .iter()
            .map(|d| d.decision_evaluation_instance_key.as_str())
            .collect();
        let k = &r.decision_evaluation_key.0;
        assert_eq!(ids, vec![format!("{k}-1"), format!("{k}-2")]);
    }
    assert_ne!(
        one.decision_evaluation_key.0, two.decision_evaluation_key.0,
        "every evaluation mints its own key"
    );

    // Both evaluations are journaled as instance-less decision instances.
    let rows = decision_rows(&server, 4).await;
    assert!(rows.iter().all(|r| r.process_instance_key == Nullable::Null
        && r.element_instance_key == Nullable::Null
        && r.process_definition_key == Nullable::Null));
    let got = server
        .get_decision_instance_impl(&models::GetDecisionInstancePathParams {
            decision_evaluation_instance_key: one.evaluated_decisions[1]
                .decision_evaluation_instance_key
                .clone(),
        })
        .await
        .expect("get returns a response");
    let GetResp::Status200_TheDecisionInstanceIsSuccessfullyReturned(got) = got else {
        panic!("the evaluation response's id resolves: {got:?}");
    };
    assert_eq!(got.decision_definition_id, "root");
    assert_eq!(got.decision_evaluation_key, one.decision_evaluation_key);

    // A failed evaluation is a 200 with the failure, recorded as FAILED.
    let failed = evaluate(by_id("xx")).await;
    assert_eq!(
        failed.failed_decision_definition_id,
        Nullable::Present("root".to_string())
    );
    assert!(matches!(&failed.failure_message, Nullable::Present(m) if !m.is_empty()));
    assert_eq!(
        failed.evaluated_decisions.len(),
        2,
        "the failed decision is audited"
    );
    let rows = decision_rows(&server, 6).await;
    let failed_rows: Vec<_> = rows
        .iter()
        .filter(|r| r.decision_evaluation_key == failed.decision_evaluation_key)
        .collect();
    assert_eq!(failed_rows.len(), 2);
    assert_eq!(
        failed_rows[0].state,
        models::DecisionInstanceStateEnum::Evaluated
    );
    assert_eq!(
        failed_rows[1].state,
        models::DecisionInstanceStateEnum::Failed
    );

    // Pinned to the v1 key after a redeploy, every evaluated decision is
    // resolved within the v1 DRG (not the latest version of its id).
    let v1_root_key = one.decision_definition_key.clone();
    let v1_base_key = one.evaluated_decisions[0].decision_definition_key.clone();
    deploy_issue_1292(&server, "servus", false).await;
    let mut b = models::DecisionEvaluationByKey::new(v1_root_key.clone());
    let mut variables = std::collections::HashMap::new();
    variables.insert(
        "lang".to_string(),
        nanobpm_gateway_rest::types::Object(serde_json::json!("de")),
    );
    b.variables = Some(variables);
    let pinned = evaluate(models::DecisionEvaluationInstruction::DecisionEvaluationByKey(b)).await;
    assert_eq!(pinned.output, "\"hallo\"");
    assert_eq!(pinned.decision_definition_version, 1);
    assert_eq!(
        pinned.evaluated_decisions[0].decision_definition_key,
        v1_base_key
    );
    assert_eq!(pinned.evaluated_decisions[0].decision_definition_version, 1);
    assert_eq!(
        pinned.evaluated_decisions[1].decision_definition_key,
        v1_root_key
    );
    // ...and so do its projected rows (no `decision_id`-only lookup, which
    // resolves to whichever version the read model returns first).
    let rows = decision_rows(&server, 8).await;
    let pinned_rows: Vec<_> = rows
        .iter()
        .filter(|r| r.decision_evaluation_key == pinned.decision_evaluation_key)
        .collect();
    assert_eq!(pinned_rows.len(), 2);
    assert_eq!(pinned_rows[0].decision_definition_key, v1_base_key);
    assert_eq!(pinned_rows[0].decision_definition_version, 1);
    assert_eq!(pinned_rows[1].decision_definition_key, v1_root_key);
    assert_eq!(pinned_rows[1].decision_definition_version, 1);
    assert_eq!(pinned_rows[0].root_decision_definition_key, v1_root_key);

    // Deleting one standalone evaluation (no process instance — routed by
    // its own key) retracts exactly its rows.
    use apis::decision_instance::DeleteDecisionInstanceResponse as DelResp;
    let deleted = server
        .delete_decision_instance_impl(
            &models::DeleteDecisionInstancePathParams {
                decision_evaluation_key: two.decision_evaluation_key.0.clone(),
            },
            &None,
        )
        .await
        .expect("delete returns a response");
    assert!(
        matches!(
            deleted,
            DelResp::Status204_TheDecisionInstanceIsMarkedForDeletion
        ),
        "{deleted:?}"
    );
    let rows = decision_rows(&server, 6).await;
    assert!(
        rows.iter()
            .all(|r| r.decision_evaluation_key != two.decision_evaluation_key)
    );
    assert_eq!(
        rows.iter()
            .filter(|r| r.decision_evaluation_key == one.decision_evaluation_key)
            .count(),
        2,
        "another evaluation of the same decision is untouched"
    );
}

/// PR #1305 review: an evaluation's decision count `n` is unbounded, so the
/// synthetic cursor key `decision_evaluation_key * 1000 + idx` collided —
/// the 1,001st row of evaluation `k` shared a key with the first row of the
/// next consecutively minted evaluation `k + 1`, and `paginate`'s
/// unique-key requirement broke (cursor paging skipped or repeated rows).
/// The cursor key is the composite `(decision_evaluation_key, idx)`, which
/// is unique per row however large an evaluation grows.
#[tokio::test]
async fn decision_instance_search_pages_past_a_thousand_decision_evaluation() {
    use apis::decision_instance::SearchDecisionInstancesResponse as SearchResp;
    use nanobpmn_engine_core::dmn::{DecisionType, EvaluatedDecision};

    let server = ServerImpl::default();
    // Two standalone evaluations minted consecutively: `EVAL_KEY` with 1,001
    // evaluated decisions, then `EVAL_KEY + 1` with one. Under the scaled
    // key, `EVAL_KEY * 1000 + 1001 == (EVAL_KEY + 1) * 1000 + 1`.
    const EVAL_KEY: u64 = 225_179_981_368_524_800; // partition 5, sequence 0
    let evaluated = |eval_key: u64, n: usize| {
        let evaluated_decisions = (0..n)
            .map(|i| EvaluatedDecision {
                decision_id: format!("d{i}"),
                decision_name: format!("Decision {i}"),
                decision_type: DecisionType::DecisionTable,
                decision_output: Value::Int(i as i64),
                evaluated_inputs: Vec::new(),
                matched_rules: Vec::new(),
                decision_key: 9_000 + i as u64,
                decision_version: 1,
            })
            .collect();
        Event::DecisionEvaluated {
            instance_key: 0,
            element_instance_key: 0,
            element_id: String::new(),
            decision_key: 9_000,
            decision_id: "d0".to_string(),
            decision_output: Value::Int(0),
            evaluated_decisions,
            evaluated_at: 123,
            decision_evaluation_key: eval_key,
            failure: None,
            decision_requirements_key: 77,
            decision_requirements_id: "drg".to_string(),
        }
    };
    let events = [evaluated(EVAL_KEY, 1_001), evaluated(EVAL_KEY + 1, 1)];
    let shards = server.store.shards();
    let (_, shard) = shards.first().expect("a default server has one shard");
    shard
        .export(&events.iter().collect::<Vec<_>>())
        .expect("project the synthetic evaluations");
    assert_eq!(server.store.decision_instances().len(), 1_002);

    let search = |page: Option<models::SearchQueryPageRequest>| {
        let server = &server;
        async move {
            let q = models::DecisionInstanceSearchQuery {
                filter: None,
                sort: None,
                page,
            };
            let SearchResp::Status200_TheDecisionInstanceSearchResult(r) = server
                .search_decision_instances_impl(&Some(q))
                .await
                .expect("search returns a response")
            else {
                panic!("expected a 200 search result");
            };
            r
        }
    };
    let ids = |r: &models::DecisionInstanceSearchQueryResult| -> Vec<String> {
        r.items
            .iter()
            .map(|i| i.decision_evaluation_instance_key.clone())
            .collect()
    };

    // Page FORWARD through every row; no row may repeat or be skipped.
    let mut seen = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let r = search(Some(
            models::SearchQueryPageRequest::CursorForwardPagination(
                models::CursorForwardPagination {
                    after: after.take(),
                    limit: Some(100),
                },
            ),
        ))
        .await;
        let done = r.items.len() < 100;
        let page_ids = ids(&r);
        let end = match r.page.end_cursor {
            types::Nullable::Present(c) => Some(c),
            types::Nullable::Null => None,
        };
        seen.extend(page_ids);
        if done {
            break;
        }
        after = end;
    }
    assert_eq!(seen.len(), 1_002, "every row paged exactly once");
    let mut unique = seen.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        1_002,
        "no row repeated across cursor pages (colliding cursor keys)"
    );
    let last_of_big = format!("{EVAL_KEY}-1001");
    let first_of_next = format!("{}-1", EVAL_KEY + 1);
    assert!(
        seen.contains(&last_of_big),
        "the 1,001st decision of the first evaluation is reachable"
    );
    assert!(
        seen.contains(&first_of_next),
        "the next evaluation's first row is not shadowed"
    );

    // BACKWARD pagination anchoring on the colliding cursor. The default
    // order is the composite key ascending, so the first row of the next
    // evaluation (`{E+1}-1`) sorts immediately AFTER `{E}-1001` (their
    // synthetic `*1000+idx` keys collided). Anchoring `before` on
    // `{E+1}-1`'s cursor must resume just before THAT row — but the
    // colliding key made `paginate` resolve the cursor to the FIRST row
    // carrying it (`{E}-1001`), silently dropping `{E}-1001` from the page.
    let first_page = search(Some(models::SearchQueryPageRequest::LimitPagination(
        models::LimitPagination { limit: Some(100) },
    )))
    .await;
    // Walk forward to the final page to learn `{E+1}-1`'s cursor.
    let mut last_row = ids(&first_page).pop().unwrap();
    let mut cursor = match first_page.page.end_cursor {
        types::Nullable::Present(c) => c,
        types::Nullable::Null => panic!("a non-empty page has an end cursor"),
    };
    loop {
        let r = search(Some(
            models::SearchQueryPageRequest::CursorForwardPagination(
                models::CursorForwardPagination {
                    after: Some(cursor.clone()),
                    limit: Some(100),
                },
            ),
        ))
        .await;
        if r.items.is_empty() {
            break;
        }
        let page_ids = ids(&r);
        let under = page_ids.len() < 100;
        last_row = page_ids.last().cloned().unwrap();
        if let types::Nullable::Present(c) = r.page.end_cursor {
            cursor = c;
        }
        if under {
            break;
        }
    }
    assert_eq!(last_row, first_of_next, "the last row overall is {{E+1}}-1");

    // The page immediately BEFORE `{E+1}-1` must end at `{E}-1001`.
    let back = search(Some(
        models::SearchQueryPageRequest::CursorBackwardPagination(
            models::CursorBackwardPagination {
                before: Some(cursor.clone()),
                limit: Some(100),
            },
        ),
    ))
    .await;
    let back_ids = ids(&back);
    assert_eq!(
        back_ids.last().map(String::as_str),
        Some(last_of_big.as_str()),
        "backward page before {{E+1}}-1 ends at {{E}}-1001 (not dropped by the \
             colliding cursor key): {back_ids:?}"
    );
}

/// `UserTaskFilter.$or` (upstream #1291 re-sync): top-level fields AND any
/// one `$or` clause (each clause an AND of its own fields). Previously the
/// clause list was silently ignored, so the search returned a superset.
#[tokio::test]
async fn user_task_search_honours_or_clauses() {
    use apis::user_task::SearchUserTasksResponse as Search;
    let server = ServerImpl::default();
    let def = ProcessBuilder::new("approve")
        .start_event("s")
        .user_task("review")
        .end_event("e")
        .connect("s", "review")
        .connect("review", "e")
        .build()
        .expect("valid user-task process");
    let mut names = std::collections::HashMap::new();
    names.insert("approve".to_string(), "approve.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![def],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let mut instances = Vec::new();
    for _ in 0..3 {
        let (k, _) = server
            .create_for_stream(Some("approve".into()), None, Default::default())
            .await
            .expect("create instance");
        instances.push(k);
    }
    let search = |filter: Option<models::UserTaskFilter>| {
        let server = &server;
        async move {
            let q = models::UserTaskSearchQuery {
                sort: None,
                page: None,
                filter,
            };
            let Search::Status200_TheUserTaskSearchResult(r) =
                server.search_user_tasks_impl(&Some(q)).await.unwrap()
            else {
                panic!("expected 200");
            };
            r.items
        }
    };
    for _ in 0..200 {
        if search(None).await.len() == 3 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let pik = |k: u64| {
        Some(
            models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(
                models::ProcessInstanceKey(k.to_string()),
            ),
        )
    };
    let clause = |k: u64| {
        let mut c = models::UserTaskFilterFields::new();
        c.process_instance_key = pik(k);
        c
    };
    let or_filter = |top: Option<u64>, clauses: Vec<models::UserTaskFilterFields>| {
        let mut f = models::UserTaskFilter::new();
        f.process_instance_key = top.and_then(pik);
        f.dollar_or = Some(clauses);
        Some(f)
    };
    let instance_keys = |items: Vec<models::UserTaskResult>| {
        let mut ks: Vec<u64> = items
            .iter()
            .map(|t| t.process_instance_key.0.parse().unwrap())
            .collect();
        ks.sort_unstable();
        ks
    };

    // Any one clause matches → the union of the two instances.
    let either = search(or_filter(
        None,
        vec![clause(instances[0]), clause(instances[1])],
    ))
    .await;
    assert_eq!(instance_keys(either), vec![instances[0], instances[1]]);

    // Top-level fields AND the $or: only the overlap survives.
    let overlap = search(or_filter(
        Some(instances[1]),
        vec![clause(instances[0]), clause(instances[1])],
    ))
    .await;
    assert_eq!(instance_keys(overlap), vec![instances[1]]);

    // An empty $or list places no constraint.
    let empty = search(or_filter(None, vec![])).await;
    assert_eq!(empty.len(), 3);
}

/// Deploys a one-user-task process and starts one instance per `tier`
/// value (root variable `tier`), waiting until the read model has
/// projected every task and root variable. Returns the instance keys.
async fn deploy_tiered_user_task_instances(server: &ServerImpl, tiers: &[&str]) -> Vec<u64> {
    let def = ProcessBuilder::new("tiered")
        .start_event("s")
        .user_task("review")
        // A same-named task-LOCAL shadow (`tier = "local-<tier>"`) via an
        // input mapping, so `localVariables` vs `processInstanceVariables`
        // filters are distinguishable per scope.
        .with_io(
            "review",
            nanobpmn_engine_core::IoMapping {
                inputs: vec![nanobpmn_engine_core::Mapping {
                    source: "=\"local-\" + tier".into(),
                    target: "tier".into(),
                }],
                outputs: Vec::new(),
            },
        )
        .end_event("e")
        .connect("s", "review")
        .connect("review", "e")
        .build()
        .expect("valid user-task process");
    let mut names = std::collections::HashMap::new();
    names.insert("tiered".to_string(), "tiered.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![def],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let mut instances = Vec::new();
    for tier in tiers {
        let mut vars = std::collections::BTreeMap::new();
        vars.insert(
            "tier".to_string(),
            nanobpmn_engine_core::Value::Str((*tier).into()),
        );
        let (k, _) = server
            .create_for_stream(Some("tiered".into()), None, vars)
            .await
            .expect("create instance");
        instances.push(k);
    }
    for _ in 0..500 {
        let root_vars = server
            .store
            .variables()
            .into_iter()
            .filter(|v| v.name == "tier" && v.scope_key == v.instance_key)
            .count();
        let local_vars = server
            .store
            .variables()
            .into_iter()
            .filter(|v| v.name == "tier" && v.scope_key != v.instance_key)
            .count();
        if server.store.user_tasks().len() == tiers.len()
            && root_vars == tiers.len()
            && local_vars == tiers.len()
        {
            return instances;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("read model never projected the tiered instances");
}

fn tier_filter(tier: &str) -> Option<Vec<models::VariableValueFilterProperty>> {
    Some(vec![models::VariableValueFilterProperty::new(
        "tier".to_string(),
        models::StringFilterProperty::String(format!("\"{tier}\"")),
    )])
}

/// `ProcessInstanceFilter.$or` (#1293): top-level fields AND any one clause.
/// Previously the clause list was silently ignored, so the search — and,
/// worse, a mutating batch selection sharing the same filter — returned a
/// superset.
#[tokio::test]
async fn process_instance_search_and_batch_honour_or_clauses() {
    use apis::process_instance::SearchProcessInstancesResponse as Search;
    let server = ServerImpl::default();
    let instances = deploy_tiered_user_task_instances(&server, &["a", "b", "c"]).await;
    let pik = |k: u64| {
        Some(
            models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(
                models::ProcessInstanceKey(k.to_string()),
            ),
        )
    };
    let by_key = |k: u64| {
        let mut c = models::ProcessInstanceFilterFields::new();
        c.process_instance_key = pik(k);
        c
    };
    let by_tier = |t: &str| {
        let mut c = models::ProcessInstanceFilterFields::new();
        c.variables = tier_filter(t);
        c
    };
    let or_filter = |top: Option<u64>, clauses: Vec<models::ProcessInstanceFilterFields>| {
        let mut f = models::ProcessInstanceFilter::new();
        f.process_instance_key = top.and_then(pik);
        f.dollar_or = Some(clauses);
        f
    };
    let search = |filter: models::ProcessInstanceFilter| {
        let server = &server;
        async move {
            let q = models::ProcessInstanceSearchQuery {
                page: None,
                sort: None,
                filter: Some(filter),
            };
            let Search::Status200_TheProcessInstanceSearchResult(r) = server
                .search_process_instances_impl(&Some(q))
                .await
                .unwrap()
            else {
                panic!("expected 200");
            };
            let mut ks: Vec<u64> = r
                .items
                .iter()
                .map(|i| i.process_instance_key.0.parse().unwrap())
                .collect();
            ks.sort_unstable();
            ks
        }
    };

    // Any one clause (a key clause, or a variable clause) → the union.
    let either = or_filter(None, vec![by_key(instances[0]), by_tier("b")]);
    assert_eq!(
        search(either.clone()).await,
        vec![instances[0], instances[1]]
    );
    // The batch-selection path shares the matcher: same union, never all.
    assert_eq!(
        server.batch_matched_process_instances(&either, BatchHierarchyPolicy::HonourFilters),
        vec![instances[0], instances[1]]
    );
    assert_eq!(
        server.batch_matched_process_instances(&either, BatchHierarchyPolicy::RootOnly),
        vec![instances[0], instances[1]]
    );

    // Top-level fields AND the $or: only the overlap survives.
    let overlap = or_filter(Some(instances[1]), vec![by_key(instances[0]), by_tier("b")]);
    assert_eq!(search(overlap).await, vec![instances[1]]);

    // No clause matches → nothing (not the unfiltered superset).
    assert!(
        search(or_filter(None, vec![by_tier("zzz")]))
            .await
            .is_empty()
    );

    // An empty $or list places no constraint.
    assert_eq!(search(or_filter(None, vec![])).await.len(), 3);
}

/// Clause-only cross-entity predicates (#1293 review): the `$or` clause
/// schema carries the same element / job / incident fields as the top-level
/// filter, so the shared cross-entity index must be built from the UNION of
/// the base filter and every clause. A clause-only `elementId` must find
/// its instances (an index built from the base alone is empty, so the
/// clause misses them); a clause-only `hasRetriesLeft: false` must still
/// EXCLUDE instances whose failed jobs have retries (against an empty index
/// every instance reads `false`, silently broadening a mutating batch).
#[tokio::test]
async fn process_instance_search_and_batch_honour_clause_only_cross_entity_predicates() {
    use apis::process_instance::SearchProcessInstancesResponse as Search;
    use nanobpmn_engine_core::Event;
    let created = |instance_key: u64| Event::ProcessInstanceCreated {
        instance_key,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let activated =
        |instance_key: u64, element_instance_key: u64, id: &str| Event::ElementActivated {
            instance_key,
            element_instance_key,
            element_id: id.into(),
            scope: 0,
        };
    let job_created = |job_key: u64, instance_key: u64| Event::JobCreated {
        job_key,
        instance_key,
        element_instance_key: job_key + 1,
        element_id: "work".to_string(),
        job_type: "t".to_string(),
        created_at: 1,
        priority: 0,
        retries: 3,
        secret_provenance: Vec::new(),
    };
    let job_failed = |job_key: u64, instance_key: u64, retries: i32| Event::JobFailed {
        job_key,
        instance_key,
        retries,
        worker: None,
        error_message: Some("boom".to_string()),
        retry_backoff_until: None,
    };
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard
        .export(&[
            &created(1),
            &created(2),
            &created(3),
            &activated(1, 11, "review"),
            &activated(2, 21, "approve"),
            // Instance 1 has a failed job WITH retries left; instance 2's
            // failed job is terminal.
            &job_created(111, 1),
            &job_failed(111, 1, 2),
            &job_created(222, 2),
            &job_failed(222, 2, 0),
        ])
        .unwrap();
    let s = |v: &str| models::StringFilterProperty::String(v.to_string());
    let search = |filter: models::ProcessInstanceFilter| {
        let server = &server;
        async move {
            let q = models::ProcessInstanceSearchQuery {
                page: None,
                sort: None,
                filter: Some(filter),
            };
            let Search::Status200_TheProcessInstanceSearchResult(r) = server
                .search_process_instances_impl(&Some(q))
                .await
                .unwrap()
            else {
                panic!("expected 200");
            };
            let mut ks: Vec<u64> = r
                .items
                .iter()
                .map(|i| i.process_instance_key.0.parse().unwrap())
                .collect();
            ks.sort_unstable();
            ks
        }
    };
    let clause = |build: &dyn Fn(&mut models::ProcessInstanceFilterFields)| {
        let mut c = models::ProcessInstanceFilterFields::new();
        build(&mut c);
        c
    };
    let or_filter = |clauses: Vec<models::ProcessInstanceFilterFields>| {
        let mut f = models::ProcessInstanceFilter::new();
        f.dollar_or = Some(clauses);
        f
    };

    // Clause-only `elementId`: the clause matches only the instance
    // carrying that element — on the search path AND the batch path.
    let by_element = or_filter(vec![
        clause(&|c| c.element_id = Some(s("review"))),
        clause(&|c| c.element_id = Some(s("approve"))),
    ]);
    assert_eq!(search(by_element.clone()).await, vec![1, 2]);
    for policy in [
        BatchHierarchyPolicy::HonourFilters,
        BatchHierarchyPolicy::RootOnly,
    ] {
        assert_eq!(
            server.batch_matched_process_instances(&by_element, policy),
            vec![1, 2],
            "clause-only elementId narrows the batch ({policy:?})"
        );
    }
    // A single clause-only `elementId` finds its one instance (never the
    // empty-index miss).
    let one = or_filter(vec![clause(&|c| c.element_id = Some(s("review")))]);
    assert_eq!(search(one.clone()).await, vec![1]);
    assert_eq!(
        server.batch_matched_process_instances(&one, BatchHierarchyPolicy::HonourFilters),
        vec![1]
    );

    // Clause-only `hasRetriesLeft`: `true` selects only instance 1...
    let retries = or_filter(vec![clause(&|c| c.has_retries_left = Some(true))]);
    assert_eq!(search(retries.clone()).await, vec![1]);
    assert_eq!(
        server.batch_matched_process_instances(&retries, BatchHierarchyPolicy::HonourFilters),
        vec![1]
    );
    // ...and `false` must EXCLUDE instance 1 (its failed job still has
    // retries) rather than matching every instance against an empty index.
    let no_retries = or_filter(vec![clause(&|c| c.has_retries_left = Some(false))]);
    assert_eq!(search(no_retries.clone()).await, vec![2, 3]);
    assert_eq!(
        server.batch_matched_process_instances(&no_retries, BatchHierarchyPolicy::HonourFilters),
        vec![2, 3],
        "clause-only hasRetriesLeft=false must not broaden the batch"
    );

    // Clause-only `errorMessage`: existential over job/incident messages.
    let errored = or_filter(vec![clause(&|c| c.error_message = Some(s("boom")))]);
    assert_eq!(search(errored.clone()).await, vec![1, 2]);
    assert_eq!(
        server.batch_matched_process_instances(&errored, BatchHierarchyPolicy::HonourFilters),
        vec![1, 2]
    );
}

/// `UserTaskFilter.processInstanceVariables` / `localVariables` (#1293):
/// matched via a variable-store join, at top level and inside `$or`.
#[tokio::test]
async fn user_task_search_honours_variable_filters() {
    use apis::user_task::SearchUserTasksResponse as Search;
    let server = ServerImpl::default();
    let instances = deploy_tiered_user_task_instances(&server, &["a", "b", "c"]).await;
    let search = |filter: models::UserTaskFilter| {
        let server = &server;
        async move {
            let q = models::UserTaskSearchQuery {
                sort: None,
                page: None,
                filter: Some(filter),
            };
            let Search::Status200_TheUserTaskSearchResult(r) =
                server.search_user_tasks_impl(&Some(q)).await.unwrap()
            else {
                panic!("expected 200");
            };
            let mut ks: Vec<u64> = r
                .items
                .iter()
                .map(|t| t.process_instance_key.0.parse().unwrap())
                .collect();
            ks.sort_unstable();
            ks
        }
    };

    let mut top = models::UserTaskFilter::new();
    top.process_instance_variables = tier_filter("b");
    assert_eq!(search(top).await, vec![instances[1]]);

    let clause = |t: &str| {
        let mut c = models::UserTaskFilterFields::new();
        c.process_instance_variables = tier_filter(t);
        c
    };
    let mut either = models::UserTaskFilter::new();
    either.dollar_or = Some(vec![clause("a"), clause("c")]);
    assert_eq!(search(either).await, vec![instances[0], instances[2]]);

    // The root `tier` value is not a task-local value (the local scope holds
    // `"local-<tier>"`), so a `localVariables` filter on it excludes every
    // task instead of being ignored.
    let mut local = models::UserTaskFilter::new();
    local.local_variables = tier_filter("a");
    assert!(search(local).await.is_empty());

    // Positive case: each task carries a task-LOCAL `tier = "local-<tier>"`
    // (input mapping) shadowing its root `tier`, so only the owning task
    // matches — at top level and inside `$or`.
    let mut local_top = models::UserTaskFilter::new();
    local_top.local_variables = tier_filter("local-b");
    assert_eq!(search(local_top).await, vec![instances[1]]);
    // The root value is NOT visible through localVariables...
    let mut local_root = models::UserTaskFilter::new();
    local_root.local_variables = tier_filter("b");
    assert!(search(local_root).await.is_empty());
    // ...and the local value is NOT visible through processInstanceVariables.
    let mut root_local = models::UserTaskFilter::new();
    root_local.process_instance_variables = tier_filter("local-b");
    assert!(search(root_local).await.is_empty());
    let local_clause = |t: &str| {
        let mut c = models::UserTaskFilterFields::new();
        c.local_variables = tier_filter(t);
        c
    };
    let mut local_or = models::UserTaskFilter::new();
    local_or.dollar_or = Some(vec![local_clause("zzz"), local_clause("local-b")]);
    assert_eq!(search(local_or).await, vec![instances[1]]);
}

#[tokio::test]
async fn user_task_element_instance_is_queryable_via_search_and_get() {
    // Element-instance parity: the engine's per-element lifecycle events are
    // projected into a queryable element-instance read model, surfaced by the
    // searchElementInstances + getElementInstance endpoints.
    use apis::element_instance::GetElementInstanceResponse as GetResp;
    use apis::element_instance::SearchElementInstancesResponse as SearchResp;
    let server = ServerImpl::default();

    // A process that parks on a user task, so its element instance stays
    // ACTIVE while we query it.
    let proc = ProcessBuilder::new("approval")
        .start_event("s")
        .user_task("review")
        .with_name("review", "Review Request")
        .end_event("e")
        .connect("s", "review")
        .connect("review", "e")
        .build()
        .expect("valid user-task process");
    let mut proc_names = std::collections::HashMap::new();
    proc_names.insert("approval".to_string(), "approval.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &proc_names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let (instance_key, _completed) = server
        .create_for_stream(
            Some("approval".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the approval instance");

    // Poll the search endpoint until the user-task element is projected.
    let mut found = None;
    for _ in 0..200 {
        let resp = server
            .search_element_instances_impl(&None)
            .await
            .expect("search returns a response");
        let SearchResp::Status200_TheElementInstanceSearchResult(result) = resp else {
            panic!("expected a 200 search result");
        };
        if let Some(item) = result.items.into_iter().find(|i| i.element_id == "review") {
            found = Some(item);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let item = found.expect("the user-task element instance is projected");
    assert_eq!(item.element_name, "Review Request");
    assert_eq!(item.r_type, "USER_TASK");
    assert_eq!(item.state, models::ElementInstanceStateEnum::Active);
    assert_eq!(item.process_instance_key.0, instance_key.to_string());
    assert!(!item.has_incident);

    // Fetch the same element instance by its key.
    let key = item.element_instance_key.0.clone();
    let path = models::GetElementInstancePathParams {
        element_instance_key: key.clone(),
    };
    let resp = server
        .get_element_instance_impl(&path)
        .await
        .expect("get returns a response");
    let GetResp::Status200_TheElementInstanceIsSuccessfullyReturned(got) = resp else {
        panic!("expected a 200 get result");
    };
    assert_eq!(got.element_id, "review");
    assert_eq!(got.element_instance_key.0, key);

    // A non-numeric key is a 404, not a 500.
    let bad = models::GetElementInstancePathParams {
        element_instance_key: "not-a-key".to_string(),
    };
    let resp = server
        .get_element_instance_impl(&bad)
        .await
        .expect("get returns a response");
    assert!(matches!(
        resp,
        GetResp::Status404_TheElementInstanceWithTheGivenKeyWasNotFound(_)
    ));

    // An unknown numeric key is a 404.
    let missing = models::GetElementInstancePathParams {
        element_instance_key: "999999999".to_string(),
    };
    let resp = server
        .get_element_instance_impl(&missing)
        .await
        .expect("get returns a response");
    assert!(matches!(
        resp,
        GetResp::Status404_TheElementInstanceWithTheGivenKeyWasNotFound(_)
    ));
}

/// `ElementInstanceWaitStateQuery.sort` (upstream #1291 re-sync) orders
/// results by the requested field/direction instead of the fixed
/// element-instance-key order.
#[tokio::test]
async fn wait_state_search_honours_sort() {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let server = ServerImpl::default();
    let charger = ProcessBuilder::new("charger")
        .start_event("s")
        .service_task("charge", "pay")
        .end_event("e")
        .connect("s", "charge")
        .connect("charge", "e")
        .build()
        .expect("valid service-task process");
    let waiter = ProcessBuilder::new("waiter")
        .start_event("s")
        .message_intermediate_catch_event("await", "OrderPlaced", "orderId")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process");
    let mut names = std::collections::HashMap::new();
    names.insert("charger".to_string(), "charger.bpmn".to_string());
    names.insert("waiter".to_string(), "waiter.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![charger, waiter],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    for _ in 0..3 {
        server
            .create_for_stream(Some("charger".into()), None, Default::default())
            .await
            .expect("create charger");
    }
    let mut vars = std::collections::BTreeMap::new();
    vars.insert("orderId".to_string(), Value::Str("A1".to_string()));
    server
        .create_for_stream(Some("waiter".into()), None, vars)
        .await
        .expect("create waiter");
    loop_until_wait_states(&server, None, 4).await;

    let search = |field: &str, order: models::SortOrderEnum| {
        let q = models::ElementInstanceWaitStateQuery {
            sort: Some(vec![models::ElementInstanceWaitStateQuerySortRequest {
                field: field.to_string(),
                order: Some(order),
            }]),
            page: None,
            filter: None,
        };
        let server = &server;
        async move {
            let Resp::Status200_TheElementInstanceWaitStateSearchResult(r) = server
                .search_element_instance_wait_states_impl(&Some(q))
                .await
                .unwrap()
            else {
                panic!("expected 200");
            };
            r.items
        }
    };
    let num = |k: &str| k.parse::<u64>().unwrap();

    let desc = search("processInstanceKey", models::SortOrderEnum::Desc).await;
    let keys: Vec<u64> = desc
        .iter()
        .map(|w| num(&w.process_instance_key.0))
        .collect();
    let mut expected = keys.clone();
    expected.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(keys, expected, "processInstanceKey DESC");
    assert_eq!(keys.len(), 4);

    let by_id = search("elementId", models::SortOrderEnum::Asc).await;
    let ids: Vec<&str> = by_id.iter().map(|w| w.element_id.as_str()).collect();
    assert_eq!(
        ids,
        ["await", "charge", "charge", "charge"],
        "elementId ASC"
    );

    let eik_desc = search("elementInstanceKey", models::SortOrderEnum::Desc).await;
    let eiks: Vec<u64> = eik_desc
        .iter()
        .map(|w| num(&w.element_instance_key.0))
        .collect();
    let mut expected = eiks.clone();
    expected.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(eiks, expected, "elementInstanceKey DESC");
}

#[tokio::test]
async fn wait_states_surface_parked_jobs_and_message_subscriptions() {
    // Element-instance parity: searchElementInstanceWaitStates reports element
    // instances parked on an external interaction — an activatable job (JOB) or
    // an open message subscription (MESSAGE).
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let server = ServerImpl::default();

    // One process parks a service-task job; another parks a message catch.
    let charger = ProcessBuilder::new("charger")
        .start_event("s")
        .service_task("charge", "pay")
        .end_event("e")
        .connect("s", "charge")
        .connect("charge", "e")
        .build()
        .expect("valid service-task process");
    let waiter = ProcessBuilder::new("waiter")
        .start_event("s")
        .message_intermediate_catch_event("await", "OrderPlaced", "orderId")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process");
    let mut names = std::collections::HashMap::new();
    names.insert("charger".to_string(), "charger.bpmn".to_string());
    names.insert("waiter".to_string(), "waiter.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![charger, waiter],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let (charger_key, _) = server
        .create_for_stream(
            Some("charger".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create charger");
    let mut vars = std::collections::BTreeMap::new();
    vars.insert("orderId".to_string(), Value::Str("A1".to_string()));
    let (waiter_key, _) = server
        .create_for_stream(Some("waiter".into()), None, vars)
        .await
        .expect("create waiter");

    // Poll until both wait states are projected.
    let items = loop_until_wait_states(&server, None, 2).await;
    let job = items
        .iter()
        .find(|w| ws_type(w) == models::WaitStateTypeEnum::Job)
        .expect("a JOB wait state");
    let msg = items
        .iter()
        .find(|w| ws_type(w) == models::WaitStateTypeEnum::Message)
        .expect("a MESSAGE wait state");

    // JOB wait state: the service-task element parked on its activatable job.
    assert_eq!(job.element_id, "charge");
    assert_eq!(
        job.element_type,
        models::WaitStateElementTypeEnum::ServiceTask
    );
    assert_eq!(job.process_instance_key.0, charger_key.to_string());
    // rootProcessInstanceKey is populated and equals the process instance key.
    assert_eq!(
        job.root_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(charger_key.to_string()))
    );
    let jd = match job_details(job) {
        types::Nullable::Present(d) => d,
        types::Nullable::Null => panic!("JOB wait state carries job details"),
    };
    assert_eq!(jd.job_type, "pay");
    assert_eq!(jd.job_kind, models::JobKindEnum::BpmnElement);
    // An ordinary element job has no listener event type.
    assert_eq!(jd.listener_event_type, types::Nullable::Null);
    // Camunda 8 marks `retries` required on JobWaitStateDetails, so it must be
    // present (never null) for a live activatable job (#1010).
    assert!(
        matches!(jd.retries, types::Nullable::Present(r) if r > 0),
        "JOB wait state carries a present, positive retries count, got {:?}",
        jd.retries
    );
    assert!(matches!(message_details(job), types::Nullable::Null));

    // MESSAGE wait state: the message catch parked on its open subscription.
    assert_eq!(msg.element_id, "await");
    assert_eq!(
        msg.element_type,
        models::WaitStateElementTypeEnum::IntermediateCatchEvent
    );
    assert_eq!(msg.process_instance_key.0, waiter_key.to_string());
    let md = match message_details(msg) {
        types::Nullable::Present(d) => d,
        types::Nullable::Null => panic!("MESSAGE wait state carries message details"),
    };
    assert_eq!(md.message_name, "OrderPlaced");
    assert_eq!(
        md.correlation_key,
        types::Nullable::Present("A1".to_string())
    );
    assert!(matches!(job_details(msg), types::Nullable::Null));

    // Filter by waitStateType = MESSAGE yields only the message wait state.
    let only_msg_filter = models::ElementInstanceWaitStateFilter {
        wait_state_type: Some(models::WaitStateTypeFilterProperty::WaitStateTypeEnum(
            models::WaitStateTypeEnum::Message,
        )),
        ..models::ElementInstanceWaitStateFilter::new()
    };
    let resp = server
        .search_element_instance_wait_states_impl(&Some(models::ElementInstanceWaitStateQuery {
            sort: None,
            page: None,
            filter: Some(only_msg_filter),
        }))
        .await
        .expect("filtered search returns");
    let Resp::Status200_TheElementInstanceWaitStateSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert_eq!(result.items.len(), 1);
    assert_eq!(
        ws_type(&result.items[0]),
        models::WaitStateTypeEnum::Message
    );

    // Filter by processInstanceKey = charger yields only its JOB wait state.
    let only_charger = models::ElementInstanceWaitStateFilter {
        process_instance_key: Some(
            models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(
                models::ProcessInstanceKey(charger_key.to_string()),
            ),
        ),
        ..models::ElementInstanceWaitStateFilter::new()
    };
    let resp = server
        .search_element_instance_wait_states_impl(&Some(models::ElementInstanceWaitStateQuery {
            sort: None,
            page: None,
            filter: Some(only_charger),
        }))
        .await
        .expect("filtered search returns");
    let Resp::Status200_TheElementInstanceWaitStateSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert_eq!(result.items.len(), 1);
    assert_eq!(result.items[0].element_id, "charge");
}

/// One element instance can hold several wait states (here a job and its
/// boundary timer), so the pagination cursor must identify the wait state,
/// not the element instance: forward paging with `limit: 1` visits each
/// wait state exactly once, then ends (#1295 review).
#[tokio::test]
async fn wait_state_cursor_pages_each_wait_of_one_element_instance_once() {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("guarded")
        .start_event("s")
        .service_task("work", "w")
        .timer_boundary_event("deadline", "work", 3_600_000)
        .end_event("e")
        .end_event("late")
        .connect("s", "work")
        .connect("work", "e")
        .connect("deadline", "late")
        .build()
        .expect("valid boundary-timer process");
    let mut names = std::collections::HashMap::new();
    names.insert("guarded".to_string(), "guarded.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    server
        .create_for_stream(Some("guarded".into()), None, Default::default())
        .await
        .expect("create instance");
    let all = loop_until_wait_states(&server, None, 2).await;
    assert_eq!(all.len(), 2, "a JOB and a TIMER wait: {all:?}");
    assert_eq!(
        all[0].element_instance_key, all[1].element_instance_key,
        "both waits belong to the one service-task instance"
    );

    let mut seen = Vec::new();
    let mut after: Option<String> = None;
    for _ in 0..5 {
        let mut page = serde_json::json!({"limit": 1});
        if let Some(a) = &after {
            page["after"] = serde_json::json!(a);
        }
        let q: models::ElementInstanceWaitStateQuery =
            serde_json::from_value(serde_json::json!({ "page": page })).expect("valid query");
        let Resp::Status200_TheElementInstanceWaitStateSearchResult(r) = server
            .search_element_instance_wait_states_impl(&Some(q))
            .await
            .expect("wait-state search returns")
        else {
            panic!("expected 200");
        };
        if r.items.is_empty() {
            break;
        }
        seen.extend(r.items.iter().map(ws_type));
        after = match r.page.end_cursor {
            types::Nullable::Present(c) => Some(c),
            types::Nullable::Null => break,
        };
    }
    seen.sort_by_key(|t| t.to_string());
    assert_eq!(
        seen,
        vec![
            models::WaitStateTypeEnum::Job,
            models::WaitStateTypeEnum::Timer
        ],
        "each wait state paged exactly once"
    );
}

/// #3107 (Zeebe parity, #2006): a token parked at an event-based gateway
/// rests on the GATEWAY, which owns one subscription per target catch. The
/// wait-state API reports each of them — one MESSAGE wait per open catch
/// subscription (message name + correlation key) and one TIMER wait — keyed
/// to the gateway's element instance, and every one clears once a message
/// fires the gateway.
#[tokio::test]
async fn wait_states_surface_event_based_gateway_owned_waits() {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("triage")
        .start_event("s")
        .event_based_gateway("gw")
        .message_intermediate_catch_event("onReply", "reply", "=key")
        .message_intermediate_catch_event("onClose", "close", "=key")
        .timer_intermediate_catch_event("onTimeout", 3_600_000)
        // Park after the winning catch so the instance stays active: its
        // completion would wipe every wait and mask a missing cleanup.
        .service_task("work", "w")
        .end_event("e")
        .connect("s", "gw")
        .connect("gw", "onReply")
        .connect("gw", "onClose")
        .connect("gw", "onTimeout")
        .connect("onReply", "work")
        .connect("onClose", "work")
        .connect("onTimeout", "work")
        .connect("work", "e")
        .build()
        .expect("valid event-based gateway process");
    let mut names = std::collections::HashMap::new();
    names.insert("triage".to_string(), "triage.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let mut vars = std::collections::BTreeMap::new();
    vars.insert("key".to_string(), Value::Str("k1".to_string()));
    let (instance, _) = server
        .create_for_stream(Some("triage".into()), None, vars)
        .await
        .expect("create instance");

    let of_type = |t: models::WaitStateTypeEnum| models::ElementInstanceWaitStateFilter {
        process_instance_key: Some(
            models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(
                models::ProcessInstanceKey(instance.to_string()),
            ),
        ),
        wait_state_type: Some(models::WaitStateTypeFilterProperty::WaitStateTypeEnum(t)),
        ..models::ElementInstanceWaitStateFilter::new()
    };
    let msgs = loop_until_wait_states(
        &server,
        Some(of_type(models::WaitStateTypeEnum::Message)),
        2,
    )
    .await;
    assert_eq!(msgs.len(), 2, "one MESSAGE wait per catch: {msgs:?}");
    let gw = msgs[0].element_instance_key.clone();
    let mut names: Vec<(String, String)> = msgs
        .iter()
        .map(|w| {
            assert_eq!(w.element_instance_key, gw, "gateway-owned: {w:?}");
            assert_eq!(w.element_id, "gw");
            assert_eq!(
                w.element_type,
                models::WaitStateElementTypeEnum::EventBasedGateway
            );
            let models::WaitStateDetails::MessageWaitStateDetails(d) = &w.details else {
                panic!("MESSAGE details, got {:?}", w.details);
            };
            let types::Nullable::Present(ck) = &d.correlation_key else {
                panic!("correlation key present, got {:?}", d.correlation_key);
            };
            (d.message_name.clone(), ck.clone())
        })
        .collect();
    names.sort();
    assert_eq!(
        names,
        [
            ("close".to_string(), "k1".to_string()),
            ("reply".to_string(), "k1".to_string())
        ]
    );
    let timers =
        loop_until_wait_states(&server, Some(of_type(models::WaitStateTypeEnum::Timer)), 1).await;
    assert_eq!(timers.len(), 1, "{timers:?}");
    assert_eq!(timers[0].element_instance_key, gw, "gateway-owned timer");

    server
        .correlate_message_cluster("reply".into(), "k1".into(), None, None, None)
        .await
        .expect("correlate reply");
    // The gateway fired: its message and timer waits all clear, and the only
    // wait left is the JOB parked on `work`.
    for _ in 0..200 {
        let Resp::Status200_TheElementInstanceWaitStateSearchResult(r) = server
            .search_element_instance_wait_states_impl(&Some(
                models::ElementInstanceWaitStateQuery {
                    sort: None,
                    page: None,
                    filter: None,
                },
            ))
            .await
            .expect("wait-state search returns")
        else {
            panic!("expected 200");
        };
        if r.items.len() == 1 && ws_type(&r.items[0]) == models::WaitStateTypeEnum::Job {
            assert_eq!(r.items[0].element_id, "work");
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("gateway-owned waits never cleared after correlation");
}

#[tokio::test]
async fn wait_states_surface_timer_signal_and_condition_waits() {
    // The TIMER / SIGNAL / CONDITION variants of the wait-state API: an
    // element instance parked on an armed timer, an open signal subscription
    // or an open conditional subscription (#1295 review).
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let server = ServerImpl::default();
    let one = |b: ProcessBuilder| {
        b.end_event("e")
            .connect("s", "wait")
            .connect("wait", "e")
            .build()
            .expect("valid catch process")
    };
    let timer = one(ProcessBuilder::new("timed")
        .start_event("s")
        .timer_intermediate_catch_event("wait", 3_600_000));
    let signal = one(ProcessBuilder::new("signalled")
        .start_event("s")
        .signal_intermediate_catch_event("wait", "go"));
    let cond = one(ProcessBuilder::new("gated")
        .start_event("s")
        .conditional_intermediate_catch_event("wait", "=approved = true"));
    let names: std::collections::HashMap<String, String> = ["timed", "signalled", "gated"]
        .into_iter()
        .map(|p| (p.to_string(), format!("{p}.bpmn")))
        .collect();
    server
        .deploy_resources_locally(
            vec![timer, signal, cond],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let mut keys = std::collections::HashMap::new();
    for id in ["timed", "signalled", "gated"] {
        // `approved = false` keeps the conditional catch parked.
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("approved".to_string(), Value::Bool(false));
        let (key, _) = server
            .create_for_stream(Some(id.into()), None, vars)
            .await
            .expect("create instance");
        keys.insert(id, key);
    }

    let items = loop_until_wait_states(&server, None, 3).await;
    let by_type = |t: models::WaitStateTypeEnum| {
        items
            .iter()
            .find(|w| ws_type(w) == t)
            .unwrap_or_else(|| panic!("a {t} wait state"))
    };
    let tw = by_type(models::WaitStateTypeEnum::Timer);
    assert_eq!(tw.process_instance_key.0, keys["timed"].to_string());
    assert_eq!(tw.element_id, "wait");
    assert_eq!(
        tw.element_type,
        models::WaitStateElementTypeEnum::IntermediateCatchEvent
    );
    let models::WaitStateDetails::TimerWaitStateDetails(td) = &tw.details else {
        panic!("TIMER details, got {:?}", tw.details);
    };
    assert!(matches!(td.due_date, types::Nullable::Present(d) if d > 0));
    assert_eq!(td.repetitions, types::Nullable::Null);

    let sw = by_type(models::WaitStateTypeEnum::Signal);
    assert_eq!(sw.process_instance_key.0, keys["signalled"].to_string());
    let models::WaitStateDetails::SignalWaitStateDetails(sd) = &sw.details else {
        panic!("SIGNAL details, got {:?}", sw.details);
    };
    assert_eq!(sd.signal_name, "go");

    let cw = by_type(models::WaitStateTypeEnum::Condition);
    assert_eq!(cw.process_instance_key.0, keys["gated"].to_string());
    let models::WaitStateDetails::ConditionWaitStateDetails(cd) = &cw.details else {
        panic!("CONDITION details, got {:?}", cw.details);
    };
    assert_eq!(cd.expression, "=approved = true");
    assert!(cd.events.is_empty(), "empty events = all events");

    // `waitStateType` isolates each new type.
    let only_signal = models::ElementInstanceWaitStateFilter {
        wait_state_type: Some(models::WaitStateTypeFilterProperty::WaitStateTypeEnum(
            models::WaitStateTypeEnum::Signal,
        )),
        ..models::ElementInstanceWaitStateFilter::new()
    };
    let resp = server
        .search_element_instance_wait_states_impl(&Some(models::ElementInstanceWaitStateQuery {
            sort: None,
            page: None,
            filter: Some(only_signal),
        }))
        .await
        .expect("filtered search returns");
    let Resp::Status200_TheElementInstanceWaitStateSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert_eq!(result.items.len(), 1);
    assert_eq!(ws_type(&result.items[0]), models::WaitStateTypeEnum::Signal);
}

#[tokio::test]
async fn wait_states_surface_open_user_tasks() {
    // Zeebe parity (#1042): an element instance parked on an open (native)
    // user task is a USER_TASK wait state — the canonical contract this
    // endpoint exists to surface. The row carries the user-task element
    // instance's own `elementId`, `elementType: USER_TASK`, and
    // `userTaskDetails` with the `taskKey`. The park disappears when the task
    // completes.
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let server = ServerImpl::default();

    let proc = ProcessBuilder::new("approval")
        .start_event("s")
        .user_task("review")
        .end_event("e")
        .connect("s", "review")
        .connect("review", "e")
        .build()
        .expect("valid user-task process");
    let mut names = std::collections::HashMap::new();
    names.insert("approval".to_string(), "approval.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let (instance_key, _) = server
        .create_for_stream(
            Some("approval".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create approval");

    // Filtering by the canonical USER_TASK type must return 200 (not 422) with
    // the parked user task.
    let user_task_filter = models::ElementInstanceWaitStateFilter {
        wait_state_type: Some(models::WaitStateTypeFilterProperty::WaitStateTypeEnum(
            models::WaitStateTypeEnum::UserTask,
        )),
        ..models::ElementInstanceWaitStateFilter::new()
    };
    let items = loop_until_wait_states(&server, Some(user_task_filter.clone()), 1).await;
    let park = items
        .iter()
        .find(|w| ws_type(w) == models::WaitStateTypeEnum::UserTask)
        .expect("a USER_TASK wait state");
    assert_eq!(park.element_id, "review");
    assert_eq!(
        park.element_type,
        models::WaitStateElementTypeEnum::UserTask
    );
    assert_eq!(park.process_instance_key.0, instance_key.to_string());
    // rootProcessInstanceKey is populated and equals the process instance key.
    assert_eq!(
        park.root_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(instance_key.to_string()))
    );
    // The park carries userTaskDetails with a present taskKey (and no job or
    // message details).
    let ud = match user_task_details(park) {
        types::Nullable::Present(d) => d,
        types::Nullable::Null => panic!("USER_TASK wait state carries user task details"),
    };
    let task_key: u64 = ud.task_key.0.parse().expect("numeric task key");
    assert!(task_key > 0, "taskKey is a real user-task key");
    // dueDate is required+nullable: a task without a due date surfaces it as
    // present-but-null (never omitted), keeping the response shape stable.
    assert!(
        matches!(ud.due_date, types::Nullable::Null),
        "dueDate is present-but-null for a task without a due date"
    );
    assert!(matches!(job_details(park), types::Nullable::Null));
    assert!(matches!(message_details(park), types::Nullable::Null));

    // Short-circuit guard (suppressed advisory, main.rs:9704): a concrete
    // `waitStateType` filter skips the read-model scans it excludes. Filtering
    // by `MESSAGE` must therefore surface *no* USER_TASK park for this instance
    // — the derived skip must never drop a matching row into the wrong bucket
    // nor leak an excluded source's rows past the filter.
    let message_filter = models::ElementInstanceWaitStateFilter {
        wait_state_type: Some(models::WaitStateTypeFilterProperty::WaitStateTypeEnum(
            models::WaitStateTypeEnum::Message,
        )),
        ..models::ElementInstanceWaitStateFilter::new()
    };
    let message_resp = server
        .search_element_instance_wait_states_impl(&Some(models::ElementInstanceWaitStateQuery {
            sort: None,
            page: None,
            filter: Some(message_filter),
        }))
        .await
        .expect("wait-state search returns");
    let Resp::Status200_TheElementInstanceWaitStateSearchResult(message_result) = message_resp
    else {
        panic!("expected a 200 result");
    };
    assert!(
        message_result
            .items
            .iter()
            .all(|w| ws_type(w) == models::WaitStateTypeEnum::Message),
        "a MESSAGE filter surfaces only MESSAGE wait states — no USER_TASK leak"
    );

    // Complete the user task; the park must disappear from the read model.
    let complete = server
        .complete_user_task_impl(
            &models::CompleteUserTaskPathParams {
                user_task_key: task_key.to_string(),
            },
            &None,
        )
        .await
        .expect("complete the review task");
    assert!(
            matches!(
                complete,
                apis::user_task::CompleteUserTaskResponse::Status204_TheUserTaskWasCompletedSuccessfully
            ),
            "completing the review task succeeds"
        );

    // Poll until no USER_TASK parks remain for this instance.
    let mut gone = false;
    for _ in 0..200 {
        let resp = server
            .search_element_instance_wait_states_impl(&Some(
                models::ElementInstanceWaitStateQuery {
                    sort: None,
                    page: None,
                    filter: Some(user_task_filter.clone()),
                },
            ))
            .await
            .expect("wait-state search returns");
        let Resp::Status200_TheElementInstanceWaitStateSearchResult(result) = resp else {
            panic!("expected a 200 result");
        };
        if result.items.is_empty() {
            gone = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        gone,
        "the USER_TASK wait state disappears once the task completes"
    );
}

#[tokio::test]
async fn wait_state_job_details_survive_activation() {
    // #1010 regression guard: a JOB wait state parked on an *activated* (locked)
    // job — the shape a worker-driven deployment like nano-workforce sits in,
    // where an agent service task is picked up and held by a worker — must still
    // carry the Camunda-8-required `jobType`/`jobKind`/`retries`. The read model
    // materialises `job_type` on `JobCreated`; `JobActivated` only rewrites
    // state/worker/deadline, so this pins that activation does not drop the type.
    let server = ServerImpl::default();

    let charger = ProcessBuilder::new("charger")
        .start_event("s")
        .service_task("charge", "pay")
        .end_event("e")
        .connect("s", "charge")
        .connect("charge", "e")
        .build()
        .expect("valid service-task process");
    let mut names = std::collections::HashMap::new();
    names.insert("charger".to_string(), "charger.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![charger],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let (charger_key, _) = server
        .create_for_stream(
            Some("charger".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create charger");

    // Park the job (Created), then activate it (Activated) as a worker would.
    let _ = loop_until_wait_states(&server, None, 1).await;
    let mut req = models::JobActivationRequest::new("pay".into(), 60_000, 10);
    req.request_timeout = Some(-1);
    let resp = server.activate_jobs_impl(&req).await.expect("activate ok");
    use apis::job::ActivateJobsResponse as ActR;
    let jobs = match resp {
        ActR::Status200_TheListOfActivatedJobs(r) => r.jobs,
        other => panic!("expected 200 list, got {other:?}"),
    };
    assert_eq!(jobs.len(), 1, "the 'pay' job activates");

    // The still-parked, now-activated job remains a JOB wait state with its
    // required contract fields intact.
    let items = loop_until_wait_states(&server, None, 1).await;
    let job = items
        .iter()
        .find(|w| {
            ws_type(w) == models::WaitStateTypeEnum::Job
                && w.process_instance_key.0 == charger_key.to_string()
        })
        .expect("the activated service-task job is still a JOB wait state");
    let jd = match job_details(job) {
        types::Nullable::Present(d) => d,
        types::Nullable::Null => panic!("JOB wait state carries job details"),
    };
    assert_eq!(
        jd.job_type, "pay",
        "activation must not drop the required jobType"
    );
    assert!(
        !jd.job_type.is_empty(),
        "jobType is required (Zeebe parity) and must never be empty"
    );
    assert_eq!(jd.job_kind, models::JobKindEnum::BpmnElement);
    assert!(
        matches!(jd.retries, types::Nullable::Present(r) if r > 0),
        "retries is required and stays present across activation, got {:?}",
        jd.retries
    );
}

#[tokio::test]
async fn search_message_subscriptions_surfaces_open_subscriptions_and_filters() {
    // Message-subscription parity: searchMessageSubscriptions reports every
    // open, instance-scoped subscription as a CREATED / PROCESS_EVENT catch,
    // joined to its instance for process-definition attributes, and honours
    // the Zeebe filter contract.
    use apis::message_subscription::SearchMessageSubscriptionsResponse as Resp;
    let server = ServerImpl::default();

    let waiter = ProcessBuilder::new("waiter")
        .start_event("s")
        .message_intermediate_catch_event("await", "OrderPlaced", "orderId")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process");
    let mut names = std::collections::HashMap::new();
    names.insert("waiter".to_string(), "waiter.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![waiter],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let mut vars = std::collections::BTreeMap::new();
    vars.insert("orderId".to_string(), Value::Str("A1".to_string()));
    let (waiter_key, _) = server
        .create_for_stream(Some("waiter".into()), None, vars)
        .await
        .expect("create waiter");

    // Poll until the subscription is projected.
    let mut items = Vec::new();
    for _ in 0..200 {
        let resp = server
            .search_message_subscriptions_impl(&None)
            .await
            .expect("search returns");
        let Resp::Status200_TheMessageSubscriptionSearchResult(result) = resp else {
            panic!("expected a 200 result");
        };
        if !result.items.is_empty() {
            items = result.items;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(items.len(), 1, "one open subscription is projected");
    let sub = &items[0];
    assert_eq!(sub.element_id, "await");
    assert_eq!(sub.message_name, "OrderPlaced");
    assert_eq!(sub.process_definition_id, "waiter");
    assert_eq!(
        sub.correlation_key,
        types::Nullable::Present("A1".to_string())
    );
    assert_eq!(
        sub.process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(waiter_key.to_string()))
    );
    assert_eq!(
        sub.message_subscription_state,
        models::MessageSubscriptionStateEnum::Created
    );
    assert_eq!(
        sub.message_subscription_type,
        models::MessageSubscriptionTypeEnum::ProcessEvent
    );
    assert_eq!(sub.process_definition_version, types::Nullable::Present(1));
    assert_eq!(sub.tenant_id, "<default>");

    // Filter by messageName = OrderPlaced matches; a different name excludes.
    let hit = models::MessageSubscriptionFilter {
        message_name: Some(models::StringFilterProperty::String(
            "OrderPlaced".to_string(),
        )),
        ..models::MessageSubscriptionFilter::new()
    };
    let resp = server
        .search_message_subscriptions_impl(&Some(models::MessageSubscriptionSearchQuery {
            page: None,
            sort: None,
            filter: Some(hit),
        }))
        .await
        .expect("filtered search returns");
    let Resp::Status200_TheMessageSubscriptionSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert_eq!(result.items.len(), 1);

    let miss = models::MessageSubscriptionFilter {
        message_name: Some(models::StringFilterProperty::String("Nope".to_string())),
        ..models::MessageSubscriptionFilter::new()
    };
    let resp = server
        .search_message_subscriptions_impl(&Some(models::MessageSubscriptionSearchQuery {
            page: None,
            sort: None,
            filter: Some(miss),
        }))
        .await
        .expect("filtered search returns");
    let Resp::Status200_TheMessageSubscriptionSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert!(result.items.is_empty());

    // Helper: run one filter and return how many rows it matches.
    async fn count(server: &ServerImpl, filter: models::MessageSubscriptionFilter) -> usize {
        let resp = server
            .search_message_subscriptions_impl(&Some(models::MessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(filter),
            }))
            .await
            .expect("filtered search returns");
        let Resp::Status200_TheMessageSubscriptionSearchResult(result) = resp else {
            panic!("expected a 200 result");
        };
        result.items.len()
    }

    // processDefinitionVersion (Integer) is now honoured, not ignored.
    assert_eq!(
        count(
            &server,
            models::MessageSubscriptionFilter {
                process_definition_version: Some(models::IntegerFilterProperty::I32(1)),
                ..models::MessageSubscriptionFilter::new()
            }
        )
        .await,
        1,
        "version == 1 matches"
    );
    assert_eq!(
        count(
            &server,
            models::MessageSubscriptionFilter {
                process_definition_version: Some(models::IntegerFilterProperty::I32(2)),
                ..models::MessageSubscriptionFilter::new()
            }
        )
        .await,
        0,
        "version == 2 excludes"
    );
    assert_eq!(
        count(
            &server,
            models::MessageSubscriptionFilter {
                process_definition_version: Some(
                    models::IntegerFilterProperty::AdvancedIntegerFilter(
                        models::AdvancedIntegerFilter {
                            dollar_gte: Some(1),
                            dollar_lt: Some(5),
                            ..models::AdvancedIntegerFilter::new()
                        }
                    )
                ),
                ..models::MessageSubscriptionFilter::new()
            }
        )
        .await,
        1,
        "version range 1..5 matches"
    );

    // lastUpdatedDate (DateTime) is now honoured: the row has a timestamp, so
    // `$exists: true` matches and a far-future `$gt` excludes.
    assert_eq!(
        count(
            &server,
            models::MessageSubscriptionFilter {
                last_updated_date: Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(
                    models::AdvancedDateTimeFilter {
                        dollar_exists: Some(true),
                        ..models::AdvancedDateTimeFilter::new()
                    }
                )),
                ..models::MessageSubscriptionFilter::new()
            }
        )
        .await,
        1,
        "lastUpdatedDate exists"
    );
    let far_future = chrono::DateTime::<chrono::Utc>::from_timestamp(4_102_444_800, 0).unwrap();
    assert_eq!(
        count(
            &server,
            models::MessageSubscriptionFilter {
                last_updated_date: Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(
                    models::AdvancedDateTimeFilter {
                        dollar_gt: Some(far_future),
                        ..models::AdvancedDateTimeFilter::new()
                    }
                )),
                ..models::MessageSubscriptionFilter::new()
            }
        )
        .await,
        0,
        "lastUpdatedDate after 2100 excludes"
    );

    // Fields Nano does not project (processDefinitionName /
    // inboundConnectorType) are treated as absent: an equality filter yields
    // no rows (not silently ignored) while `$exists: false` matches.
    // (`toolName` is no longer in this list — it is projected for
    // START_EVENT subscriptions, #1499; this process deploys no message
    // start event, so its PROCESS_EVENT row still carries no tool name and
    // behaves like an absent field here.)
    for field_setter in [
        |f: &mut models::MessageSubscriptionFilter, v: models::StringFilterProperty| {
            f.process_definition_name = Some(v)
        },
        |f: &mut models::MessageSubscriptionFilter, v: models::StringFilterProperty| {
            f.tool_name = Some(v)
        },
        |f: &mut models::MessageSubscriptionFilter, v: models::StringFilterProperty| {
            f.inbound_connector_type = Some(v)
        },
    ] {
        let mut eq = models::MessageSubscriptionFilter::new();
        field_setter(
            &mut eq,
            models::StringFilterProperty::String("x".to_string()),
        );
        assert_eq!(
            count(&server, eq).await,
            0,
            "equality on an unprojected field is not silently ignored"
        );

        let mut absent = models::MessageSubscriptionFilter::new();
        field_setter(
            &mut absent,
            models::StringFilterProperty::AdvancedStringFilter(models::AdvancedStringFilter {
                dollar_exists: Some(false),
                ..models::AdvancedStringFilter::new()
            }),
        );
        assert_eq!(
            count(&server, absent).await,
            1,
            "$exists:false matches an unprojected field"
        );
    }
}

#[tokio::test]
async fn search_message_start_subscriptions_have_unique_keys_and_sort_by_tool_name() {
    // #1499: a definition with several message start events yields one
    // START_EVENT row per start event, each with its own
    // `messageSubscriptionKey` (cursor pagination must not loop), and the
    // advertised `toolName` sort orders by tool name, not by key.
    use apis::message_subscription::SearchMessageSubscriptionsResponse as Resp;
    let server = ServerImpl::default();
    let multi = ProcessBuilder::new("multi")
        .message_start_event("s1", "m1")
        .message_start_event("s2", "m2")
        .end_event("e")
        .connect("s1", "e")
        .connect("s2", "e")
        .build()
        .expect("valid two-start process");
    let tool = |id: &str, name: &str| {
        let mut props = std::collections::BTreeMap::new();
        props.insert("io.camunda.tool:name".to_string(), name.to_string());
        ProcessBuilder::new(id)
            .message_start_event("s", format!("{id}-msg"))
            .end_event("e")
            .connect("s", "e")
            .with_properties("s", props)
            .build()
            .expect("valid tool process")
    };
    let mut names = std::collections::HashMap::new();
    for id in ["multi", "zeta-proc", "alpha-proc"] {
        names.insert(id.to_string(), format!("{id}.bpmn"));
    }
    // `zeta` deploys before `alpha`, so key order differs from name order.
    server
        .deploy_resources_locally(
            vec![
                multi,
                tool("zeta-proc", "zeta"),
                tool("alpha-proc", "alpha"),
            ],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let search = |q: models::MessageSubscriptionSearchQuery| {
        let server = &server;
        async move {
            let Resp::Status200_TheMessageSubscriptionSearchResult(r) = server
                .search_message_subscriptions_impl(&Some(q))
                .await
                .expect("search returns")
            else {
                panic!("expected a 200 result");
            };
            r
        }
    };
    let all = || models::MessageSubscriptionSearchQuery {
        page: None,
        sort: None,
        filter: None,
    };
    for _ in 0..200 {
        if search(all()).await.items.len() == 4 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(search(all()).await.items.len(), 4);

    // Page the two `multi` start subscriptions one at a time.
    let mut seen = Vec::new();
    let mut after: Option<String> = None;
    for _ in 0..4 {
        let r = search(models::MessageSubscriptionSearchQuery {
            page: Some(models::SearchQueryPageRequest::CursorForwardPagination(
                models::CursorForwardPagination {
                    after: after.take(),
                    limit: Some(1),
                },
            )),
            sort: None,
            filter: Some(models::MessageSubscriptionFilter {
                process_definition_id: Some(models::StringFilterProperty::String(
                    "multi".to_string(),
                )),
                ..models::MessageSubscriptionFilter::new()
            }),
        })
        .await;
        if r.items.is_empty() {
            break;
        }
        seen.extend(r.items.iter().map(|i| i.message_name.clone()));
        after = match r.page.end_cursor {
            types::Nullable::Present(c) => Some(c),
            types::Nullable::Null => None,
        };
    }
    seen.sort();
    assert_eq!(seen, vec!["m1".to_string(), "m2".to_string()]);

    // Sort by toolName ascending: alpha before zeta despite key order.
    let r = search(models::MessageSubscriptionSearchQuery {
        page: None,
        sort: Some(vec![models::MessageSubscriptionSearchQuerySortRequest {
            field: "toolName".to_string(),
            order: Some(models::SortOrderEnum::Asc),
        }]),
        filter: None,
    })
    .await;
    let tools: Vec<String> = r
        .items
        .into_iter()
        .filter_map(|i| match i.tool_name {
            types::Nullable::Present(t) => Some(t),
            types::Nullable::Null => None,
        })
        .collect();
    assert_eq!(tools, vec!["alpha".to_string(), "zeta".to_string()]);
}

#[tokio::test]
async fn search_message_subscriptions_projects_tool_name_on_start_events() {
    // MCP gateway parity (#1499): a process whose message start event
    // carries `zeebe:properties` tool markers deploys a definition-scoped
    // START_EVENT subscription whose `toolName` / `toolProperties` are
    // projected from `io.camunda.tool:*`, and the `toolName` filter honours
    // the Zeebe semantics (equality / `$like` on an absent value match no
    // rows; `$exists: false` matches rows with no tool name; `$exists: true`
    // matches rows that have one).
    use apis::message_subscription::SearchMessageSubscriptionsResponse as Resp;
    let server = ServerImpl::default();

    // A tool-marked message start process (the vendored Camunda e2e
    // fixture), a plain message start process (no tool markers), and an
    // instance-scoped catch process (a PROCESS_EVENT row once running).
    let tool_xml = include_str!("../../../engine-core/tests/fixtures/mcp-process-with-inputs.bpmn");
    let tool = parse_bpmn(tool_xml).expect("tool fixture parses");
    let plain = ProcessBuilder::new("plain-start")
        .message_start_event("s", "plain-message")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid plain message-start process");
    let waiter = ProcessBuilder::new("waiter")
        .start_event("s")
        .message_intermediate_catch_event("await", "OrderPlaced", "orderId")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process");
    let mut names = std::collections::HashMap::new();
    names.insert("mcpProcessWithInputs".to_string(), "mcp.bpmn".to_string());
    names.insert("plain-start".to_string(), "plain.bpmn".to_string());
    names.insert("waiter".to_string(), "waiter.bpmn".to_string());
    let mut defs = tool;
    defs.push(plain);
    defs.push(waiter);
    server
        .deploy_resources_locally(
            defs,
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    // Start an instance of the waiter so a PROCESS_EVENT row exists too.
    let mut vars = std::collections::BTreeMap::new();
    vars.insert("orderId".to_string(), Value::Str("A1".to_string()));
    server
        .create_for_stream(Some("waiter".into()), None, vars)
        .await
        .expect("create waiter");

    // Poll until all three rows are projected (two START_EVENT + one
    // PROCESS_EVENT).
    let mut items = Vec::new();
    for _ in 0..200 {
        let resp = server
            .search_message_subscriptions_impl(&None)
            .await
            .expect("search returns");
        let Resp::Status200_TheMessageSubscriptionSearchResult(result) = resp else {
            panic!("expected a 200 result");
        };
        if result.items.len() == 3 {
            items = result.items;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        items.len(),
        3,
        "two START_EVENT rows plus one PROCESS_EVENT row are projected"
    );

    // The tool-marked START_EVENT row carries the full tool metadata.
    let tool_row = items
        .iter()
        .find(|i| i.process_definition_id == "mcpProcessWithInputs")
        .expect("the tool process's start subscription is projected");
    assert_eq!(
        tool_row.message_subscription_type,
        models::MessageSubscriptionTypeEnum::StartEvent
    );
    assert_eq!(tool_row.element_id, "StartEvent_1");
    assert_eq!(tool_row.message_name, "mcp-process-with-inputs");
    assert_eq!(
        tool_row.tool_name,
        types::Nullable::Present("mcp-process-with-inputs".to_string())
    );
    assert_eq!(
        tool_row.tool_properties.get("io.camunda.tool:input_1_name"),
        Some(&"firstName".to_string())
    );
    assert_eq!(tool_row.tool_properties.len(), 9);
    // A definition-scoped subscription is not bound to an instance.
    assert_eq!(tool_row.process_instance_key, types::Nullable::Null);
    assert_eq!(tool_row.element_instance_key, types::Nullable::Null);
    assert_eq!(tool_row.correlation_key, types::Nullable::Null);
    assert_eq!(
        tool_row.message_subscription_state,
        models::MessageSubscriptionStateEnum::Created
    );
    assert_eq!(
        tool_row.process_definition_version,
        types::Nullable::Present(1)
    );

    // The plain message start row is a START_EVENT with no tool metadata.
    let plain_row = items
        .iter()
        .find(|i| i.process_definition_id == "plain-start")
        .expect("the plain process's start subscription is projected");
    assert_eq!(
        plain_row.message_subscription_type,
        models::MessageSubscriptionTypeEnum::StartEvent
    );
    assert_eq!(plain_row.tool_name, types::Nullable::Null);
    assert!(plain_row.tool_properties.is_empty());

    // The instance-scoped catch row is a PROCESS_EVENT with no tool metadata.
    let catch_row = items
        .iter()
        .find(|i| i.process_definition_id == "waiter")
        .expect("the waiter's catch subscription is projected");
    assert_eq!(
        catch_row.message_subscription_type,
        models::MessageSubscriptionTypeEnum::ProcessEvent
    );
    assert_eq!(catch_row.tool_name, types::Nullable::Null);
    assert!(matches!(
        catch_row.process_instance_key,
        types::Nullable::Present(_)
    ));

    // Helper: run one filter and return the matched processDefinitionIds.
    async fn matched_ids(
        server: &ServerImpl,
        filter: models::MessageSubscriptionFilter,
    ) -> Vec<String> {
        let resp = server
            .search_message_subscriptions_impl(&Some(models::MessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(filter),
            }))
            .await
            .expect("filtered search returns");
        let Resp::Status200_TheMessageSubscriptionSearchResult(result) = resp else {
            panic!("expected a 200 result");
        };
        let mut ids: Vec<String> = result
            .items
            .into_iter()
            .map(|i| i.process_definition_id)
            .collect();
        ids.sort();
        ids
    }
    let tool_filter = |v: models::StringFilterProperty| models::MessageSubscriptionFilter {
        tool_name: Some(v),
        ..models::MessageSubscriptionFilter::new()
    };

    // toolName equality matches only the tool-marked START_EVENT row.
    assert_eq!(
        matched_ids(
            &server,
            tool_filter(models::StringFilterProperty::String(
                "mcp-process-with-inputs".to_string()
            ))
        )
        .await,
        vec!["mcpProcessWithInputs".to_string()]
    );
    // Equality on a value no row carries matches nothing.
    assert!(
        matched_ids(
            &server,
            tool_filter(models::StringFilterProperty::String("nope".to_string()))
        )
        .await
        .is_empty(),
        "equality on an absent tool name matches no rows"
    );
    // `$like` behaves like equality w.r.t. absent values.
    assert_eq!(
        matched_ids(
            &server,
            tool_filter(models::StringFilterProperty::AdvancedStringFilter(
                models::AdvancedStringFilter {
                    dollar_like: Some("mcp-process-*".to_string()),
                    ..models::AdvancedStringFilter::new()
                }
            ))
        )
        .await,
        vec!["mcpProcessWithInputs".to_string()]
    );
    // `$exists: true` matches only the row that has a tool name.
    assert_eq!(
        matched_ids(
            &server,
            tool_filter(models::StringFilterProperty::AdvancedStringFilter(
                models::AdvancedStringFilter {
                    dollar_exists: Some(true),
                    ..models::AdvancedStringFilter::new()
                }
            ))
        )
        .await,
        vec!["mcpProcessWithInputs".to_string()]
    );
    // `$exists: false` matches every row without a tool name.
    assert_eq!(
        matched_ids(
            &server,
            tool_filter(models::StringFilterProperty::AdvancedStringFilter(
                models::AdvancedStringFilter {
                    dollar_exists: Some(false),
                    ..models::AdvancedStringFilter::new()
                }
            ))
        )
        .await,
        vec!["plain-start".to_string(), "waiter".to_string()]
    );

    // messageSubscriptionType filters select each side.
    let type_filter = |t: models::MessageSubscriptionTypeEnum| models::MessageSubscriptionFilter {
        message_subscription_type: Some(
            models::MessageSubscriptionTypeFilterProperty::MessageSubscriptionTypeEnum(t),
        ),
        ..models::MessageSubscriptionFilter::new()
    };
    assert_eq!(
        matched_ids(
            &server,
            type_filter(models::MessageSubscriptionTypeEnum::StartEvent)
        )
        .await,
        vec![
            "mcpProcessWithInputs".to_string(),
            "plain-start".to_string()
        ]
    );
    assert_eq!(
        matched_ids(
            &server,
            type_filter(models::MessageSubscriptionTypeEnum::ProcessEvent)
        )
        .await,
        vec!["waiter".to_string()]
    );

    // Correlating the tool message starts a new instance of the tool
    // process (the subscription mints instances; the START_EVENT row stays).
    let correlate = server
        .correlate_message_impl(&models::MessageCorrelationRequest {
            business_id: None,
            name: "mcp-process-with-inputs".to_string(),
            correlation_key: None,
            variables: None,
            tenant_id: None,
        })
        .await
        .expect("correlate returns");
    assert!(
            matches!(
                correlate,
                apis::message::CorrelateMessageResponse::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(_)
            ),
            "the tool message starts an instance"
        );
}

#[tokio::test]
async fn search_correlated_message_subscriptions_records_history_and_filters() {
    // Correlating a message to an open instance-scoped subscription records a
    // row in the correlation-history read model, surfaced by
    // searchCorrelatedMessageSubscriptions with the Zeebe result contract.
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Resp;
    let server = ServerImpl::default();

    // Empty before any correlation.
    let resp = server
        .search_correlated_message_subscriptions_impl(&None)
        .await
        .expect("search returns");
    let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert!(result.items.is_empty());

    let waiter = ProcessBuilder::new("waiter")
        .start_event("s")
        .message_intermediate_catch_event("await", "OrderPlaced", "orderId")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process");
    let mut names = std::collections::HashMap::new();
    names.insert("waiter".to_string(), "waiter.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![waiter],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let mut vars = std::collections::BTreeMap::new();
    vars.insert("orderId".to_string(), Value::Str("A1".to_string()));
    let (waiter_key, _) = server
        .create_for_stream(Some("waiter".into()), None, vars)
        .await
        .expect("create waiter");

    // Publish the message that correlates the open subscription.
    let correlate = server
        .correlate_message_impl(&models::MessageCorrelationRequest {
            business_id: None,
            name: "OrderPlaced".to_string(),
            correlation_key: Some("A1".to_string()),
            variables: None,
            tenant_id: None,
        })
        .await
        .expect("correlate returns");
    assert!(matches!(
            correlate,
            apis::message::CorrelateMessageResponse::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(_)
        ));

    // Poll until the correlation history row is projected.
    let mut items = Vec::new();
    for _ in 0..200 {
        let resp = server
            .search_correlated_message_subscriptions_impl(&None)
            .await
            .expect("search returns");
        let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(result) = resp else {
            panic!("expected a 200 result");
        };
        if !result.items.is_empty() {
            items = result.items;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(items.len(), 1, "one correlation is recorded");
    let corr = &items[0];
    assert_eq!(corr.element_id, "await");
    assert_eq!(corr.message_name, "OrderPlaced");
    assert_eq!(corr.process_definition_id, "waiter");
    assert_eq!(
        corr.correlation_key,
        types::Nullable::Present("A1".to_string())
    );
    assert_eq!(corr.process_instance_key.0, waiter_key.to_string());
    assert_eq!(corr.tenant_id, "<default>");
    // messageKey and subscriptionKey are populated non-empty keys.
    assert!(!corr.message_key.0.is_empty());
    assert!(!corr.subscription_key.0.is_empty());

    // Filter by messageName matches; a different name excludes.
    let hit = models::CorrelatedMessageSubscriptionFilter {
        message_name: Some(models::StringFilterProperty::String(
            "OrderPlaced".to_string(),
        )),
        ..models::CorrelatedMessageSubscriptionFilter::new()
    };
    let resp = server
        .search_correlated_message_subscriptions_impl(&Some(
            models::CorrelatedMessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(hit),
            },
        ))
        .await
        .expect("filtered search returns");
    let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert_eq!(result.items.len(), 1);

    // Zeebe-parity Integer/DateTime filters: partitionId and correlationTime.
    // partitionId is 1-based; the sole correlation is on partition 1.
    let by_partition = models::CorrelatedMessageSubscriptionFilter {
        partition_id: Some(models::IntegerFilterProperty::I32(corr.partition_id)),
        ..models::CorrelatedMessageSubscriptionFilter::new()
    };
    let resp = server
        .search_correlated_message_subscriptions_impl(&Some(
            models::CorrelatedMessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(by_partition),
            },
        ))
        .await
        .expect("partition-filtered search returns");
    let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert_eq!(result.items.len(), 1, "partitionId filter matches");

    let wrong_partition = models::CorrelatedMessageSubscriptionFilter {
        partition_id: Some(models::IntegerFilterProperty::I32(corr.partition_id + 1)),
        ..models::CorrelatedMessageSubscriptionFilter::new()
    };
    let resp = server
        .search_correlated_message_subscriptions_impl(&Some(
            models::CorrelatedMessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(wrong_partition),
            },
        ))
        .await
        .expect("partition-filtered search returns");
    let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert!(
        result.items.is_empty(),
        "a non-matching partitionId excludes the row"
    );

    // correlationTime is a real DateTime filter: an open upper bound matches.
    let by_time = models::CorrelatedMessageSubscriptionFilter {
        correlation_time: Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(
            models::AdvancedDateTimeFilter {
                dollar_gt: Some(chrono::DateTime::<chrono::Utc>::from_timestamp_millis(0).unwrap()),
                ..models::AdvancedDateTimeFilter::new()
            },
        )),
        ..models::CorrelatedMessageSubscriptionFilter::new()
    };
    let resp = server
        .search_correlated_message_subscriptions_impl(&Some(
            models::CorrelatedMessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(by_time),
            },
        ))
        .await
        .expect("time-filtered search returns");
    let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert_eq!(result.items.len(), 1, "correlationTime $gt epoch matches");

    let miss = models::CorrelatedMessageSubscriptionFilter {
        message_name: Some(models::StringFilterProperty::String("Nope".to_string())),
        ..models::CorrelatedMessageSubscriptionFilter::new()
    };
    let resp = server
        .search_correlated_message_subscriptions_impl(&Some(
            models::CorrelatedMessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(miss),
            },
        ))
        .await
        .expect("filtered search returns");
    let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert!(result.items.is_empty());

    // The open subscription is dropped once correlated.
    use apis::message_subscription::SearchMessageSubscriptionsResponse as OpenResp;
    let resp = server
        .search_message_subscriptions_impl(&None)
        .await
        .expect("search returns");
    let OpenResp::Status200_TheMessageSubscriptionSearchResult(result) = resp else {
        panic!("expected a 200 result");
    };
    assert!(
        result.items.is_empty(),
        "the correlated subscription is no longer open"
    );
}

#[tokio::test]
async fn correlated_message_subscription_keeps_its_consumption_definition_after_migration() {
    // #2045: a correlation is reported against the definition the instance
    // ran when it consumed the message, not the one a later migration of the
    // still-running instance moved it to.
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Resp;
    let server = ServerImpl::default();
    let shape = |id: &str| {
        ProcessBuilder::new(id)
            .start_event("s")
            .message_intermediate_catch_event("await", "OrderPlaced", "orderId")
            .service_task("t", "worker")
            .end_event("e")
            .connect("s", "await")
            .connect("await", "t")
            .connect("t", "e")
            .build()
            .expect("valid process")
    };
    let mut names = std::collections::HashMap::new();
    names.insert("waiter".to_string(), "waiter.bpmn".to_string());
    names.insert("waiter2".to_string(), "waiter2.bpmn".to_string());
    // Take each definition key from its own deployment result: the
    // read-model projection is asynchronous, so resolving keys through
    // `store.process_definitions()` right after deploying races the
    // exporter.
    let mut keys = Vec::new();
    for id in ["waiter", "waiter2"] {
        let (result, _events) = server
            .deploy_resources_locally(
                vec![shape(id)],
                &names,
                Vec::new(),
                &std::collections::HashMap::new(),
                "<default>",
            )
            .await
            .expect("deploy succeeds");
        let key = result
            .deployments
            .iter()
            .find_map(|m| match &m.process_definition {
                nanobpm_gateway_rest::types::Nullable::Present(p) => {
                    Some(p.process_definition_key.0.clone())
                }
                nanobpm_gateway_rest::types::Nullable::Null => None,
            })
            .expect("deployment reports the process definition");
        keys.push(key);
    }
    let (source_key, target_key) = (keys[0].clone(), keys[1].clone());

    let mut vars = std::collections::BTreeMap::new();
    vars.insert("orderId".to_string(), Value::Str("A1".to_string()));
    let (instance_key, _) = server
        .create_for_stream(Some("waiter".into()), None, vars)
        .await
        .expect("create waiter");
    let correlate = server
        .correlate_message_impl(&models::MessageCorrelationRequest {
            business_id: None,
            name: "OrderPlaced".to_string(),
            correlation_key: Some("A1".to_string()),
            variables: None,
            tenant_id: None,
        })
        .await
        .expect("correlate returns");
    assert!(matches!(
            correlate,
            apis::message::CorrelateMessageResponse::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(_)
        ));

    let search = |filter: Option<models::CorrelatedMessageSubscriptionFilter>| {
        let server = &server;
        async move {
            let query = filter.map(|f| models::CorrelatedMessageSubscriptionSearchQuery {
                page: None,
                sort: None,
                filter: Some(f),
            });
            let Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(result) = server
                .search_correlated_message_subscriptions_impl(&query)
                .await
                .expect("search returns")
            else {
                panic!("expected a 200 result");
            };
            result.items
        }
    };
    for _ in 0..200 {
        if !search(None).await.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let migrated = server
        .migrate_process_instance_impl(
            &models::MigrateProcessInstancePathParams {
                process_instance_key: instance_key.to_string(),
            },
            &models::ProcessInstanceMigrationInstruction::new(
                models::ProcessDefinitionKey(target_key.clone()),
                vec![models::MigrateProcessInstanceMappingInstruction {
                    source_element_id: "t".to_string(),
                    target_element_id: "t".to_string(),
                }],
            ),
        )
        .await
        .expect("migrate returns");
    assert!(
            matches!(
                migrated,
                apis::process_instance::MigrateProcessInstanceResponse::Status204_TheProcessInstanceIsMigrated
            ),
            "the instance migrates"
        );
    for _ in 0..200 {
        if server
            .store
            .process_instance(instance_key)
            .is_some_and(|i| i.process_definition_key == target_key)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        server
            .store
            .process_instance(instance_key)
            .map(|i| i.process_definition_key),
        Some(target_key.clone()),
        "the migration is projected"
    );

    let items = search(None).await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].process_definition_id, "waiter");
    assert_eq!(
        items[0].process_definition_key,
        types::Nullable::Present(models::ProcessDefinitionKey(source_key.clone()))
    );
    let by_source = search(Some(models::CorrelatedMessageSubscriptionFilter {
        process_definition_id: Some(models::StringFilterProperty::String("waiter".to_string())),
        ..models::CorrelatedMessageSubscriptionFilter::new()
    }))
    .await;
    assert_eq!(
        by_source.len(),
        1,
        "found by the consumption-time definition"
    );
    let by_target = search(Some(models::CorrelatedMessageSubscriptionFilter {
        process_definition_id: Some(models::StringFilterProperty::String("waiter2".to_string())),
        ..models::CorrelatedMessageSubscriptionFilter::new()
    }))
    .await;
    assert!(
        by_target.is_empty(),
        "not re-attributed to the migration target"
    );
}

/// Polls `searchElementInstanceWaitStates` until at least `want` items are
/// projected *and* every item's element type has resolved (the element
/// instance and message/job read models are separate, correlation-hash-placed
/// shards, so the type can briefly lag as `UNKNOWN`), returning them.
async fn loop_until_wait_states(
    server: &ServerImpl,
    filter: Option<models::ElementInstanceWaitStateFilter>,
    want: usize,
) -> Vec<models::ElementInstanceWaitStateResult> {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    for _ in 0..200 {
        let resp = server
            .search_element_instance_wait_states_impl(&Some(
                models::ElementInstanceWaitStateQuery {
                    sort: None,
                    page: None,
                    filter: filter.clone(),
                },
            ))
            .await
            .expect("wait-state search returns");
        let Resp::Status200_TheElementInstanceWaitStateSearchResult(result) = resp else {
            panic!("expected a 200 result");
        };
        if result.items.len() >= want
            && result
                .items
                .iter()
                .all(|w| w.element_type != models::WaitStateElementTypeEnum::Unknown)
        {
            return result.items;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("wait states never reached {want} resolved items");
}

/// The wait state's type, derived from its discriminated `details`. Also
/// pins the generated wire form: the serialized details carry exactly one
/// `waitStateType` key whose value is the discriminator MAPPING key (`JOB`,
/// …), never the member schema name (#1295 review of the postprocessor).
fn ws_type(w: &models::ElementInstanceWaitStateResult) -> models::WaitStateTypeEnum {
    let wire = serde_json::to_string(&w.details).expect("details serialize");
    assert_eq!(
        wire.matches("\"waitStateType\"").count(),
        1,
        "exactly one discriminator on the wire: {wire}"
    );
    let tag: serde_json::Value = serde_json::from_str(&wire).expect("valid JSON");
    assert_eq!(
        tag["waitStateType"].as_str(),
        Some(wait_state_type_of(&w.details)),
        "wire tag is the mapping key: {wire}"
    );
    let back: models::WaitStateDetails =
        serde_json::from_str(&wire).expect("the wire form deserializes");
    assert_eq!(back, w.details, "wire form round-trips to the same variant");
    wait_state_type_of(&w.details)
        .parse()
        .expect("a known waitStateType")
}

/// `JOB` details of a wait state (`Null` for any other type).
fn job_details(
    w: &models::ElementInstanceWaitStateResult,
) -> types::Nullable<models::JobWaitStateDetails> {
    match &w.details {
        models::WaitStateDetails::JobWaitStateDetails(d) => types::Nullable::Present(d.clone()),
        _ => types::Nullable::Null,
    }
}

/// `MESSAGE` details of a wait state (`Null` for any other type).
fn message_details(
    w: &models::ElementInstanceWaitStateResult,
) -> types::Nullable<models::MessageWaitStateDetails> {
    match &w.details {
        models::WaitStateDetails::MessageWaitStateDetails(d) => types::Nullable::Present(d.clone()),
        _ => types::Nullable::Null,
    }
}

/// `USER_TASK` details of a wait state (`Null` for any other type).
fn user_task_details(
    w: &models::ElementInstanceWaitStateResult,
) -> types::Nullable<models::UserTaskWaitStateDetails> {
    match &w.details {
        models::WaitStateDetails::UserTaskWaitStateDetails(d) => {
            types::Nullable::Present(d.clone())
        }
        _ => types::Nullable::Null,
    }
}

#[tokio::test]
async fn search_element_instances_supports_or_filter() {
    // Follow-up #4: the $or filter returns element instances matching ANY of
    // its clauses (each clause an AND), on top of the top-level AND.
    use apis::element_instance::SearchElementInstancesResponse as SearchResp;
    let server = ServerImpl::default();

    // A parallel fork parks two user tasks simultaneously.
    let proc = ProcessBuilder::new("fork")
        .start_event("s")
        .parallel_gateway("split")
        .user_task("a")
        .user_task("b")
        .parallel_gateway("join")
        .end_event("e")
        .connect("s", "split")
        .connect("split", "a")
        .connect("split", "b")
        .connect("a", "join")
        .connect("b", "join")
        .connect("join", "e")
        .build()
        .expect("valid parallel process");
    let mut names = std::collections::HashMap::new();
    names.insert("fork".to_string(), "fork.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let (instance_key, _) = server
        .create_for_stream(Some("fork".into()), None, std::collections::BTreeMap::new())
        .await
        .expect("create the fork instance");

    // Wait until both user-task element instances are projected.
    let mut ok = false;
    for _ in 0..200 {
        let SearchResp::Status200_TheElementInstanceSearchResult(result) =
            server.search_element_instances_impl(&None).await.unwrap()
        else {
            panic!("expected 200");
        };
        let n = result
            .items
            .iter()
            .filter(|i| i.element_id == "a" || i.element_id == "b")
            .count();
        if n == 2 {
            // rootProcessInstanceKey is populated and equals the instance key.
            for item in &result.items {
                assert_eq!(
                    item.root_process_instance_key,
                    types::Nullable::Present(models::ProcessInstanceKey(instance_key.to_string()))
                );
            }
            ok = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(ok, "both user-task element instances project");

    // $or over element ids a/b returns both.
    let or_filter = models::ElementInstanceFilter {
        dollar_or: Some(vec![
            models::ElementInstanceFilterFields {
                element_id: Some(models::ElementIdFilterProperty::String("a".to_string())),
                ..models::ElementInstanceFilterFields::new()
            },
            models::ElementInstanceFilterFields {
                element_id: Some(models::ElementIdFilterProperty::String("b".to_string())),
                ..models::ElementInstanceFilterFields::new()
            },
        ]),
        process_instance_key: Some(models::ProcessInstanceKey(instance_key.to_string())),
        ..models::ElementInstanceFilter::new()
    };
    let matched = search_ei_with_filter(&server, or_filter).await;
    let mut ids: Vec<String> = matched.iter().map(|i| i.element_id.clone()).collect();
    ids.sort();
    assert_eq!(ids, vec!["a".to_string(), "b".to_string()]);

    // Top-level AND still constrains the $or: elementId=a AND $or(a,b) → just a.
    let and_or = models::ElementInstanceFilter {
        element_id: Some(models::ElementIdFilterProperty::String("a".to_string())),
        dollar_or: Some(vec![
            models::ElementInstanceFilterFields {
                element_id: Some(models::ElementIdFilterProperty::String("a".to_string())),
                ..models::ElementInstanceFilterFields::new()
            },
            models::ElementInstanceFilterFields {
                element_id: Some(models::ElementIdFilterProperty::String("b".to_string())),
                ..models::ElementInstanceFilterFields::new()
            },
        ]),
        process_instance_key: Some(models::ProcessInstanceKey(instance_key.to_string())),
        ..models::ElementInstanceFilter::new()
    };
    let matched = search_ei_with_filter(&server, and_or).await;
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0].element_id, "a");
}

/// Runs `searchElementInstances` with the given filter, returning the items.
async fn search_ei_with_filter(
    server: &ServerImpl,
    filter: models::ElementInstanceFilter,
) -> Vec<models::ElementInstanceResult> {
    use apis::element_instance::SearchElementInstancesResponse as SearchResp;
    let query = models::ElementInstanceSearchQuery {
        page: None,
        sort: None,
        filter: Some(filter),
    };
    let SearchResp::Status200_TheElementInstanceSearchResult(result) = server
        .search_element_instances_impl(&Some(query))
        .await
        .expect("search returns")
    else {
        panic!("expected 200");
    };
    result.items
}

#[tokio::test]
async fn element_instance_incidents_scope_subtree_and_404() {
    // Follow-up #5: searchElementInstanceIncidents returns incidents of the
    // element instance and its scope-subtree descendants; unknown key → 404.
    // A sub-process gives a real parent scope: the inner service task's
    // incident must surface when querying the enclosing sub-process instance.
    use apis::element_instance::SearchElementInstanceIncidentsResponse as Resp;
    use apis::element_instance::SearchElementInstancesResponse as SearchResp;
    let server = ServerImpl::default();

    let proc = ProcessBuilder::new("failer")
        .start_event("s")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .service_task("work", "do-work")
        .contained_in("work", "sub")
        .end_event("sub_end")
        .contained_in("sub_end", "sub")
        .end_event("e")
        .connect("s", "sub")
        .connect("sub_start", "work")
        .connect("work", "sub_end")
        .connect("sub", "e")
        .build()
        .expect("valid sub-process definition");
    let mut names = std::collections::HashMap::new();
    names.insert("failer".to_string(), "failer.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let (instance_key, _) = server
        .create_for_stream(
            Some("failer".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the failer instance");

    // Activate the inner job and fail it with no retries → raises an incident.
    let jobs = server
        .activate_for_stream("do-work", "w", 10, 60_000, None)
        .await;
    assert_eq!(jobs.len(), 1, "one service-task job is parked");
    let job_key: u64 = jobs[0].job_key.0.parse().expect("numeric job key");
    server
        .fail_job_for_stream(job_key, 0, "boom".to_string())
        .await
        .expect("fail the job")
        .wait()
        .await;

    // Find the inner work element instance (with its incident) and its
    // enclosing sub-process element instance.
    let mut found = None;
    for _ in 0..200 {
        let SearchResp::Status200_TheElementInstanceSearchResult(result) =
            server.search_element_instances_impl(&None).await.unwrap()
        else {
            panic!("expected 200");
        };
        let work = result
            .items
            .iter()
            .find(|i| i.element_id == "work" && i.has_incident);
        let sub = result.items.iter().find(|i| i.element_id == "sub");
        if let (Some(w), Some(s)) = (work, sub) {
            found = Some((
                w.element_instance_key.0.clone(),
                s.element_instance_key.0.clone(),
            ));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let (work_ei, sub_ei) = found.expect("inner task incident and sub-process instance project");

    let empty_query = models::IncidentSearchQuery {
        page: None,
        sort: None,
        filter: None,
    };

    // Querying the inner work element instance itself returns its own incident.
    let path = models::SearchElementInstanceIncidentsPathParams {
        element_instance_key: work_ei.clone(),
    };
    let Resp::Status200_TheElementInstanceIncidentSearchResult(result) = server
        .search_element_instance_incidents_impl(&path, &empty_query)
        .await
        .expect("incidents search returns")
    else {
        panic!("expected 200");
    };
    assert_eq!(result.items.len(), 1);
    assert_eq!(
        result.items[0].process_instance_key.0,
        instance_key.to_string()
    );

    // Querying the enclosing sub-process element instance includes the inner
    // task's incident via the scope-subtree closure.
    let path = models::SearchElementInstanceIncidentsPathParams {
        element_instance_key: sub_ei.clone(),
    };
    let Resp::Status200_TheElementInstanceIncidentSearchResult(result) = server
        .search_element_instance_incidents_impl(&path, &empty_query)
        .await
        .expect("incidents search returns")
    else {
        panic!("expected 200");
    };
    assert_eq!(
        result.items.len(),
        1,
        "the sub-process scope sees its descendant's incident"
    );

    // An unknown element instance key is a 404.
    let path = models::SearchElementInstanceIncidentsPathParams {
        element_instance_key: "999999999".to_string(),
    };
    let resp = server
        .search_element_instance_incidents_impl(&path, &empty_query)
        .await
        .expect("incidents search returns");
    assert!(matches!(
        resp,
        Resp::Status404_TheElementInstanceWithTheGivenKeyWasNotFound(_)
    ));
}

/// The operator "fix-and-retry" loop that the console Process Explorer drives
/// (issue #594): a script's FEEL expression fails on bad data → incident; an
/// operator corrects the variable and resolves the incident; the script
/// re-evaluates and the token advances. Exercises the surface-independent
/// [`ServerImpl::set_variables_core`] / [`ServerImpl::resolve_incident_core`]
/// that both the v2 REST API and the console handlers share, plus their
/// not-found outcomes.
#[tokio::test]
async fn operator_fix_and_retry_loop_via_shared_core() {
    let server = ServerImpl::default();

    // A script `=assert(n, n instance of number) + 1` raises an ExpressionEvaluation incident when `n` is a
    // string; fixing `n` and resolving re-evaluates it (no job retries needed,
    // unlike a job-exhaustion incident) — the exact data-fix loop the console
    // targets.
    let proc = ProcessBuilder::new("scripted-fail")
        .start_event("s")
        .script_task("calc", "=assert(n, n instance of number) + 1", "next")
        .end_event("e")
        .connect("s", "calc")
        .connect("calc", "e")
        .build()
        .expect("valid definition");
    let mut names = std::collections::HashMap::new();
    names.insert(
        "scripted-fail".to_string(),
        "scripted-fail.bpmn".to_string(),
    );
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let (instance_key, _) = server
        .create_for_stream(
            Some("scripted-fail".into()),
            None,
            std::collections::BTreeMap::from([("n".to_string(), Value::Str("oops".into()))]),
        )
        .await
        .expect("create the instance");

    // The expression incident projects into the read model.
    let mut incident_key = None;
    for _ in 0..200 {
        if let Some(i) = server
            .store
            .incidents()
            .into_iter()
            .find(|i| i.instance_key == instance_key && i.state == IncidentState::Active)
        {
            incident_key = Some(i.key);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let incident_key = incident_key.expect("incident projects");

    // Not-found outcomes: a bogus incident key / scope key are reported, not
    // silently swallowed.
    assert!(matches!(
        server.resolve_incident_core(999_999_999, None).await,
        ResolveIncidentOutcome::NotFound(_)
    ));
    assert!(matches!(
        server
            .set_variables_core(888_888_888, serde_json::Map::new(), false, None)
            .await,
        SetVariablesOutcome::ScopeNotFound(_)
    ));

    // Operator corrects `n` to a number, then resolves the incident.
    let mut fix = serde_json::Map::new();
    fix.insert("n".to_string(), serde_json::Value::Number(41.into()));
    assert!(matches!(
        server
            .set_variables_core(instance_key, fix, false, None)
            .await,
        SetVariablesOutcome::Updated
    ));
    assert!(matches!(
        server.resolve_incident_core(incident_key, None).await,
        ResolveIncidentOutcome::Resolved
    ));

    // The incident clears and the script re-evaluated (`next` == 42).
    let mut recovered = false;
    for _ in 0..200 {
        let still_open = server
            .store
            .incidents()
            .into_iter()
            .any(|i| i.instance_key == instance_key && i.state == IncidentState::Active);
        let next_written = server
            .store
            .instance_variables(instance_key)
            .iter()
            .any(|v| v.name == "next" && v.value == "42");
        if !still_open && next_written {
            recovered = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        recovered,
        "resolving the incident clears it and re-evaluates the script"
    );

    // Resolving an already-cleared incident is never re-resolved. Until the
    // completed instance is evicted from hot engine state (asynchronously,
    // once the exporter has projected it) the engine still holds the
    // resolved record and refuses with "already resolved"; after eviction
    // it is a not-found. Wait for eviction rather than racing it.
    let mut evicted = false;
    for _ in 0..200 {
        match server.resolve_incident_core(incident_key, None).await {
            ResolveIncidentOutcome::NotFound(_) => {
                evicted = true;
                break;
            }
            ResolveIncidentOutcome::NotResolvable(reason) => {
                assert!(reason.contains("already resolved"), "{reason}");
            }
            ResolveIncidentOutcome::Resolved => panic!("a cleared incident re-resolved"),
            ResolveIncidentOutcome::Unavailable(d) | ResolveIncidentOutcome::Internal(d) => {
                panic!("unexpected resolve failure: {d}")
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        evicted,
        "the resolved incident is evicted and becomes not-found"
    );
}

/// The console's single "Resolve incident" button, applied to a JobNoRetries incident, must
/// behave like Operate's incident "Retry": grant the parked job a retry and resolve in one
/// click. The public `/v2` surface (and the shared `resolve_incident_core`) stay strict — they
/// keep Zeebe parity and refuse to resolve while the job is out of retries.
#[tokio::test]
async fn console_operator_resolve_retries_a_job_exhaustion_incident() {
    let server = ServerImpl::default();

    let proc = ProcessBuilder::new("job-failer")
        .start_event("s")
        .service_task("work", "do-work")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "e")
        .build()
        .expect("valid definition");
    let mut names = std::collections::HashMap::new();
    names.insert("job-failer".to_string(), "job-failer.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let (instance_key, _) = server
        .create_for_stream(
            Some("job-failer".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the instance");

    // Activate the job and fail it with zero retries → a JobNoRetries incident parks the token.
    let jobs = server
        .activate_for_stream("do-work", "w", 10, 60_000, None)
        .await;
    assert_eq!(jobs.len(), 1, "one service-task job is parked");
    let job_key: u64 = jobs[0].job_key.0.parse().expect("numeric job key");
    server
        .fail_job_for_stream(job_key, 0, "boom".to_string())
        .await
        .expect("fail the job")
        .wait()
        .await;

    // The job-exhaustion incident projects into the read model.
    let mut incident_key = None;
    for _ in 0..200 {
        if let Some(i) = server
            .store
            .incidents()
            .into_iter()
            .find(|i| i.instance_key == instance_key && i.state == IncidentState::Active)
        {
            assert!(
                matches!(i.kind, IncidentKind::JobNoRetries),
                "the parked job with 0 retries raises a JobNoRetries incident"
            );
            incident_key = Some(i.key);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let incident_key = incident_key.expect("incident projects");

    // RED: the strict shared core (what `/v2` uses) refuses — the job still has no retries.
    // This is the exact "job has no retries" dead-end the Process Explorer button hit.
    assert!(
        matches!(
            server.resolve_incident_core(incident_key, None).await,
            ResolveIncidentOutcome::NotResolvable(_)
        ),
        "the shared core keeps Zeebe parity and refuses a 0-retry job incident"
    );

    // GREEN: the operator action grants the parked job a retry, then resolves — one click.
    assert!(matches!(
        server.resolve_incident_operator(incident_key).await,
        ResolveIncidentOutcome::Resolved
    ));

    // The incident clears and the job is back in the pool with a positive retry count.
    let mut recovered = false;
    for _ in 0..200 {
        let still_open = server
            .store
            .incidents()
            .into_iter()
            .any(|i| i.instance_key == instance_key && i.state == IncidentState::Active);
        let retried = server
            .store
            .jobs()
            .into_iter()
            .find(|j| j.key == job_key)
            .is_some_and(|j| j.retries >= 1);
        if !still_open && retried {
            recovered = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        recovered,
        "the operator resolve grants a retry, clears the incident, and returns the job"
    );

    // A second click does not silently re-grant a retry and re-resolve: the engine reports the
    // incident is already resolved (NotResolvable) or gone (NotFound) — never Resolved again.
    let second = server.resolve_incident_operator(incident_key).await;
    assert!(
        matches!(
            second,
            ResolveIncidentOutcome::NotResolvable(_) | ResolveIncidentOutcome::NotFound(_)
        ),
        "a second resolve must not re-resolve an already-cleared incident"
    );
}

/// Exercises [`ServerImpl::cancel_instance_core`] — the surface-independent
/// core the v2 REST API and the console Explorer share — on a running
/// instance, plus its not-found outcome.
#[tokio::test]
async fn cancel_instance_via_shared_core() {
    let server = ServerImpl::default();

    // A service task waits for a job no worker ever activates, so the
    // instance stays Active — exactly the state an operator cancels from the
    // Explorer.
    let proc = ProcessBuilder::new("waits-forever")
        .start_event("s")
        .service_task("work", "never-served")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "e")
        .build()
        .expect("valid definition");
    let mut names = std::collections::HashMap::new();
    names.insert(
        "waits-forever".to_string(),
        "waits-forever.bpmn".to_string(),
    );
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let (instance_key, _) = server
        .create_for_stream(
            Some("waits-forever".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the instance");

    // The instance projects as Active (waiting on the service-task job).
    let mut active = false;
    for _ in 0..200 {
        if server
            .store
            .process_instance(instance_key)
            .is_some_and(|r| r.state == ProcessInstanceState::Active)
        {
            active = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        active,
        "the instance projects as Active before cancellation"
    );

    // A bogus key is reported as not-found, not silently swallowed.
    assert!(matches!(
        server.cancel_instance_core(999_999_999, None).await,
        CancelInstanceOutcome::NotFound(_)
    ));

    // Cancelling discards the token and terminates the instance.
    assert!(matches!(
        server.cancel_instance_core(instance_key, None).await,
        CancelInstanceOutcome::Canceled
    ));
    let mut terminated = false;
    for _ in 0..200 {
        if server
            .store
            .process_instance(instance_key)
            .is_some_and(|r| r.state == ProcessInstanceState::Terminated)
        {
            terminated = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        terminated,
        "cancelling transitions the instance to Terminated"
    );

    // Cancelling an already-finished instance is now a not-found.
    assert!(matches!(
        server.cancel_instance_core(instance_key, None).await,
        CancelInstanceOutcome::NotFound(_)
    ));
}

/// #1551: `POST /v2/process-instances/migration` mints a trackable
/// `MIGRATE_PROCESS_INSTANCE` batch over every matched ACTIVE instance,
/// migrates the eligible ones with the request's plan, and records a FAILED
/// item (with the rejection reason) for each ineligible one, settling the
/// batch as `PARTIALLY_COMPLETED`.
#[tokio::test]
async fn migrate_process_instances_batch_operation_migrates_and_records_failures() {
    use apis::batch_operation::{
        GetBatchOperationResponse as GetResp, SearchBatchOperationItemsResponse as ItemsResp,
    };
    use apis::process_instance::MigrateProcessInstancesBatchOperationResponse as Resp;

    let server = ServerImpl::default();
    let build = |id: &str, task: &str, job: &str| {
        ProcessBuilder::new(id)
            .start_event("s")
            .service_task(task, job)
            .end_event("e")
            .connect("s", task)
            .connect(task, "e")
            .build()
            .expect("valid definition")
    };
    let mut target_key = 0u64;
    for (id, task, job) in [
        ("order-v1", "work", "src-work"),
        ("audit-v1", "audit", "audit-work"),
        ("order-v2", "fulfil", "tgt-work"),
    ] {
        let mut names = std::collections::HashMap::new();
        names.insert(id.to_string(), format!("{id}.bpmn"));
        let (deploy, _) = server
            .deploy_resources_locally(
                vec![build(id, task, job)],
                &names,
                Vec::new(),
                &std::collections::HashMap::new(),
                "<default>",
            )
            .await
            .expect("deploy");
        if id == "order-v2" {
            target_key = deploy
                .deployments
                .iter()
                .find_map(|d| match &d.process_definition {
                    types::Nullable::Present(p) => Some(p.process_definition_key.0.clone()),
                    _ => None,
                })
                .expect("target definition")
                .parse()
                .expect("numeric key");
        }
    }

    // Two eligible order-v1 instances, one ineligible audit-v1 instance
    // (its active `audit` element has no mapping instruction).
    let mut eligible = Vec::new();
    let mut ineligible = 0u64;
    for id in ["order-v1", "order-v1", "audit-v1"] {
        let (key, _) = server
            .create_for_stream(Some(id.into()), None, std::collections::BTreeMap::new())
            .await
            .expect("create instance");
        if id == "audit-v1" {
            ineligible = key;
        } else {
            eligible.push(key);
        }
    }
    let all: Vec<u64> = eligible.iter().copied().chain([ineligible]).collect();
    let mut projected = false;
    for _ in 0..200 {
        let matched = server.batch_matched_process_instances(
            &models::ProcessInstanceFilter::new(),
            BatchHierarchyPolicy::HonourFilters,
        );
        if all.iter().all(|k| matched.contains(k)) {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(projected, "all instances project as ACTIVE");

    let req = models::ProcessInstanceMigrationBatchOperationRequest::new(
        models::ProcessInstanceFilter::new(),
        models::ProcessInstanceMigrationBatchOperationPlan::new(
            models::ProcessDefinitionKey(target_key.to_string()),
            vec![models::MigrateProcessInstanceMappingInstruction::new(
                "work".to_string(),
                "fulfil".to_string(),
            )],
        ),
    );
    let created = match server
        .migrate_process_instances_batch_operation_impl(&req)
        .await
        .expect("response")
    {
        Resp::Status200_TheBatchOperationRequestWasCreated(r) => r,
        other => panic!("expected 200 created, got {other:?}"),
    };
    assert_eq!(
        created.batch_operation_type,
        models::BatchOperationTypeEnum::MigrateProcessInstance
    );
    let batch_key = created.batch_operation_key.clone();

    // Poll the batch until it settles.
    let path = models::GetBatchOperationPathParams {
        batch_operation_key: batch_key.clone(),
    };
    let mut got = None;
    for _ in 0..500 {
        let r = match server.get_batch_operation_impl(&path).await.unwrap() {
            GetResp::Status200_TheBatchOperationWasFound(r) => r,
            other => panic!("expected 200 get, got {other:?}"),
        };
        if r.state != models::BatchOperationStateEnum::Active {
            got = Some(r);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let got = got.expect("the batch settles");
    assert_eq!(
        got.state,
        models::BatchOperationStateEnum::PartiallyCompleted
    );
    assert_eq!(got.operations_total_count, 3);
    assert_eq!(got.operations_completed_count, 2);
    assert_eq!(got.operations_failed_count, 1);
    assert!(got.end_date.is_present());

    // Eligible instances were actually migrated onto order-v2. A terminal
    // batch state does not guarantee the migration events have reached the
    // read model (the in-memory journal queues them for the exporter
    // without awaiting projection), so poll for the re-home with a bounded
    // timeout — as the adjacent single-instance migration test does —
    // rather than asserting against a possibly-stale row.
    let mut rehomed = false;
    for _ in 0..200 {
        if eligible.iter().all(|key| {
            server
                .store
                .process_instance(*key)
                .is_some_and(|rec| rec.process_definition_id == "order-v2")
        }) {
            rehomed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        rehomed,
        "eligible instances project onto order-v2 after the batch settles"
    );

    // The ineligible item is FAILED with an error message.
    let items = match server
        .search_batch_operation_items_impl(&None)
        .await
        .unwrap()
    {
        ItemsResp::Status200_TheBatchOperationSearchResult(r) => r.items,
        other => panic!("expected 200 items, got {other:?}"),
    };
    let failed = items
        .iter()
        .find(|i| i.batch_operation_key == batch_key && i.item_key == ineligible.to_string())
        .expect("ineligible item recorded");
    assert_eq!(failed.state, "FAILED");
    assert!(matches!(&failed.error_message, types::Nullable::Present(m) if !m.is_empty()));
}

/// #1551: a malformed `targetProcessDefinitionKey` is rejected up front with
/// `400`, and no batch is minted.
#[tokio::test]
async fn migrate_process_instances_batch_operation_rejects_bad_target_key() {
    use apis::process_instance::MigrateProcessInstancesBatchOperationResponse as Resp;
    let server = ServerImpl::default();
    let req = models::ProcessInstanceMigrationBatchOperationRequest::new(
        models::ProcessInstanceFilter::new(),
        models::ProcessInstanceMigrationBatchOperationPlan::new(
            models::ProcessDefinitionKey("not-a-key".to_string()),
            Vec::new(),
        ),
    );
    assert!(matches!(
        server
            .migrate_process_instances_batch_operation_impl(&req)
            .await
            .unwrap(),
        Resp::Status400_TheProcessInstanceBatchOperationFailed(_)
    ));
    assert!(server.batch_operations.all().is_empty());
}

/// #1551 review (Copilot): the filter schema (spec/process-instances.yaml)
/// deprecates `batchOperationId` in favour of `batchOperationKey` and
/// requires a `400` when BOTH are supplied. The migration endpoint must
/// enforce that up front — minting no batch — rather than fail-closed
/// matching the two unprojected fields into an empty (but registered)
/// batch.
#[tokio::test]
async fn migrate_process_instances_batch_operation_rejects_id_and_key_together() {
    use apis::process_instance::MigrateProcessInstancesBatchOperationResponse as Resp;
    let server = ServerImpl::default();
    let s = |v: &str| models::StringFilterProperty::String(v.to_string());
    let filter = models::ProcessInstanceFilter {
        batch_operation_id: Some(s("2251799813685249")),
        batch_operation_key: Some(s("2251799813685249")),
        ..models::ProcessInstanceFilter::new()
    };
    let req = models::ProcessInstanceMigrationBatchOperationRequest::new(
        filter,
        models::ProcessInstanceMigrationBatchOperationPlan::new(
            models::ProcessDefinitionKey("1".to_string()),
            Vec::new(),
        ),
    );
    match server
        .migrate_process_instances_batch_operation_impl(&req)
        .await
        .unwrap()
    {
        Resp::Status400_TheProcessInstanceBatchOperationFailed(p) => {
            assert_eq!(p.status, 400);
        }
        other => panic!("expected 400 for id+key together, got {other:?}"),
    }
    assert!(
        server.batch_operations.all().is_empty(),
        "no batch operation is registered for a rejected request"
    );
}

/// #1552: `POST /v2/process-instances/modification` mints a trackable
/// `MODIFY_PROCESS_INSTANCE` batch over every matched ACTIVE instance and
/// applies the request's `moveInstructions` to each one (Zeebe
/// `ModifyProcessInstanceBatchOperationExecutor` parity): the matched
/// instances' tokens move from the source to the target element, an
/// instance whose active element is not the source is recorded FAILED with
/// the engine's reason, and the batch settles `PARTIALLY_COMPLETED`.
#[tokio::test]
async fn modify_process_instances_batch_operation_moves_tokens_and_records_failures() {
    use apis::batch_operation::{
        GetBatchOperationResponse as GetResp, SearchBatchOperationItemsResponse as ItemsResp,
    };
    use apis::process_instance::ModifyProcessInstancesBatchOperationResponse as Resp;

    let server = ServerImpl::default();
    // `move-me`: s → a(work-a) → b(work-b) → e. `other`: s → c(work-c) →
    // b(work-b) → e (no `a` element, so a move from `a` matches nothing
    // there — Zeebe records it as a per-item failure).
    let build = |id: &str, task: &str, job: &str| {
        ProcessBuilder::new(id)
            .start_event("s")
            .service_task(task, job)
            .service_task("b", "work-b")
            .end_event("e")
            .connect("s", task)
            .connect(task, "b")
            .connect("b", "e")
            .build()
            .expect("valid definition")
    };
    for (id, task, job) in [("move-me", "a", "work-a"), ("other", "c", "work-c")] {
        let mut names = std::collections::HashMap::new();
        names.insert(id.to_string(), format!("{id}.bpmn"));
        server
            .deploy_resources_locally(
                vec![build(id, task, job)],
                &names,
                Vec::new(),
                &std::collections::HashMap::new(),
                "<default>",
            )
            .await
            .expect("deploy");
    }

    // Two eligible move-me instances (parked on `a`), one other instance
    // (parked on `c`; the move from `a` matches nothing there — Zeebe
    // records it as a per-item failure).
    let mut eligible = Vec::new();
    let mut ineligible = 0u64;
    for id in ["move-me", "move-me", "other"] {
        let (key, _) = server
            .create_for_stream(Some(id.into()), None, std::collections::BTreeMap::new())
            .await
            .expect("create instance");
        if id == "other" {
            ineligible = key;
        } else {
            eligible.push(key);
        }
    }
    let all: Vec<u64> = eligible.iter().copied().chain([ineligible]).collect();
    let mut projected = false;
    for _ in 0..200 {
        let matched = server.batch_matched_process_instances(
            &models::ProcessInstanceFilter::new(),
            BatchHierarchyPolicy::HonourFilters,
        );
        if all.iter().all(|k| matched.contains(k)) {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(projected, "all instances project as ACTIVE");

    let req = models::ProcessInstanceModificationBatchOperationRequest::new(
        models::ProcessInstanceFilter::new(),
        vec![
            models::ProcessInstanceModificationMoveBatchOperationInstruction::new(
                "a".to_string(),
                "b".to_string(),
            ),
        ],
    );
    let created = match server
        .modify_process_instances_batch_operation_impl(&req)
        .await
        .expect("response")
    {
        Resp::Status200_TheBatchOperationRequestWasCreated(r) => r,
        other => panic!("expected 200 created, got {other:?}"),
    };
    assert_eq!(
        created.batch_operation_type,
        models::BatchOperationTypeEnum::ModifyProcessInstance
    );
    let batch_key = created.batch_operation_key.clone();

    // Poll the batch until it settles.
    let path = models::GetBatchOperationPathParams {
        batch_operation_key: batch_key.clone(),
    };
    let mut got = None;
    for _ in 0..500 {
        let r = match server.get_batch_operation_impl(&path).await.unwrap() {
            GetResp::Status200_TheBatchOperationWasFound(r) => r,
            other => panic!("expected 200 get, got {other:?}"),
        };
        if r.state != models::BatchOperationStateEnum::Active {
            got = Some(r);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let got = got.expect("the batch settles");
    assert_eq!(
        got.state,
        models::BatchOperationStateEnum::PartiallyCompleted
    );
    assert_eq!(got.operations_total_count, 3);
    assert_eq!(got.operations_completed_count, 2);
    assert_eq!(got.operations_failed_count, 1);

    // The eligible instances' tokens actually moved from `a` to `b`. A
    // terminal batch state does not guarantee the modification events have
    // reached the read model, so poll for the move with a bounded timeout
    // (as the batch-migration test does).
    let mut moved = false;
    for _ in 0..200 {
        if eligible.iter().all(|key| {
            let elements = server.store.element_instances();
            let active = |element_id: &str| {
                elements.iter().any(|e| {
                    e.instance_key == *key
                        && e.element_id == element_id
                        && e.state == crate::readstore::ElementInstanceState::Active
                })
            };
            !active("a") && active("b")
        }) {
            moved = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        moved,
        "eligible instances project the moved token (a terminated, b active)"
    );

    // The ineligible item is FAILED with an error message.
    let items = match server
        .search_batch_operation_items_impl(&None)
        .await
        .unwrap()
    {
        ItemsResp::Status200_TheBatchOperationSearchResult(r) => r.items,
        other => panic!("expected 200 items, got {other:?}"),
    };
    let failed = items
        .iter()
        .find(|i| i.batch_operation_key == batch_key && i.item_key == ineligible.to_string())
        .expect("ineligible item recorded");
    assert_eq!(failed.state, "FAILED");
    assert!(matches!(&failed.error_message, types::Nullable::Present(m) if !m.is_empty()));
}

/// #1552: an empty `moveInstructions` array is rejected up front with `400`
/// (Zeebe `ERROR_MESSAGE_EMPTY_ATTRIBUTE.formatted("moveInstructions")`),
/// and no batch is minted.
#[tokio::test]
async fn modify_process_instances_batch_operation_rejects_empty_move_instructions() {
    use apis::process_instance::ModifyProcessInstancesBatchOperationResponse as Resp;
    let server = ServerImpl::default();
    let req = models::ProcessInstanceModificationBatchOperationRequest::new(
        models::ProcessInstanceFilter::new(),
        Vec::new(),
    );
    match server
        .modify_process_instances_batch_operation_impl(&req)
        .await
        .unwrap()
    {
        Resp::Status400_TheProcessInstanceBatchOperationFailed(p) => {
            assert_eq!(p.status, 400);
        }
        other => panic!("expected 400 for empty moveInstructions, got {other:?}"),
    }
    assert!(
        server.batch_operations.all().is_empty(),
        "no batch operation is registered for a rejected request"
    );
}

/// #1552: a move instruction with a blank source or target element id is
/// rejected up front with `400` (Zeebe `validateMoveBatchInstructions`),
/// and no batch is minted.
#[tokio::test]
async fn modify_process_instances_batch_operation_rejects_blank_element_ids() {
    use apis::process_instance::ModifyProcessInstancesBatchOperationResponse as Resp;
    let server = ServerImpl::default();
    for (source, target) in [("", "b"), ("a", "")] {
        let req = models::ProcessInstanceModificationBatchOperationRequest::new(
            models::ProcessInstanceFilter::new(),
            vec![
                models::ProcessInstanceModificationMoveBatchOperationInstruction::new(
                    source.to_string(),
                    target.to_string(),
                ),
            ],
        );
        match server
            .modify_process_instances_batch_operation_impl(&req)
            .await
            .unwrap()
        {
            Resp::Status400_TheProcessInstanceBatchOperationFailed(p) => {
                assert_eq!(p.status, 400);
            }
            other => {
                panic!("expected 400 for ({source:?} -> {target:?}), got {other:?}")
            }
        }
    }
    assert!(
        server.batch_operations.all().is_empty(),
        "no batch operation is registered for a rejected request"
    );
}

/// #1552: the filter schema (spec/process-instances.yaml) deprecates
/// `batchOperationId` in favour of `batchOperationKey` and requires a `400`
/// when BOTH are supplied — the modification endpoint enforces the same
/// contract as the migration endpoint, before any batch is minted.
#[tokio::test]
async fn modify_process_instances_batch_operation_rejects_id_and_key_together() {
    use apis::process_instance::ModifyProcessInstancesBatchOperationResponse as Resp;
    let server = ServerImpl::default();
    let s = |v: &str| models::StringFilterProperty::String(v.to_string());
    let filter = models::ProcessInstanceFilter {
        batch_operation_id: Some(s("2251799813685249")),
        batch_operation_key: Some(s("2251799813685249")),
        ..models::ProcessInstanceFilter::new()
    };
    let req = models::ProcessInstanceModificationBatchOperationRequest::new(
        filter,
        vec![
            models::ProcessInstanceModificationMoveBatchOperationInstruction::new(
                "a".to_string(),
                "b".to_string(),
            ),
        ],
    );
    match server
        .modify_process_instances_batch_operation_impl(&req)
        .await
        .unwrap()
    {
        Resp::Status400_TheProcessInstanceBatchOperationFailed(p) => {
            assert_eq!(p.status, 400);
        }
        other => panic!("expected 400 for id+key together, got {other:?}"),
    }
    assert!(
        server.batch_operations.all().is_empty(),
        "no batch operation is registered for a rejected request"
    );
}

/// Exercises [`ServerImpl::migrate_instance_core`] — the surface-independent
/// core the v2 REST API shares — end to end: a service-task instance waiting
/// on a job is migrated onto a second definition, the read model re-homes
/// onto the target (definition id + active element id), and the not-found /
/// re-migrate outcomes are reported rather than swallowed.
#[tokio::test]
async fn migrate_instance_via_shared_core() {
    let server = ServerImpl::default();

    // Source + target: same shape, but the waiting service task carries a
    // different element id (`work` → `fulfil`) and job type, so a successful
    // migration must remap the active element and its job.
    let source = ProcessBuilder::new("order-v1")
        .start_event("s")
        .service_task("work", "src-work")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "e")
        .build()
        .expect("valid source definition");
    let target = ProcessBuilder::new("order-v2")
        .start_event("s2")
        .service_task("fulfil", "tgt-work")
        .end_event("e2")
        .connect("s2", "fulfil")
        .connect("fulfil", "e2")
        .build()
        .expect("valid target definition");

    let mut src_names = std::collections::HashMap::new();
    src_names.insert("order-v1".to_string(), "order-v1.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![source],
            &src_names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy source");

    let mut tgt_names = std::collections::HashMap::new();
    tgt_names.insert("order-v2".to_string(), "order-v2.bpmn".to_string());
    let (deploy, _) = server
        .deploy_resources_locally(
            vec![target],
            &tgt_names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy target");

    // The target's process-definition key comes back on its deployment.
    let target_key: u64 = deploy
        .deployments
        .iter()
        .find_map(|d| match &d.process_definition {
            types::Nullable::Present(p) => Some(p.process_definition_key.0.clone()),
            _ => None,
        })
        .expect("target deployment carries a process definition")
        .parse()
        .expect("numeric process-definition key");

    let (instance_key, _) = server
        .create_for_stream(
            Some("order-v1".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the instance");

    // Wait until the source instance projects as Active on `order-v1`.
    let mut active = false;
    for _ in 0..200 {
        if server
            .store
            .process_instance(instance_key)
            .is_some_and(|r| {
                r.state == ProcessInstanceState::Active && r.process_definition_id == "order-v1"
            })
        {
            active = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(active, "the instance projects as Active on order-v1");

    // A bogus instance key is a not-found, not a silent no-op.
    assert!(matches!(
        server
            .migrate_instance_core(
                999_999_999,
                target_key,
                vec![("work".into(), "fulfil".into())],
            )
            .await,
        MigrateInstanceOutcome::NotFound(_)
    ));

    // Migrate `work` → `fulfil` onto order-v2.
    assert!(matches!(
        server
            .migrate_instance_core(
                instance_key,
                target_key,
                vec![("work".into(), "fulfil".into())],
            )
            .await,
        MigrateInstanceOutcome::Migrated
    ));

    // The read model re-homes onto the target definition and its active
    // element id.
    let mut rehomed = false;
    for _ in 0..200 {
        let on_target = server
            .store
            .process_instance(instance_key)
            .is_some_and(|r| {
                r.process_definition_id == "order-v2"
                    && r.process_definition_key == target_key.to_string()
            });
        let element_remapped = server.store.element_instances().iter().any(|e| {
            e.instance_key == instance_key
                && e.element_id == "fulfil"
                && e.state == crate::readstore::ElementInstanceState::Active
        });
        if on_target && element_remapped {
            rehomed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        rehomed,
        "migration re-homes the instance + its active element onto order-v2"
    );

    // The instance is now on order-v2, whose elements are `s2`/`fulfil`/`e2`.
    // Re-migrating with the stale source id `work` (absent from the current
    // definition) is rejected as an invalid mapping (400), not swallowed.
    assert!(matches!(
        server
            .migrate_instance_core(
                instance_key,
                target_key,
                vec![("work".into(), "fulfil".into())],
            )
            .await,
        MigrateInstanceOutcome::BadRequest(_)
    ));
}

/// Deploys `s → a → b → e` (two service tasks) and starts one instance,
/// waiting until it projects Active with `a` active. Shared setup for the
/// `POST /v2/process-instances/{key}/modification` tests.
async fn modify_fixture(server: &ServerImpl) -> (u64, u64) {
    let def = ProcessBuilder::new("modify-me")
        .start_event("s")
        .service_task("a", "work-a")
        .service_task("b", "work-b")
        .end_event("e")
        .connect("s", "a")
        .connect("a", "b")
        .connect("b", "e")
        .build()
        .expect("valid definition");
    let mut names = std::collections::HashMap::new();
    names.insert("modify-me".to_string(), "modify-me.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![def],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy");
    let (instance_key, _) = server
        .create_for_stream(
            Some("modify-me".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the instance");
    for _ in 0..200 {
        if let Some(a) = server.store.element_instances().iter().find(|e| {
            e.instance_key == instance_key
                && e.element_id == "a"
                && e.state == crate::readstore::ElementInstanceState::Active
        }) {
            return (instance_key, a.element_instance_key);
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the instance never projected an active `a`");
}

async fn modify_via_rest(
    server: &ServerImpl,
    instance_key: &str,
    body: serde_json::Value,
) -> apis::process_instance::ModifyProcessInstanceResponse {
    let body: models::ProcessInstanceModificationInstruction =
        serde_json::from_value(body).expect("well-formed modification body");
    server
        .modify_process_instance_impl(
            &models::ModifyProcessInstancePathParams {
                process_instance_key: instance_key.to_string(),
            },
            &body,
        )
        .await
        .expect("handler never returns the 501 stub")
}

/// Success: activate `b` with a root variable and terminate `a` by key, in
/// one atomic modification — 204, `b` active, `a` terminated, the variable
/// on the root scope.
#[tokio::test]
async fn modify_instance_activates_terminates_and_sets_root_variables() {
    use apis::process_instance::ModifyProcessInstanceResponse as Resp;
    let server = ServerImpl::default();
    let (instance_key, a_key) = modify_fixture(&server).await;

    let resp = modify_via_rest(
        &server,
        &instance_key.to_string(),
        serde_json::json!({
            "activateInstructions": [{
                "elementId": "b",
                "variableInstructions": [{ "variables": { "x": 42 } }]
            }],
            "terminateInstructions": [{ "elementInstanceKey": a_key.to_string() }]
        }),
    )
    .await;
    assert!(
        matches!(resp, Resp::Status204_TheProcessInstanceIsModified),
        "unexpected response: {resp:?}"
    );

    let mut ok = false;
    for _ in 0..200 {
        let rows = server.store.element_instances();
        let b_active = rows.iter().any(|e| {
            e.instance_key == instance_key
                && e.element_id == "b"
                && e.state == crate::readstore::ElementInstanceState::Active
        });
        let a_gone = rows.iter().any(|e| {
            e.element_instance_key == a_key
                && e.state != crate::readstore::ElementInstanceState::Active
        });
        let x_set = server.store.variables().iter().any(|v| {
            v.instance_key == instance_key
                && v.scope_key == instance_key
                && v.name == "x"
                && v.value == "42"
        });
        if b_active && a_gone && x_set {
            ok = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(ok, "b active, a terminated, x=42 on the root scope");
}

/// #1552: a `moveInstructions` request on the single-instance endpoint
/// moves the token — the full REST → engine move path (the instruction was
/// previously rejected `not yet supported`).
#[tokio::test]
async fn modify_instance_moves_a_token_via_rest() {
    use apis::process_instance::ModifyProcessInstanceResponse as Resp;
    let server = ServerImpl::default();
    let (instance_key, _) = modify_fixture(&server).await;

    let resp = modify_via_rest(
        &server,
        &instance_key.to_string(),
        serde_json::json!({
            "moveInstructions": [{
                "sourceElementInstruction": { "sourceType": "byId", "sourceElementId": "a" },
                "targetElementId": "b"
            }]
        }),
    )
    .await;
    assert!(
        matches!(resp, Resp::Status204_TheProcessInstanceIsModified),
        "unexpected response: {resp:?}"
    );

    let mut moved = false;
    for _ in 0..200 {
        let rows = server.store.element_instances();
        let active = |element_id: &str| {
            rows.iter().any(|e| {
                e.instance_key == instance_key
                    && e.element_id == element_id
                    && e.state == crate::readstore::ElementInstanceState::Active
            })
        };
        if !active("a") && active("b") {
            moved = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(moved, "the token moved from a to b");
}

/// 400: an unknown element id (activate target or move target) is
/// INVALID_ARGUMENT carrying the engine's message; a malformed
/// element-instance key is 400 too.
#[tokio::test]
async fn modify_instance_invalid_instruction_is_400() {
    use apis::process_instance::ModifyProcessInstanceResponse as Resp;
    let server = ServerImpl::default();
    let (instance_key, _) = modify_fixture(&server).await;
    let key = instance_key.to_string();

    let resp = modify_via_rest(
        &server,
        &key,
        serde_json::json!({ "activateInstructions": [{ "elementId": "nope" }] }),
    )
    .await;
    assert!(
        matches!(&resp, Resp::Status400_TheProvidedDataIsNotValid(p) if p.status == 400),
        "unknown element: {resp:?}"
    );

    // Move instructions are acted on (#1552): a move to an UNKNOWN target
    // element is a 400 (the engine's ElementNotFound), never silently
    // ignored.
    let resp = modify_via_rest(
        &server,
        &key,
        serde_json::json!({
            "moveInstructions": [{
                "sourceElementInstruction": { "sourceType": "byId", "sourceElementId": "a" },
                "targetElementId": "nope"
            }]
        }),
    )
    .await;
    assert!(
        matches!(&resp, Resp::Status400_TheProvidedDataIsNotValid(p) if p.status == 400),
        "unknown move target: {resp:?}"
    );

    let resp = modify_via_rest(
        &server,
        &key,
        serde_json::json!({ "terminateInstructions": [{ "elementInstanceKey": "abc" }] }),
    )
    .await;
    assert!(
        matches!(resp, Resp::Status400_TheProvidedDataIsNotValid(_)),
        "malformed key: {resp:?}"
    );
}

/// 404: an unknown process-instance key.
#[tokio::test]
async fn modify_unknown_instance_is_404() {
    use apis::process_instance::ModifyProcessInstanceResponse as Resp;
    let server = ServerImpl::default();
    let resp = modify_via_rest(
        &server,
        "999999999",
        serde_json::json!({ "activateInstructions": [{ "elementId": "b" }] }),
    )
    .await;
    assert!(
        matches!(resp, Resp::Status404_TheProcessInstanceIsNotFound(_)),
        "unexpected response: {resp:?}"
    );
}

/// 409: a suspended instance is not active (Zeebe INVALID_STATE).
#[tokio::test]
async fn modify_suspended_instance_is_409() {
    use apis::process_instance::ModifyProcessInstanceResponse as Resp;
    let server = ServerImpl::default();
    let (instance_key, _) = modify_fixture(&server).await;
    assert!(matches!(
        server.suspend_instance_core(instance_key, None).await,
        TransitionInstanceOutcome::Ok
    ));
    let resp = modify_via_rest(
        &server,
        &instance_key.to_string(),
        serde_json::json!({ "activateInstructions": [{ "elementId": "b" }] }),
    )
    .await;
    assert!(
        matches!(
            resp,
            Resp::Status409_TheProcessInstanceIsNotInAStateThatAllowsModification(_)
        ),
        "unexpected response: {resp:?}"
    );
}

/// The REST → engine mapper carries the full request shape: ancestor key
/// (`-1` = none), variable instructions verbatim and in request order
/// (root-scope aliases — absent/empty `scopeId` or the process id — stay
/// in `variable_instructions` for the engine to resolve), terminate by id,
/// and move instructions.
/// An omitted ancestor scope and an explicit `direct`/`-1` are the
/// spec's default find-or-create resolution (`Direct(0)`); only an
/// explicit `inferred` instruction maps to source-hierarchy inference.
#[test]
fn modify_move_default_ancestor_scope_is_direct_not_inferred() {
    use nanobpmn_engine_core::AncestorScopeInstruction;
    let body: models::ProcessInstanceModificationInstruction =
            serde_json::from_value(serde_json::json!({
                "moveInstructions": [
                    {
                        "sourceElementInstruction": { "sourceType": "byId", "sourceElementId": "a" },
                        "targetElementId": "b"
                    },
                    {
                        "sourceElementInstruction": { "sourceType": "byId", "sourceElementId": "c" },
                        "targetElementId": "b",
                        "ancestorScopeInstruction": { "ancestorScopeType": "direct", "ancestorElementInstanceKey": "-1" }
                    },
                    {
                        "sourceElementInstruction": { "sourceType": "byId", "sourceElementId": "d" },
                        "targetElementId": "b",
                        "ancestorScopeInstruction": { "ancestorScopeType": "inferred" }
                    }
                ]
            }))
            .expect("well-formed body");
    let i = modify_instructions_from_rest(&body).expect("maps");
    let scopes: Vec<_> = i
        .move_instructions
        .iter()
        .map(|m| m.ancestor_scope.clone())
        .collect();
    assert_eq!(
        scopes,
        vec![
            AncestorScopeInstruction::Direct(0),
            AncestorScopeInstruction::Direct(0),
            AncestorScopeInstruction::Inferred,
        ]
    );
}

#[test]
fn modify_instructions_map_full_request_shape() {
    use nanobpmn_engine_core::{AncestorScopeInstruction, MoveSource};
    let body: models::ProcessInstanceModificationInstruction =
            serde_json::from_value(serde_json::json!({
                "activateInstructions": [
                    { "elementId": "a", "ancestorElementInstanceKey": "-1" },
                    {
                        "elementId": "b",
                        "ancestorElementInstanceKey": "7",
                        "variableInstructions": [
                            { "variables": { "r": 1 }, "scopeId": "" },
                            { "variables": { "s": 2 }, "scopeId": "sub" }
                        ]
                    }
                ],
                "terminateInstructions": [
                    { "elementInstanceKey": "11" },
                    { "elementId": "c" }
                ],
                "moveInstructions": [
                    {
                        "sourceElementInstruction": { "sourceType": "byKey", "sourceElementInstanceKey": "13" },
                        "targetElementId": "d",
                        "ancestorScopeInstruction": { "ancestorScopeType": "sourceParent" }
                    },
                    {
                        "sourceElementInstruction": { "sourceType": "byId", "sourceElementId": "a" },
                        "targetElementId": "d",
                        "ancestorScopeInstruction": { "ancestorScopeType": "direct", "ancestorElementInstanceKey": "5" },
                        "variableInstructions": [{ "variables": { "m": 3 } }]
                    }
                ]
            }))
            .expect("well-formed body");
    let i = modify_instructions_from_rest(&body).expect("maps");

    assert_eq!(i.activate_instructions.len(), 2);
    assert_eq!(
        i.activate_instructions[0].ancestor_element_instance_key,
        None
    );
    let b = &i.activate_instructions[1];
    assert_eq!(b.ancestor_element_instance_key, Some(7));
    assert!(
        b.variables.is_empty(),
        "root-scope instructions are not merged into `variables`"
    );
    // Every variable instruction is passed through in request order; the
    // empty `scopeId` normalises to `None` (process root).
    assert_eq!(b.variable_instructions.len(), 2);
    assert_eq!(b.variable_instructions[0].scope_id, None);
    assert!(b.variable_instructions[0].variables.contains_key("r"));
    assert_eq!(b.variable_instructions[1].scope_id.as_deref(), Some("sub"));
    assert!(b.variable_instructions[1].variables.contains_key("s"));
    assert_eq!(i.terminate_instructions, vec![11]);
    assert_eq!(i.terminate_element_ids, vec!["c".to_string()]);
    assert_eq!(i.move_instructions.len(), 2);
    assert_eq!(i.move_instructions[0].source, MoveSource::ByKey(13));
    assert_eq!(
        i.move_instructions[0].ancestor_scope,
        AncestorScopeInstruction::SourceParent
    );
    assert_eq!(i.move_instructions[1].source, MoveSource::ById("a".into()));
    assert_eq!(
        i.move_instructions[1].ancestor_scope,
        AncestorScopeInstruction::Direct(5)
    );
    assert_eq!(i.move_instructions[1].variable_instructions.len(), 1);
    assert_eq!(
        i.move_instructions[1].variable_instructions[0].scope_id,
        None
    );
}

/// Mixed root-scope aliases keep their request order through the mapper
/// (the engine applies them in order, last write wins): an explicit
/// `scopeId` naming the process followed by an unscoped instruction of the
/// same variable must stay in that exact order.
#[test]
fn modify_instructions_preserve_mixed_root_scope_alias_order() {
    let body: models::ProcessInstanceModificationInstruction =
        serde_json::from_value(serde_json::json!({
            "activateInstructions": [
                {
                    "elementId": "b",
                    "variableInstructions": [
                        { "variables": { "x": 1 }, "scopeId": "order-process" },
                        { "variables": { "x": 2 } }
                    ]
                }
            ]
        }))
        .expect("well-formed body");
    let i = modify_instructions_from_rest(&body).expect("maps");

    let vis = &i.activate_instructions[0].variable_instructions;
    assert_eq!(vis.len(), 2, "no merging, no reordering");
    assert_eq!(vis[0].scope_id.as_deref(), Some("order-process"));
    assert_eq!(
        vis[0].variables.get("x"),
        Some(&nanobpmn_engine_core::Value::Int(1))
    );
    assert_eq!(vis[1].scope_id, None);
    assert_eq!(
        vis[1].variables.get("x"),
        Some(&nanobpmn_engine_core::Value::Int(2))
    );
}

#[tokio::test]
async fn dmn_deployment_is_queryable_via_definition_and_requirements_endpoints() {
    // Deploying a `.dmn` projects one decision-requirements graph and one
    // decision definition into the read model, both queryable by key + search,
    // and the raw DMN XML round-trips through the two `*Xml` endpoints.
    use apis::decision_definition::GetDecisionDefinitionResponse as DefGet;
    use apis::decision_definition::GetDecisionDefinitionXmlResponse as DefXml;
    use apis::decision_definition::SearchDecisionDefinitionsResponse as DefSearch;
    use apis::decision_requirements::GetDecisionRequirementsResponse as ReqGet;
    use apis::decision_requirements::GetDecisionRequirementsXmlResponse as ReqXml;
    use apis::decision_requirements::SearchDecisionRequirementsResponse as ReqSearch;
    let server = ServerImpl::default();

    let dmn_xml = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greeting-drg" name="Greeting DRG">
          <decision id="greeting" name="Greeting">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>"##;
    let drg = nanobpmn_engine_core::dmn::parse_dmn(dmn_xml).expect("valid DMN");
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert(drg.id.clone(), "greeting.dmn".to_string());
    server
        .deploy_resources_locally(
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![drg],
            &drg_names,
            "<default>",
        )
        .await
        .expect("DMN-only deploy succeeds");

    // Poll the definition search until the async exporter projects the row.
    let mut def = None;
    for _ in 0..200 {
        let resp = server
            .search_decision_definitions_impl(&None)
            .await
            .expect("search returns a response");
        let DefSearch::Status200_TheDecisionDefinitionSearchResult(result) = resp else {
            panic!("expected a 200 definition search result");
        };
        if let Some(item) = result.items.into_iter().next() {
            def = Some(item);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let def = def.expect("the decision definition is projected");
    assert_eq!(def.decision_definition_id, "greeting");
    assert_eq!(def.name, "Greeting");
    assert_eq!(def.decision_requirements_id, "greeting-drg");
    assert_eq!(def.decision_requirements_name, "Greeting DRG");
    assert_eq!(def.version, 1);
    assert_eq!(def.decision_requirements_version, 1);
    let def_key = def.decision_definition_key.0.clone();
    let req_key = def.decision_requirements_key.0.clone();

    // Get the definition by key.
    let resp = server
        .get_decision_definition_impl(&models::GetDecisionDefinitionPathParams {
            decision_definition_key: def_key.clone(),
        })
        .await
        .expect("get returns a response");
    let DefGet::Status200_TheDecisionDefinitionIsSuccessfullyReturned(got) = resp else {
        panic!("expected a 200 definition get");
    };
    assert_eq!(got.decision_definition_id, "greeting");

    // The definition XML endpoint returns the raw DRG XML.
    let resp = server
        .get_decision_definition_xml_impl(&models::GetDecisionDefinitionXmlPathParams {
            decision_definition_key: def_key.clone(),
        })
        .await
        .expect("xml returns a response");
    let DefXml::Status200_TheXMLOfTheDecisionDefinitionIsSuccessfullyReturned(xml) = resp else {
        panic!("expected a 200 definition xml");
    };
    assert_eq!(xml, dmn_xml, "the raw DMN XML round-trips");

    // The requirements graph is queryable too.
    let resp = server
        .get_decision_requirements_impl(&models::GetDecisionRequirementsPathParams {
            decision_requirements_key: req_key.clone(),
        })
        .await
        .expect("get returns a response");
    let ReqGet::Status200_TheDecisionRequirementsIsSuccessfullyReturned(req) = resp else {
        panic!("expected a 200 requirements get");
    };
    assert_eq!(req.decision_requirements_id, "greeting-drg");
    assert_eq!(req.decision_requirements_name, "Greeting DRG");
    assert_eq!(req.resource_name, "greeting-drg.dmn");
    assert_eq!(req.version, 1);

    let resp = server
        .search_decision_requirements_impl(&None)
        .await
        .expect("search returns a response");
    let ReqSearch::Status200_TheDecisionRequirementsSearchResult(result) = resp else {
        panic!("expected a 200 requirements search");
    };
    assert_eq!(result.items.len(), 1);
    assert_eq!(result.items[0].decision_requirements_id, "greeting-drg");

    let resp = server
        .get_decision_requirements_xml_impl(&models::GetDecisionRequirementsXmlPathParams {
            decision_requirements_key: req_key.clone(),
        })
        .await
        .expect("xml returns a response");
    let ReqXml::Status200_TheXMLOfTheDecisionRequirementsIsSuccessfullyReturned(xml) = resp else {
        panic!("expected a 200 requirements xml");
    };
    assert_eq!(xml, dmn_xml, "the raw DMN XML round-trips");

    // Unknown/invalid keys are 404s on every endpoint.
    assert!(matches!(
        server
            .get_decision_definition_impl(&models::GetDecisionDefinitionPathParams {
                decision_definition_key: "999999".to_string(),
            })
            .await
            .unwrap(),
        DefGet::Status404_TheDecisionDefinitionWithTheGivenKeyWasNotFound(_)
    ));
    assert!(matches!(
        server
            .get_decision_requirements_xml_impl(&models::GetDecisionRequirementsXmlPathParams {
                decision_requirements_key: "not-a-key".to_string(),
            })
            .await
            .unwrap(),
        ReqXml::Status404_TheDecisionRequirementsWithTheGivenKeyWasNotFound(_)
    ));
}

#[tokio::test]
async fn a_generic_resource_versions_by_filename_and_is_retrievable() {
    // Deploying a non-BPMN/DMN/form file (e.g. a Markdown agent prompt) is a
    // generic resource: its `resourceId` is its filename, redeploying identical
    // bytes is a no-op, changed bytes bump the version, and it is retrievable
    // by key + `resourceId` search and its content served verbatim.
    use apis::resource::GetResourceContentBinaryResponse as ContentGet;
    use apis::resource::GetResourceContentResponse as RpaGet;
    use apis::resource::GetResourceResponse as ResGet;
    use apis::resource::SearchResourcesResponse as ResSearch;
    let server = ServerImpl::default();

    let deploy = |content: &'static str| {
        let server = &server;
        async move {
            server
                .deploy_resources_locally_with_forms(
                    Vec::new(),
                    &std::collections::HashMap::new(),
                    Vec::new(),
                    &std::collections::HashMap::new(),
                    Vec::new(),
                    vec![nanobpmn_engine_core::GenericResource {
                        resource_id: "agent-prompt.md".to_string(),
                        resource_name: "agent-prompt.md".to_string(),
                        content: content.to_string(),
                        version_tag: None,
                    }],
                    "<default>",
                )
                .await
                .expect("generic-resource deploy succeeds")
        }
    };

    // First deploy → version 1 with a resource key on the `resource` slot.
    let (result, _) = deploy("# v1\nDo the thing.").await;
    let res = result
        .deployments
        .iter()
        .find_map(|d| match &d.resource {
            types::Nullable::Present(r) => Some(r.clone()),
            _ => None,
        })
        .expect("the deployment carries a generic resource");
    assert_eq!(res.resource_id, "agent-prompt.md");
    assert_eq!(res.resource_name, "agent-prompt.md");
    assert_eq!(res.version, 1);
    let key_v1 = res.resource_key.0.clone();

    // Redeploying byte-identical content is idempotent: same key, no bump.
    let (result, _) = deploy("# v1\nDo the thing.").await;
    let res = result
        .deployments
        .iter()
        .find_map(|d| match &d.resource {
            types::Nullable::Present(r) => Some(r.clone()),
            _ => None,
        })
        .expect("idempotent redeploy still reports the resource");
    assert_eq!(
        res.version, 1,
        "identical content does not bump the version"
    );
    assert_eq!(
        res.resource_key.0, key_v1,
        "identical content reuses the key"
    );

    // Changed content under the same filename bumps to version 2.
    let (result, _) = deploy("# v2\nDo the thing differently.").await;
    let res = result
        .deployments
        .iter()
        .find_map(|d| match &d.resource {
            types::Nullable::Present(r) => Some(r.clone()),
            _ => None,
        })
        .expect("changed redeploy reports the resource");
    assert_eq!(res.version, 2, "changed content bumps the version");
    let key_v2 = res.resource_key.0.clone();
    assert_ne!(key_v2, key_v1, "a new version mints a new key");

    // Poll search until the async exporter projects both versions.
    let mut latest = None;
    for _ in 0..200 {
        let resp = server
            .search_resources_impl(&Some(models::ResourceSearchQuery {
                page: None,
                sort: Some(vec![models::ResourceSearchQuerySortRequest {
                    field: "version".to_string(),
                    order: Some(models::SortOrderEnum::Desc),
                }]),
                filter: Some(models::ResourceFilter {
                    resource_id: Some(models::StringFilterProperty::String(
                        "agent-prompt.md".to_string(),
                    )),
                    ..models::ResourceFilter::new()
                }),
            }))
            .await
            .expect("search returns a response");
        let ResSearch::Status200_TheResourceSearchResult(result) = resp else {
            panic!("expected a 200 resource search result");
        };
        if result.items.len() >= 2 {
            latest = Some(result.items);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let items = latest.expect("both resource versions are projected");
    assert_eq!(items[0].version, 2, "search sorts latest version first");
    assert_eq!(items[0].resource_id, "agent-prompt.md");

    // The `versionTag` sort field (per the OpenAPI enum) is honored rather than
    // silently falling through to the default ordering: with both versions
    // carrying a null tag it sorts as equal and the resource_key tiebreak keeps
    // the result stable, but the request is accepted and returns both rows.
    let resp = server
        .search_resources_impl(&Some(models::ResourceSearchQuery {
            page: None,
            sort: Some(vec![models::ResourceSearchQuerySortRequest {
                field: "versionTag".to_string(),
                order: Some(models::SortOrderEnum::Asc),
            }]),
            filter: Some(models::ResourceFilter {
                resource_id: Some(models::StringFilterProperty::String(
                    "agent-prompt.md".to_string(),
                )),
                ..models::ResourceFilter::new()
            }),
        }))
        .await
        .expect("versionTag-sorted search returns a response");
    let ResSearch::Status200_TheResourceSearchResult(tagged) = resp else {
        panic!("expected a 200 resource search result for versionTag sort");
    };
    assert_eq!(
        tagged.items.len(),
        2,
        "versionTag sort returns both projected versions"
    );

    // Get the latest version by key returns the v2 metadata.
    let resp = server
        .get_resource_impl(&models::GetResourcePathParams {
            resource_key: key_v2.clone(),
        })
        .await
        .expect("get returns a response");
    let ResGet::Status200_TheResourceIsSuccessfullyReturned(got) = resp else {
        panic!("expected a 200 resource get");
    };
    assert_eq!(got.version, 2);
    assert_eq!(got.resource_id, "agent-prompt.md");

    // The binary content endpoint serves the exact bytes of that version.
    let resp = server
        .get_resource_content_binary_impl(&models::GetResourceContentBinaryPathParams {
            resource_key: key_v2.clone(),
        })
        .await
        .expect("content returns a response");
    let ContentGet::Status200_TheResourceContentIsSuccessfullyReturned(bytes) = resp else {
        panic!("expected a 200 resource content");
    };
    assert_eq!(bytes.0, b"# v2\nDo the thing differently.".to_vec());

    // The RPA (JSON) content endpoint rejects a generic resource with 406.
    let resp = server
        .get_resource_content_impl(&models::GetResourceContentPathParams {
            resource_key: key_v2.clone(),
        })
        .await
        .expect("content returns a response");
    assert!(matches!(
        resp,
        RpaGet::Status406_TheResourceExistsButIsNotAnRPAResource(_)
    ));

    // Unknown / invalid keys are 404s.
    assert!(matches!(
        server
            .get_resource_impl(&models::GetResourcePathParams {
                resource_key: "999999".to_string(),
            })
            .await
            .unwrap(),
        ResGet::Status404_AResourceWithTheGivenKeyWasNotFound(_)
    ));
    assert!(matches!(
        server
            .get_resource_impl(&models::GetResourcePathParams {
                resource_key: "not-a-key".to_string(),
            })
            .await
            .unwrap(),
        ResGet::Status404_AResourceWithTheGivenKeyWasNotFound(_)
    ));
}

#[tokio::test]
async fn a_deployed_form_is_retrievable_via_get_form_by_key() {
    // Deploying a `.form` stores the raw form-js schema; the deploy result
    // carries the minted form metadata, and GetFormByKey serves the schema.
    use apis::form::GetFormByKeyResponse as FormGet;
    let server = ServerImpl::default();

    let schema = r#"{"id":"greeting-form","type":"default","schemaVersion":16,"components":[{"label":"Who","type":"textfield","key":"who"}]}"#;
    let form = nanobpmn_engine_core::FormResource {
        id: "greeting-form".to_string(),
        resource_name: "greeting.form".to_string(),
        schema: schema.to_string(),
        version_tag: None,
    };
    let (result, _events) = server
        .deploy_resources_locally_with_forms(
            Vec::new(),
            &std::collections::HashMap::new(),
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![form],
            Vec::new(),
            "<default>",
        )
        .await
        .expect("form-only deploy succeeds");

    // The deploy result carries exactly one form metadata entry.
    let form_meta = result
        .deployments
        .iter()
        .find_map(|d| match &d.form {
            nanobpm_gateway_rest::types::Nullable::Present(f) => Some(f.clone()),
            nanobpm_gateway_rest::types::Nullable::Null => None,
        })
        .expect("the deploy result includes the form metadata");
    assert_eq!(form_meta.form_id, "greeting-form");
    assert_eq!(form_meta.version, 1);
    assert_eq!(form_meta.resource_name, "greeting.form");
    let form_key = form_meta.form_key.0.clone();

    // GetFormByKey returns the stored schema verbatim (poll: the read model
    // is projected asynchronously by the exporter).
    let mut got = None;
    for _ in 0..200 {
        let resp = server
            .get_form_by_key_impl(&models::GetFormByKeyPathParams {
                form_key: form_key.clone(),
            })
            .await
            .expect("get returns a response");
        if let FormGet::Status200_TheFormIsSuccessfullyReturned(f) = resp {
            got = Some(f);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let got = got.expect("the form is projected and retrievable by key");
    assert_eq!(got.form_id, "greeting-form");
    assert_eq!(got.version, 1);
    assert_eq!(got.schema, schema, "the raw form-js JSON round-trips");

    // Redeploying a CHANGED schema mints a new key at version 2. Both the old
    // and the new key must remain retrievable (each version keyed by its own
    // form_key), so an in-flight instance still resolving the old key is safe.
    let schema_v2 = r#"{"id":"greeting-form","type":"default","schemaVersion":16,"components":[{"label":"Name","type":"textfield","key":"name"}]}"#;
    let (result_v2, _events) = server
        .deploy_resources_locally_with_forms(
            Vec::new(),
            &std::collections::HashMap::new(),
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![nanobpmn_engine_core::FormResource {
                id: "greeting-form".to_string(),
                resource_name: "greeting.form".to_string(),
                schema: schema_v2.to_string(),
                version_tag: None,
            }],
            Vec::new(),
            "<default>",
        )
        .await
        .expect("form redeploy succeeds");
    let form_meta_v2 = result_v2
        .deployments
        .iter()
        .find_map(|d| match &d.form {
            nanobpm_gateway_rest::types::Nullable::Present(f) => Some(f.clone()),
            nanobpm_gateway_rest::types::Nullable::Null => None,
        })
        .expect("the redeploy result includes the form metadata");
    assert_eq!(
        form_meta_v2.version, 2,
        "a changed schema bumps the version"
    );
    let form_key_v2 = form_meta_v2.form_key.0.clone();
    assert_ne!(form_key_v2, form_key, "a new form key is minted");

    // The new key resolves to version 2 (poll for its projection).
    let mut got_v2 = None;
    for _ in 0..200 {
        let resp = server
            .get_form_by_key_impl(&models::GetFormByKeyPathParams {
                form_key: form_key_v2.clone(),
            })
            .await
            .expect("get returns a response");
        if let FormGet::Status200_TheFormIsSuccessfullyReturned(f) = resp {
            got_v2 = Some(f);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let got_v2 = got_v2.expect("the redeployed form version is retrievable");
    assert_eq!(got_v2.version, 2);
    assert_eq!(got_v2.schema, schema_v2);

    // The ORIGINAL key still resolves to version 1 (not overwritten).
    let resp = server
        .get_form_by_key_impl(&models::GetFormByKeyPathParams {
            form_key: form_key.clone(),
        })
        .await
        .expect("get returns a response");
    let FormGet::Status200_TheFormIsSuccessfullyReturned(still_v1) = resp else {
        panic!("the original form key must remain retrievable after a redeploy");
    };
    assert_eq!(still_v1.version, 1);
    assert_eq!(still_v1.schema, schema);

    // Unknown and malformed keys are 404s.
    assert!(matches!(
        server
            .get_form_by_key_impl(&models::GetFormByKeyPathParams {
                form_key: "999999".to_string(),
            })
            .await
            .unwrap(),
        FormGet::Status404_TheFormWithTheGivenKeyWasNotFound(_)
    ));
    assert!(matches!(
        server
            .get_form_by_key_impl(&models::GetFormByKeyPathParams {
                form_key: "not-a-key".to_string(),
            })
            .await
            .unwrap(),
        FormGet::Status404_TheFormWithTheGivenKeyWasNotFound(_)
    ));
}

#[tokio::test]
async fn a_mixed_deployment_stamps_one_deployment_key_on_every_resource() {
    // #1193 review: one HTTP deployment (process + form + generic resource)
    // must be ONE engine deployment. The mixed path used to issue a
    // command per kind, each minting its own deployment key, so a
    // co-deployed `bindingType: deployment` form incidented and a
    // co-deployed linked resource vanished from the worker header.
    let server = ServerImpl::default();
    let bpmn = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="bundle" isExecutable="true">
              <bpmn:startEvent id="s" />
              <bpmn:userTask id="review">
                <bpmn:extensionElements>
                  <zeebe:userTask />
                  <zeebe:formDefinition formId="bundle-form" bindingType="deployment" />
                </bpmn:extensionElements>
              </bpmn:userTask>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="review" />
              <bpmn:sequenceFlow id="b" sourceRef="review" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;
    let proc = parse_bpmn(bpmn).expect("valid BPMN").remove(0);
    let mut proc_names = std::collections::HashMap::new();
    proc_names.insert("bundle".to_string(), "bundle.bpmn".to_string());
    let (_result, events) = server
        .deploy_resources_locally_with_forms(
            vec![proc],
            &proc_names,
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![nanobpmn_engine_core::FormResource {
                id: "bundle-form".to_string(),
                resource_name: "bundle-form.form".to_string(),
                schema: r#"{"id":"bundle-form","components":[]}"#.to_string(),
                version_tag: None,
            }],
            vec![nanobpmn_engine_core::GenericResource {
                resource_id: "policy.md".to_string(),
                resource_name: "policy.md".to_string(),
                content: "# policy".to_string(),
                version_tag: None,
            }],
            "<default>",
        )
        .await
        .expect("mixed deploy succeeds");
    let keys: std::collections::BTreeSet<u64> = events
        .iter()
        .filter_map(|e| match e {
            Event::DeploymentCreated { deployment_key }
            | Event::ProcessDeployed { deployment_key, .. }
            | Event::FormDeployed { deployment_key, .. }
            | Event::GenericResourceDeployed { deployment_key, .. } => Some(*deployment_key),
            _ => None,
        })
        .collect();
    assert_eq!(
        keys.len(),
        1,
        "every co-deployed resource shares one deployment key: {events:?}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, Event::DeploymentCreated { .. }))
            .count(),
        1,
        "one deployment, one DeploymentCreated"
    );
}

#[tokio::test]
async fn a_user_task_form_definition_surfaces_form_key_and_external_reference_in_v2_search() {
    // End-to-end form linkage (issue #795): a `userTask` declaring a
    // `<zeebe:formDefinition formId="…"/>` must resolve that id to the
    // deployed form's numeric key at task creation and surface it as the v2
    // search `formKey`; an `externalReference` surfaces verbatim as
    // `externalFormReference`. Downstream `GetFormByKey` then serves the
    // schema.
    use apis::user_task::SearchUserTasksResponse as Search;
    let server = ServerImpl::default();

    let schema = r#"{"id":"feature-escalation","type":"default","schemaVersion":16,"components":[{"label":"Why","type":"textfield","key":"why"}]}"#;
    let form = nanobpmn_engine_core::FormResource {
        id: "feature-escalation".to_string(),
        resource_name: "feature-escalation.form".to_string(),
        schema: schema.to_string(),
        version_tag: None,
    };

    // A process with two user tasks: one bound to the embedded form by id,
    // one carrying an external form reference. Parsed from XML so the whole
    // formDefinition parse → resolve → project pipeline is exercised.
    let bpmn = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="feature" isExecutable="true">
              <bpmn:startEvent id="s" />
              <bpmn:userTask id="escalation">
                <bpmn:extensionElements>
                  <zeebe:formDefinition formId="feature-escalation" />
                </bpmn:extensionElements>
              </bpmn:userTask>
              <bpmn:userTask id="external">
                <bpmn:extensionElements>
                  <zeebe:formDefinition externalReference="https://forms.example/x" />
                </bpmn:extensionElements>
              </bpmn:userTask>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="escalation" />
              <bpmn:sequenceFlow id="b" sourceRef="escalation" targetRef="external" />
              <bpmn:sequenceFlow id="c" sourceRef="external" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;
    let proc = parse_bpmn(bpmn).expect("valid BPMN").remove(0);
    let mut proc_names = std::collections::HashMap::new();
    proc_names.insert("feature".to_string(), "feature.bpmn".to_string());

    // Deploy the form and the process together, so the form is available for
    // resolution when the user task is created.
    let (result, _events) = server
        .deploy_resources_locally_with_forms(
            vec![proc],
            &proc_names,
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![form],
            Vec::new(),
            "<default>",
        )
        .await
        .expect("process + form deploy succeeds");

    // The deployed form's numeric key, read back from the deploy result.
    let expected_form_key = result
        .deployments
        .iter()
        .find_map(|d| match &d.form {
            types::Nullable::Present(f) => Some(f.form_key.0.clone()),
            types::Nullable::Null => None,
        })
        .expect("the deploy result includes the form metadata");

    // Create an instance; it parks on the first user task (escalation).
    let (_instance_key, _completed) = server
        .create_for_stream(
            Some("feature".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the feature instance");

    // Poll the v2 user-task search until the async exporter projects the
    // escalation task, then assert its formKey resolves to the deployed form.
    let mut escalation = None;
    for _ in 0..200 {
        let resp = server
            .search_user_tasks_impl(&None)
            .await
            .expect("search returns a response");
        if let Search::Status200_TheUserTaskSearchResult(page) = resp
            && let Some(item) = page.items.iter().find(|t| t.element_id == "escalation")
        {
            escalation = Some(item.clone());
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let escalation = escalation.expect("the escalation task is projected");
    match &escalation.form_key {
        types::Nullable::Present(k) => {
            assert_eq!(
                k.0, expected_form_key,
                "formKey resolves to the deployed form"
            )
        }
        types::Nullable::Null => panic!("the escalation task must carry a resolved formKey"),
    }
    assert!(
        matches!(escalation.external_form_reference, types::Nullable::Null),
        "the embedded-form task carries no external reference"
    );

    // GetFormByKey serves the resolved form's schema.
    use apis::form::GetFormByKeyResponse as FormGet;
    let form_resp = server
        .get_form_by_key_impl(&models::GetFormByKeyPathParams {
            form_key: expected_form_key.clone(),
        })
        .await
        .expect("get form by the resolved key");
    assert!(
        matches!(
            form_resp,
            FormGet::Status200_TheFormIsSuccessfullyReturned(_)
        ),
        "the resolved formKey is retrievable via GetFormByKey"
    );

    // Complete the escalation task so the instance advances to the external
    // form task, then assert its externalFormReference surfaces (no formKey).
    let escalation_key: u64 = escalation.user_task_key.0.parse().expect("numeric key");
    let complete_resp = server
        .complete_user_task_impl(
            &models::CompleteUserTaskPathParams {
                user_task_key: escalation_key.to_string(),
            },
            &None,
        )
        .await
        .expect("complete the escalation task");
    assert!(
            matches!(
                complete_resp,
                apis::user_task::CompleteUserTaskResponse::Status204_TheUserTaskWasCompletedSuccessfully
            ),
            "completing the escalation task succeeds"
        );

    let mut external = None;
    for _ in 0..200 {
        let resp = server
            .search_user_tasks_impl(&None)
            .await
            .expect("search returns a response");
        if let Search::Status200_TheUserTaskSearchResult(page) = resp
            && let Some(item) = page.items.iter().find(|t| t.element_id == "external")
        {
            external = Some(item.clone());
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let external = external.expect("the external task is projected");
    match &external.external_form_reference {
        types::Nullable::Present(r) => {
            assert_eq!(
                r, "https://forms.example/x",
                "externalFormReference surfaces verbatim"
            )
        }
        types::Nullable::Null => {
            panic!("the external task must carry an externalFormReference")
        }
    }
    assert!(
        matches!(external.form_key, types::Nullable::Null),
        "an external-form task carries no numeric formKey"
    );
}

#[tokio::test]
async fn user_task_and_start_forms_are_retrievable_via_the_form_endpoints() {
    use apis::process_definition::GetStartProcessFormResponse as StartForm;
    use apis::user_task::GetUserTaskFormResponse as UtForm;
    let server = ServerImpl::default();

    // A process whose start event and user task each declare a form, plus a
    // second process with no start form.
    let xml = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="forms-proc">
              <bpmn:startEvent id="s">
                <bpmn:extensionElements>
                  <zeebe:formDefinition formId="start-form" />
                </bpmn:extensionElements>
              </bpmn:startEvent>
              <bpmn:userTask id="review">
                <bpmn:extensionElements>
                  <zeebe:userTask />
                  <zeebe:formDefinition formId="review-form" />
                </bpmn:extensionElements>
              </bpmn:userTask>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="review" />
              <bpmn:sequenceFlow id="b" sourceRef="review" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;
    let noform_xml = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="noform-proc">
              <bpmn:startEvent id="s" />
              <bpmn:userTask id="review"><bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements></bpmn:userTask>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="review" />
              <bpmn:sequenceFlow id="b" sourceRef="review" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;
    let mut processes = parse_bpmn(xml).expect("parse forms-proc");
    processes.extend(parse_bpmn(noform_xml).expect("parse noform-proc"));

    let form = |id: &str| nanobpmn_engine_core::FormResource {
        id: id.to_string(),
        resource_name: format!("{id}.form"),
        schema: format!(r#"{{"id":"{id}","type":"default","components":[]}}"#),
        version_tag: None,
    };

    server
        .deploy_resources_locally_with_forms(
            processes,
            &std::collections::HashMap::new(),
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![form("start-form"), form("review-form")],
            Vec::new(),
            "<default>",
        )
        .await
        .expect("deploy processes + forms");

    let (instance, _) = server
        .create_for_stream(Some("forms-proc".into()), None, Default::default())
        .await
        .expect("create the forms-proc instance");

    // Poll for the parked user task (read model projects asynchronously).
    let mut task_key = None;
    for _ in 0..300 {
        if let Some(t) = server
            .store
            .user_tasks()
            .iter()
            .find(|t| t.instance_key == instance)
        {
            task_key = Some(t.key);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let task_key = task_key.expect("the instance parks a user task");

    // GetUserTaskForm returns the review form.
    let resp = server
        .get_user_task_form_impl(&models::GetUserTaskFormPathParams {
            user_task_key: task_key.to_string(),
        })
        .await
        .expect("get user task form");
    let UtForm::Status200_TheFormIsSuccessfullyReturned(f) = resp else {
        panic!("expected the user task form, got {resp:?}");
    };
    assert_eq!(f.form_id, "review-form");
    assert!(!f.schema.is_empty());

    // An unknown user task key is a 404; a malformed key too.
    assert!(matches!(
        server
            .get_user_task_form_impl(&models::GetUserTaskFormPathParams {
                user_task_key: "999999".to_string(),
            })
            .await
            .unwrap(),
        UtForm::Status404_NotFound(_)
    ));
    assert!(matches!(
        server
            .get_user_task_form_impl(&models::GetUserTaskFormPathParams {
                user_task_key: "not-a-key".to_string(),
            })
            .await
            .unwrap(),
        UtForm::Status404_NotFound(_)
    ));

    // GetStartProcessForm: resolve each process definition's key from the
    // read model, then assert the start form (present vs. absent).
    let mut with_form = None;
    let mut without_form = None;
    for _ in 0..300 {
        for pd in server.store.process_definitions() {
            if pd.process_id == "forms-proc" {
                with_form = Some(pd.key);
            } else if pd.process_id == "noform-proc" {
                without_form = Some(pd.key);
            }
        }
        if with_form.is_some() && without_form.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let with_form = with_form.expect("forms-proc definition is projected");
    let without_form = without_form.expect("noform-proc definition is projected");

    let resp = server
        .get_start_process_form_impl(&models::GetStartProcessFormPathParams {
            process_definition_key: with_form.to_string(),
        })
        .await
        .expect("get start form");
    let StartForm::Status200_TheFormIsSuccessfullyReturned(f) = resp else {
        panic!("expected the start form, got {resp:?}");
    };
    assert_eq!(f.form_id, "start-form");

    // A process with no start form: 204 (found, no form).
    assert!(matches!(
        server
            .get_start_process_form_impl(&models::GetStartProcessFormPathParams {
                process_definition_key: without_form.to_string(),
            })
            .await
            .unwrap(),
        StartForm::Status204_TheProcessWasFound
    ));

    // Unknown / malformed process definition keys are 404s.
    assert!(matches!(
        server
            .get_start_process_form_impl(&models::GetStartProcessFormPathParams {
                process_definition_key: "999999".to_string(),
            })
            .await
            .unwrap(),
        StartForm::Status404_NotFound(_)
    ));
    assert!(matches!(
        server
            .get_start_process_form_impl(&models::GetStartProcessFormPathParams {
                process_definition_key: "not-a-key".to_string(),
            })
            .await
            .unwrap(),
        StartForm::Status404_NotFound(_)
    ));
}

#[tokio::test]
async fn message_start_dispatches_instances_across_the_node_boundary() {
    // Message-start subscriptions live only on the deploy owner (node 0). The
    // round-robin start dispatcher must spread the created instances over the
    // WHOLE cluster, routing a StartInstanceDispatched to node 1 (which owns
    // partitions 1 & 3) over the Falcon protocol so node 1 mints its share.
    let l0 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 0");
    let p0 = l0.local_addr().expect("addr0").port();
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 1");
    let p1 = l1.local_addr().expect("addr1").port();
    let peers = vec![
        crate::test_peer_url::peer_url(p0),
        crate::test_peer_url::peer_url(p1),
    ];

    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 4,
            replication_factor: 1,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let node0 = build_node(0);
    let node1 = build_node(1);

    // Serve both nodes' falcon endpoints BEFORE deploying: the deploy owner
    // broadcasts the definition to peers (#1855), and a broadcast dial to an
    // unserved peer would put that link into its dial cooldown, failing the
    // publication-gate probe closed below.
    for (server, listener) in [(node0.clone(), l0), (node1.clone(), l1)] {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }

    // Deploy a message-start process (parks at a service task so the created
    // instances persist) on the owner and replicate the definition to node 1.
    let proc = ProcessBuilder::new("intake")
        .message_start_event("start", "order-placed")
        .service_task("work", "do-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid message-start process");
    let mut names = std::collections::HashMap::new();
    names.insert("intake".to_string(), "intake.bpmn".to_string());
    let (_result, events) = node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy on the owner");
    node1
        .install_replicated_deployment(events.to_vec(), None)
        .await
        .expect("deployment install");

    // Publish many distinctly-keyed messages at the owner; each fires the
    // message-start subscription on partition 0 and dispatches the created
    // instance round-robin across all four partitions (1 & 3 on node 1).
    for i in 0..16u32 {
        node0
            .correlate_message_cluster(
                "order-placed".into(),
                format!("order-{i}"),
                None,
                None,
                None,
            )
            .await
            .expect("correlation with a valid business id");
    }

    let count_instances = |server: ServerImpl| async move {
        let mut total = 0usize;
        for handle in server.engine.all() {
            total += handle
                .with(|engine| engine.engine().state().instances.len())
                .await;
        }
        total
    };
    let on_node0 = count_instances(node0.clone()).await;
    let on_node1 = count_instances(node1.clone()).await;
    assert_eq!(
        on_node0 + on_node1,
        16,
        "every publish created exactly one instance (n0={on_node0}, n1={on_node1})"
    );
    assert!(
        on_node1 > 0,
        "the dispatcher must place some start instances on node 1 over the wire \
             (n0={on_node0}, n1={on_node1})"
    );
    assert!(
        on_node0 > 0,
        "the dispatcher must also keep some on node 0 (n0={on_node0}, n1={on_node1})"
    );
}

#[tokio::test]
async fn complete_job_forwards_to_the_owning_peer() {
    // A worker's completeJob may land on ANY gateway. When the job's partition
    // is owned by a peer, the gateway forwards the completion over the command
    // stream; the peer applies it durably on its own partition and answers.
    //
    // node 0 owns partitions 0 & 2 and seeds the demo. Create an instance and
    // activate its service-task job there, so the job key lives on an
    // node-0-owned partition. node 1 (a different gateway) must forward the
    // completion back to node 0.
    let node0 = clustered_node(0);
    let (instance, _) = node0
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("owner creates the demo instance");
    let jobs = node0
        .activate_for_stream("demo-work", "w", 10, 60_000, None)
        .await;
    assert_eq!(jobs.len(), 1, "the demo parks exactly one service-task job");
    let job_key_str = jobs[0].job_key.0.clone();
    let job_key: u64 = job_key_str.parse().expect("job key is numeric");

    let node0_url = serve_node(&node0).await;

    // node 1 is the gateway the worker hits; it points at the served owner.
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);

    // The job lives on a partition node 1 does NOT own — it must forward.
    let owner = node1
        .remote_owner_of(job_key)
        .expect("the job's partition is owned by a peer, not node 1");
    assert_eq!(owner, 0, "node 0 owns the job's partition");

    // Forward the completion to node 0 over the wire and map its answer back.
    use apis::job::CompleteJobResponse as R;
    // The completion carries a Camunda 8.10 businessId, which must ride
    // the forward and be assigned on the owner.
    let resp = node1
        .forward_complete_job(
            owner,
            job_key,
            JobCompletion {
                business_id: Some("fwd-1".into()),
                ..Default::default()
            },
        )
        .await;
    assert!(
        matches!(resp, R::Status204_TheJobWasCompletedSuccessfully),
        "the forwarded completion should succeed (204)"
    );
    let mut stamped = types::Nullable::Null;
    for _ in 0..200 {
        stamped = node0.business_id_of(instance);
        if stamped != types::Nullable::Null {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(stamped, types::Nullable::Present("fwd-1".to_string()));

    // The completion really mutated node 0's state: completing the same job
    // again is rejected (it is no longer an activated job).
    let again = node1
        .forward_complete_job(owner, job_key, JobCompletion::default())
        .await;
    assert!(
        !matches!(again, R::Status204_TheJobWasCompletedSuccessfully),
        "re-completing an already-completed job must not return 204, got a success"
    );
}

/// #1931: a job command forwarded to an unreachable/timed-out owner is a
/// transient transport failure — it must surface as a retryable 503, never
/// a 500 (which SDKs mark `nonRetryable` and drop, stranding the job until
/// its timeout).
#[tokio::test]
async fn job_command_forward_transport_failure_is_retryable_503() {
    let node0 = clustered_node(0);
    node0
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("owner creates the demo instance");
    let jobs = node0
        .activate_for_stream("demo-work", "w", 10, 60_000, None)
        .await;
    let job_key: u64 = jobs[0].job_key.0.parse().expect("numeric job key");

    // node 1 points at a dead owner: every forward fails in transport.
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec!["http://127.0.0.1:1".into(), "http://unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);
    let owner = node1.remote_owner_of(job_key).expect("peer-owned job");

    let complete = node1
        .forward_complete_job(owner, job_key, JobCompletion::default())
        .await;
    assert!(
        matches!(&complete, apis::job::CompleteJobResponse::Status503_TheServiceIsCurrentlyUnavailable(p) if p.status == 503),
        "complete: transport failure must be a retryable 503"
    );
    let fail = node1
        .forward_fail_job(owner, job_key, None, 0, String::new(), 0, None)
        .await;
    assert!(
        matches!(&fail, apis::job::FailJobResponse::Status503_TheServiceIsCurrentlyUnavailable(p) if p.status == 503),
        "fail: transport failure must be a retryable 503"
    );
    let throw = node1
        .forward_throw_error(owner, job_key, None, "E".into(), String::new(), None)
        .await;
    assert!(
        matches!(&throw, apis::job::ThrowJobErrorResponse::Status503_TheServiceIsCurrentlyUnavailable(p) if p.status == 503),
        "throwError: transport failure must be a retryable 503"
    );
    let (status, _) = node1
        .forward_complete_job_stream(owner, job_key, JobCompletion::default())
        .await;
    assert_eq!(status, 503, "stream complete: transport failure is 503");
}

/// A mute owner (#1931 review): completes the cluster handshake, then drops
/// the socket as soon as a request frame arrives, without replying — an
/// established link failing post-send (outcome unknown).
async fn spawn_mute_owner() -> std::net::SocketAddr {
    spawn_scripted_owner(None).await
}

/// A peer owner that accepts the cluster link and, when `reply` is set,
/// answers every correlated request with a `CommandResult` of that status
/// (e.g. 504 from a re-forwarding owner whose own downstream outcome is
/// unknown); when `None` it drops the link mid-request (mute owner).
async fn spawn_scripted_owner(reply: Option<u16>) -> std::net::SocketAddr {
    use nano_falcon_protocol::cluster_join as cj;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
    use tokio_tungstenite::tungstenite::http::HeaderValue;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                #[allow(
                    clippy::result_large_err,
                    reason = "tungstenite's accept_hdr callback signature fixes the Err type"
                )]
                let callback = |req: &Request, mut resp: Response| {
                    let parts = req.headers().get(cj::CLUSTER_PARTITIONS_HEADER).cloned();
                    let headers = resp.headers_mut();
                    if let Some(v) = parts {
                        headers.insert(cj::CLUSTER_PARTITIONS_HEADER, v);
                    }
                    if let Ok(v) = HeaderValue::from_str(&cj::local_features_header()) {
                        headers.insert(cj::CLUSTER_FEATURES_HEADER, v);
                    }
                    if let Ok(v) = HeaderValue::from_str(&cj::local_version_header()) {
                        headers.insert(cj::CLUSTER_VERSION_HEADER, v);
                    }
                    Ok(resp)
                };
                if let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, callback).await {
                    use futures_util::{SinkExt as _, StreamExt as _};
                    while let Some(Ok(m)) = ws.next().await {
                        if !(m.is_text() || m.is_binary()) {
                            continue;
                        }
                        let Some(status) = reply else {
                            break; // drop the link mid-request
                        };
                        let corr = m
                            .to_text()
                            .ok()
                            .and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok())
                            .and_then(|v| v.get("corr").and_then(|c| c.as_u64()));
                        if let Some(corr) = corr {
                            let frame = nano_falcon_protocol::ServerFrame::CommandResult {
                                corr,
                                status,
                                body: Some(serde_json::Value::String(
                                    "downstream outcome unknown".into(),
                                )),
                            };
                            let txt = serde_json::to_string(&frame).expect("frame");
                            if ws
                                .send(tokio_tungstenite::tungstenite::Message::Text(txt.into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                }
            });
        }
    });
    addr
}

/// #1931 review: a create forwarded WITH a `businessId` whose link drops
/// after the send has an unknown outcome. A businessId does not dedupe
/// (optional enforcement; active-only uniqueness), so it must be the
/// non-retryable 500, never 503. A connect failure (pre-send) stays
/// rerouteable/retryable (`Unreachable`).
#[tokio::test]
async fn keyed_create_forward_unknown_outcome_is_500_connect_failure_is_unreachable() {
    let addr = spawn_mute_owner().await;
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![
            crate::test_peer_url::peer_url(addr.port()),
            "http://unused".into(),
            "http://127.0.0.1:1".into(),
        ],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);
    let create = |node: u32| {
        node1.forward_create_once(
            node,
            Some("demo".into()),
            None,
            None,
            Vec::new(),
            Some("order-42".into()),
            false,
            None,
            None,
            None,
            "rest",
        )
    };
    match create(0).await {
        ForwardCreateOutcome::Error(status, detail) => {
            assert_eq!(
                status, 500,
                "keyed unknown-outcome create must be 500: {detail}"
            )
        }
        _ => panic!("expected a post-send transport Error for the mute owner"),
    }
    assert!(
        matches!(create(2).await, ForwardCreateOutcome::Unreachable(_)),
        "a connect failure must stay rerouteable (Unreachable)"
    );
}

/// #2093 review: a re-forwarding owner (leadership change) whose own
/// downstream outcome is unknown answers 504. Every forwarding adapter —
/// the job forwards (REST + stream) and the user-task forwarded-apply
/// adapter — must relay that typed 504 and its detail intact, never
/// collapse it into an untyped 500.
#[tokio::test]
async fn forwarded_504_reply_is_relayed_not_collapsed_to_500() {
    let node0 = clustered_node(0);
    node0
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("owner creates the demo instance");
    let jobs = node0
        .activate_for_stream("demo-work", "w", 10, 60_000, None)
        .await;
    let job_key: u64 = jobs[0].job_key.0.parse().expect("numeric job key");

    let addr = spawn_scripted_owner(Some(504)).await;
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![
            crate::test_peer_url::peer_url(addr.port()),
            "http://unused".into(),
        ],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);
    let owner = node1.remote_owner_of(job_key).expect("peer-owned job");
    let relayed = |d: &str| d.contains("downstream outcome unknown");

    let complete = node1
        .forward_complete_job(owner, job_key, JobCompletion::default())
        .await;
    assert!(
        matches!(&complete, apis::job::CompleteJobResponse::Status504_TheJobCommandWasForwardedToThePartitionOwnerButNoReplyArrivedInTime(p) if p.status == 504 && relayed(&p.detail)),
        "complete: {complete:?}"
    );
    let fail = node1
        .forward_fail_job(owner, job_key, None, 0, String::new(), 0, None)
        .await;
    assert!(
        matches!(&fail, apis::job::FailJobResponse::Status504_TheJobCommandWasForwardedToThePartitionOwnerButNoReplyArrivedInTime(p) if p.status == 504 && relayed(&p.detail)),
        "fail: {fail:?}"
    );
    let throw = node1
        .forward_throw_error(owner, job_key, None, "E".into(), String::new(), None)
        .await;
    assert!(
        matches!(&throw, apis::job::ThrowJobErrorResponse::Status504_TheJobCommandWasForwardedToThePartitionOwnerButNoReplyArrivedInTime(p) if p.status == 504 && relayed(&p.detail)),
        "throwError: {throw:?}"
    );
    let (status, _) = node1
        .forward_complete_job_stream(owner, job_key, JobCompletion::default())
        .await;
    assert_eq!(status, 504, "stream complete");
    let (status, _) = node1
        .forward_fail_job_stream(owner, job_key, None, 0, String::new(), 0, None)
        .await;
    assert_eq!(status, 504, "stream fail");
    let (status, _) = node1
        .forward_throw_error_stream(owner, job_key, None, "E".into(), String::new(), None)
        .await;
    assert_eq!(status, 504, "stream throwError");

    // The user-task forwarded-apply adapter: a key owned by the 504-answering
    // peer, for every mutation op.
    let key = job_key.to_string();
    for (op, payload) in [
        (crate::falcon::UserTaskOp::Complete, None),
        (
            crate::falcon::UserTaskOp::Assign,
            Some(serde_json::json!({ "assignee": "a" })),
        ),
        (crate::falcon::UserTaskOp::Unassign, None),
        // An update needs data to pass Camunda's pre-lookup check (#2237).
        (
            crate::falcon::UserTaskOp::Update,
            Some(serde_json::json!({ "action": "a" })),
        ),
    ] {
        let (status, detail) = node1.apply_user_task_forwarded(op, &key, payload).await;
        assert_eq!(status, 504, "{op:?}: {detail:?}");
        assert!(
            detail.as_deref().is_some_and(relayed),
            "{op:?} must keep the 504 detail: {detail:?}"
        );
    }
}

/// #2093 sibling: a user-task mutation (complete/assign/unassign/update)
/// forwarded to an owner that accepts the link but drops it before
/// replying has an unknown outcome, so it must be 504, never the
/// auto-retried 503. A connect failure (pre-send) stays the retryable 503.
#[tokio::test]
async fn user_task_forward_unknown_outcome_is_504_connect_failure_is_503() {
    let addr = spawn_mute_owner().await;
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![
            crate::test_peer_url::peer_url(addr.port()),
            "http://unused".into(),
            "http://127.0.0.1:1".into(),
        ],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);
    for op in [
        crate::falcon::UserTaskOp::Complete,
        crate::falcon::UserTaskOp::Assign,
        crate::falcon::UserTaskOp::Unassign,
        crate::falcon::UserTaskOp::Update,
    ] {
        let (status, detail) = node1.forward_user_task(0, op, 42, None).await;
        assert_eq!(status, 504, "{op:?} post-send failure: {detail}");
    }
    let (status, detail) = node1
        .forward_user_task(2, crate::falcon::UserTaskOp::Complete, 42, None)
        .await;
    assert_eq!(status, 503, "connect failure must stay retryable: {detail}");
}

/// #2093 (was #1931 review): a peer that ACCEPTS the link but closes it
/// before replying (an established connection failing post-send) leaves the
/// outcome unknown — the owner may have applied the command — so the job
/// forwards must surface as 504 Gateway Timeout, never the 503 that HTTP
/// clients auto-retry (a retried applied completion gets a spurious 404).
/// Exercises the post-connection `Err` arms, not the connect-failure branch.
#[tokio::test]
async fn job_command_forward_unknown_outcome_is_gateway_timeout_504() {
    let node0 = clustered_node(0);
    node0
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("owner creates the demo instance");
    let jobs = node0
        .activate_for_stream("demo-work", "w", 10, 60_000, None)
        .await;
    let job_key: u64 = jobs[0].job_key.0.parse().expect("numeric job key");

    let addr = spawn_mute_owner().await;

    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![
            crate::test_peer_url::peer_url(addr.port()),
            "http://unused".into(),
        ],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);
    let owner = node1.remote_owner_of(job_key).expect("peer-owned job");

    let complete = node1
        .forward_complete_job(owner, job_key, JobCompletion::default())
        .await;
    assert!(
        matches!(&complete, apis::job::CompleteJobResponse::Status504_TheJobCommandWasForwardedToThePartitionOwnerButNoReplyArrivedInTime(p) if p.status == 504 && !p.detail.contains("unreachable")),
        "complete: post-connect failure must be a 504 (unknown outcome), not the auto-retried 503, got {complete:?}"
    );
    let fail = node1
        .forward_fail_job(owner, job_key, None, 0, String::new(), 0, None)
        .await;
    assert!(
        matches!(&fail, apis::job::FailJobResponse::Status504_TheJobCommandWasForwardedToThePartitionOwnerButNoReplyArrivedInTime(p) if p.status == 504 && !p.detail.contains("unreachable")),
        "fail: post-connect failure must be a 504 (unknown outcome), got {fail:?}"
    );
    let throw = node1
        .forward_throw_error(owner, job_key, None, "E".into(), String::new(), None)
        .await;
    assert!(
        matches!(&throw, apis::job::ThrowJobErrorResponse::Status504_TheJobCommandWasForwardedToThePartitionOwnerButNoReplyArrivedInTime(p) if p.status == 504 && !p.detail.contains("unreachable")),
        "throwError: post-connect failure must be a 504 (unknown outcome), got {throw:?}"
    );
    let (status, _) = node1
        .forward_complete_job_stream(owner, job_key, JobCompletion::default())
        .await;
    assert_eq!(status, 504, "stream complete: post-connect failure is 504");
    let (status, _) = node1
        .forward_fail_job_stream(owner, job_key, None, 0, String::new(), 0, None)
        .await;
    assert_eq!(status, 504, "stream fail: post-connect failure is 504");
    let (status, _) = node1
        .forward_throw_error_stream(owner, job_key, None, "E".into(), String::new(), None)
        .await;
    assert_eq!(
        status, 504,
        "stream throwError: post-connect failure is 504"
    );
}

#[tokio::test]
async fn cancel_instance_forwards_to_the_owning_peer() {
    // cancelProcessInstance by key must reach the node owning the instance's
    // partition, even when submitted to a different gateway.
    let node0 = clustered_node(0);
    let (instance, _) = node0
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("owner creates the demo instance");
    let instance_key: u64 = instance;

    let node0_url = serve_node(&node0).await;
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);

    assert!(
        node1.remote_owner_of(instance_key).is_some(),
        "the instance's partition is owned by a peer, so the core must forward"
    );
    // cancel_instance_core routes by leader: node1 doesn't own the
    // partition, so this exercises the peer-forward path.
    let resp = node1.cancel_instance_core(instance_key, None).await;
    assert!(
        matches!(resp, CancelInstanceOutcome::Canceled),
        "the forwarded cancel should succeed"
    );
    // Cancelling again is rejected (the instance is already terminal),
    // proving the first cancel took effect on the owner.
    let again = node1.cancel_instance_core(instance_key, None).await;
    assert!(
        matches!(again, CancelInstanceOutcome::NotFound(_)),
        "re-cancelling a terminated instance must 404"
    );
}

/// A modification submitted to a non-owning gateway is forwarded to the
/// owner over the `ModifyInstance` Falcon frame: the mutation lands on the
/// owner, and an engine rejection's status survives the round trip.
#[tokio::test]
async fn modify_instance_forwards_to_the_owning_peer() {
    let node0 = clustered_node(0);
    let (instance_key, a_key) = modify_fixture(&node0).await;

    let node0_url = serve_node(&node0).await;
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);
    assert!(
        node1.remote_owner_of(instance_key).is_some(),
        "the instance's partition is owned by a peer, so the core must forward"
    );

    let instructions = |body: serde_json::Value| {
        let body: models::ProcessInstanceModificationInstruction =
            serde_json::from_value(body).expect("well-formed modification body");
        modify_instructions_from_rest(&body).expect("valid instructions")
    };
    let ok = node1
        .modify_instance_core(
            instance_key,
            instructions(serde_json::json!({
                "activateInstructions": [{ "elementId": "b" }],
                "terminateInstructions": [{ "elementInstanceKey": a_key.to_string() }]
            })),
        )
        .await;
    assert!(
        matches!(ok, ModifyInstanceOutcome::Modified),
        "the forwarded modification should succeed: {ok:?}"
    );
    let mut applied = false;
    for _ in 0..200 {
        let rows = node0.store.element_instances();
        let b_active = rows.iter().any(|e| {
            e.instance_key == instance_key
                && e.element_id == "b"
                && e.state == crate::readstore::ElementInstanceState::Active
        });
        let a_gone = rows.iter().any(|e| {
            e.element_instance_key == a_key
                && e.state != crate::readstore::ElementInstanceState::Active
        });
        if b_active && a_gone {
            applied = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(applied, "the owner applied the forwarded modification");

    let rejected = node1
        .modify_instance_core(
            instance_key,
            instructions(serde_json::json!({
                "activateInstructions": [{ "elementId": "no-such-element" }]
            })),
        )
        .await;
    assert!(
        matches!(rejected, ModifyInstanceOutcome::BadRequest(_)),
        "the owner's 400 rejection must survive the forward: {rejected:?}"
    );
}

#[tokio::test]
async fn get_process_instance_forwards_to_the_owning_peer() {
    // A GET-by-key read for a remote-owned instance must be answered by the
    // owner: each node only projects its OWN partitions into its read model,
    // so without forwarding the non-owning gateway would 404.
    let node0 = clustered_node(0);
    let (instance, _) = node0
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("owner creates the demo instance");

    let node0_url = serve_node(&node0).await;
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);

    assert_eq!(
        node1.remote_owner_of(instance),
        Some(0),
        "node 0 owns the instance's partition"
    );

    use apis::process_instance::GetProcessInstanceResponse as R;
    let path = models::GetProcessInstancePathParams {
        process_instance_key: instance.to_string(),
    };
    match node1.get_process_instance_impl(&path).await.unwrap() {
        R::Status200_TheProcessInstanceIsSuccessfullyReturned(r) => {
            assert_eq!(
                r.process_instance_key.0,
                instance.to_string(),
                "the forwarded read returns the owner's instance"
            );
        }
        other => panic!("expected a forwarded 200, got {other:?}"),
    }

    // A genuinely-unknown remote key (partition 0, owned by node 0) still
    // 404s through the forward — proving the forward, not a local hit.
    let missing = models::GetProcessInstancePathParams {
        process_instance_key: "1".to_string(),
    };
    match node1.get_process_instance_impl(&missing).await.unwrap() {
        R::Status404_TheProcessInstanceWithTheGivenKeyWasNotFound(_) => {}
        other => panic!("expected a forwarded 404 for an unknown remote key, got {other:?}"),
    }
}

#[tokio::test]
async fn assign_user_task_forwards_to_the_owning_peer() {
    // A user-task by-key mutation submitted to ANY gateway forwards to the
    // node owning the task's partition, which re-runs the mutation locally.
    let node0 = clustered_node(0);
    let proc = ProcessBuilder::new("review")
        .start_event("start")
        .user_task("task")
        .end_event("end")
        .connect("start", "task")
        .connect("task", "end")
        .build()
        .expect("valid user-task process");
    let mut names = std::collections::HashMap::new();
    names.insert("review".to_string(), "review.bpmn".to_string());
    node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy the user-task process on the owner");
    let (instance, _) = node0
        .create_for_stream(Some("review".into()), None, Default::default())
        .await
        .expect("owner creates the review instance");

    // The read model projects asynchronously off the commit; poll briefly
    // for the parked user task to avoid a projection-timing race.
    let mut task_key = None;
    for _ in 0..200 {
        if let Some(t) = node0
            .store
            .user_tasks()
            .iter()
            .find(|t| t.instance_key == instance)
        {
            task_key = Some(t.key);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let task_key = task_key.expect("the instance parks a user task");

    let node0_url = serve_node(&node0).await;
    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);

    assert_eq!(
        node1.remote_owner_of(task_key),
        Some(0),
        "node 0 owns the user task's partition"
    );

    use apis::user_task::AssignUserTaskResponse as R;
    let path = models::AssignUserTaskPathParams {
        user_task_key: task_key.to_string(),
    };
    let body = models::UserTaskAssignmentRequest {
        assignee: "alice".into(),
        allow_override: None,
        action: None,
    };
    let resp = node1.assign_user_task_impl(&path, &body).await.unwrap();
    assert!(
        matches!(resp, R::Status204_TheUserTask),
        "the forwarded assign should succeed (204)"
    );

    // The assign really mutated node 0's state: re-assigning with
    // allowOverride=false is now rejected as already-assigned (409).
    let body_no_override = models::UserTaskAssignmentRequest {
        assignee: "bob".into(),
        allow_override: Some(types::Nullable::Present(false)),
        action: None,
    };
    let again = node1
        .assign_user_task_impl(&path, &body_no_override)
        .await
        .unwrap();
    assert!(
        matches!(
            again,
            R::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(_)
        ),
        "re-assigning an assigned task without override must 409 (proves the forward took effect)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forwarded_user_task_and_ad_hoc_mutations_preserve_a_retryable_503() {
    // #1306 (Copilot round 5): the peer-side forwarding adapters
    // (`apply_user_task_forwarded`, `apply_ad_hoc_activation_forwarded`) must
    // preserve a typed 503 from the owning peer, not collapse it to a
    // non-retryable 500. Force the leader of a partition into a bounded
    // hand-off completion-pause so its local mutation returns 503, then drive
    // the FORWARDED path from a non-leader node: the adapter must surface 503.
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let nodes = [&node0, &node1, &node2];

    // Pick partition 0 and find its current leader; the paused leader is the
    // node whose local mutation path returns 503.
    let partition = 0u64;
    let leader_idx = nodes
        .iter()
        .position(|n| {
            n.raft_registry()
                .get(partition)
                .and_then(|part| part.raft.metrics().borrow().current_leader)
                == Some(n.engine.topology().node_id as u64)
        })
        .expect("partition 0 has an elected leader");
    let leader = nodes[leader_idx];

    // Use a GENEROUS pause deadline, not a short wall-clock window: the two
    // async adapter calls below must both observe the pause as engaged, and on
    // a loaded CI runner a 500 ms window can expire between them (the second
    // call then reaches the engine and returns 404, not the expected 503).
    // The deadline is never actually waited on — the explicit
    // `release_handoff_lease` at the end lifts the pause immediately, so the
    // test stays fast while no longer depending on scheduler timing. Both knobs
    // are set because `acquire_handoff_lease` clamps the pause up to the
    // catch-up ceiling.
    let generous = std::time::Duration::from_secs(60);
    leader.set_handoff_catchup_ceiling_for_test(generous);
    leader.set_handoff_write_pause_for_test(generous);
    assert!(
        leader.acquire_handoff_lease(partition),
        "the leader acquires the hand-off lease"
    );
    assert!(
        leader.handoff_completion_paused(partition),
        "the completion-pause is engaged on the leader"
    );

    // Any key on the paused partition routes to the (paused) leader. Compose a
    // well-formed key on partition 0 (high bits = partition id).
    let key_on_partition = nanobpmn_engine_core::compose_key(partition, 1);

    // The adapter is the peer-side handler: it runs on the OWNING node (the
    // leader), where `route_by_leader` returns `None` (self-leader) so the impl
    // applies locally and hits the engaged pause -> 503. The adapter must map
    // that typed 503 verbatim instead of collapsing it to (500, None).
    let assign_body = serde_json::to_value(models::UserTaskAssignmentRequest {
        assignee: "alice".into(),
        allow_override: None,
        action: None,
    })
    .ok();
    let (status, _detail) = leader
        .apply_user_task_forwarded(
            crate::falcon::UserTaskOp::Assign,
            &key_on_partition.to_string(),
            assign_body,
        )
        .await;
    assert_eq!(
        status, 503,
        "a forwarded user-task mutation preserves the leader's retryable 503"
    );

    // Ad-hoc forwarded adapter: same contract on the ad-hoc activation path.
    let adhoc_body = serde_json::to_value(
        models::AdHocSubProcessActivateActivitiesInstruction::new(vec![
            models::AdHocSubProcessActivateActivityReference::new("toolA".into()),
        ]),
    )
    .ok();
    let (status, _detail) = leader
        .apply_ad_hoc_activation_forwarded(&key_on_partition.to_string(), adhoc_body)
        .await;
    assert_eq!(
        status, 503,
        "a forwarded ad-hoc activation preserves the leader's retryable 503"
    );

    leader.release_handoff_lease(partition);
    for h in handles.drain(..) {
        h.abort();
    }
}

/// #2159: every user-task mutation (assign / complete / unassign /
/// update) and the ad-hoc activate endpoint surfaces an UNAVAILABLE
/// rejection from the owning partition as HTTP 503 with the canonical
/// `UNAVAILABLE` title (never a 500, never title drift), on BOTH the
/// direct path (the request lands on the owner) and the forwarded path (a
/// non-owner forwards to the owner and maps the peer's 503 back).
///
/// The owner is put into a hand-off completion-pause, whose local apply
/// returns `(503, "partition {p} handing off; retry")`. That pause is a
/// stand-in 503 source: in the Raft path an engine
/// `EngineError::InstanceUnavailable` is environmental, so it aborts the
/// apply (`nano-server-raft` `raft.rs`) instead of becoming a replicated
/// rejection, and its `ProblemKind::Unavailable` → 503 mapping is pinned
/// separately by the `engine_error_status` / rejection-mapping unit tests.
/// Every response also asserts the pause's exact `detail`, so a pre-send
/// forwarding failure (which also yields a 503 `UNAVAILABLE`) cannot pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn user_task_and_ad_hoc_handlers_map_unavailable_to_503_direct_and_forwarded() {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let nodes = [&node0, &node1, &node2];
    let partition = 0u64;
    let leader_idx = nodes
        .iter()
        .position(|n| {
            n.raft_registry()
                .get(partition)
                .and_then(|part| part.raft.metrics().borrow().current_leader)
                == Some(n.engine.topology().node_id as u64)
        })
        .expect("partition 0 has an elected leader");
    let leader = nodes[leader_idx];
    let follower = nodes[(leader_idx + 1) % nodes.len()];
    assert!(
        follower
            .route_by_leader(nanobpmn_engine_core::compose_key(partition, 1))
            .is_some(),
        "the follower forwards partition-0 keys to the leader"
    );

    // Generous deadline: lifted explicitly by `release_handoff_lease`
    // below, so the test never waits on it (see the #1306 sibling test).
    let generous = std::time::Duration::from_secs(60);
    leader.set_handoff_catchup_ceiling_for_test(generous);
    leader.set_handoff_write_pause_for_test(generous);
    assert!(leader.acquire_handoff_lease(partition));
    assert!(leader.handoff_completion_paused(partition));

    let key = nanobpmn_engine_core::compose_key(partition, 1).to_string();
    let unavailable = ProblemKind::Unavailable.title();
    let handing_off = format!("partition {partition} handing off; retry");

    for (path, server) in [("direct", leader), ("forwarded", follower)] {
        use apis::{ad_hoc_sub_process as ah, user_task as ut};

        let r = server
            .assign_user_task_impl(
                &models::AssignUserTaskPathParams {
                    user_task_key: key.clone(),
                },
                &models::UserTaskAssignmentRequest {
                    assignee: "alice".into(),
                    allow_override: None,
                    action: None,
                },
            )
            .await
            .expect("assign handler");
        match r {
            ut::AssignUserTaskResponse::Status503_TheServiceIsCurrentlyUnavailable(p) => {
                assert_eq!(
                    (p.status, p.title.as_str()),
                    (503, unavailable),
                    "{path} assign"
                );
                assert_eq!(
                    p.detail, handing_off,
                    "{path} assign reached the paused owner"
                );
            }
            other => panic!("{path} assign: expected 503, got {other:?}"),
        }

        let r = server
            .complete_user_task_impl(
                &models::CompleteUserTaskPathParams {
                    user_task_key: key.clone(),
                },
                &None,
            )
            .await
            .expect("complete handler");
        match r {
            ut::CompleteUserTaskResponse::Status503_TheServiceIsCurrentlyUnavailable(p) => {
                assert_eq!(
                    (p.status, p.title.as_str()),
                    (503, unavailable),
                    "{path} complete"
                );
                assert_eq!(
                    p.detail, handing_off,
                    "{path} complete reached the paused owner"
                );
            }
            other => panic!("{path} complete: expected 503, got {other:?}"),
        }

        let r = server
            .unassign_user_task_impl(&models::UnassignUserTaskPathParams {
                user_task_key: key.clone(),
            })
            .await
            .expect("unassign handler");
        match r {
            ut::UnassignUserTaskResponse::Status503_TheServiceIsCurrentlyUnavailable(p) => {
                assert_eq!(
                    (p.status, p.title.as_str()),
                    (503, unavailable),
                    "{path} unassign"
                );
                assert_eq!(
                    p.detail, handing_off,
                    "{path} unassign reached the paused owner"
                );
            }
            other => panic!("{path} unassign: expected 503, got {other:?}"),
        }

        let r = server
            .update_user_task_impl(
                &models::UpdateUserTaskPathParams {
                    user_task_key: key.clone(),
                },
                // Data to apply: an empty update is rejected before the
                // owner lookup (#2237).
                &Some(models::UserTaskUpdateRequest {
                    action: Some(types::Nullable::Present("a".to_string())),
                    changeset: None,
                }),
            )
            .await
            .expect("update handler");
        match r {
            ut::UpdateUserTaskResponse::Status503_TheServiceIsCurrentlyUnavailable(p) => {
                assert_eq!(
                    (p.status, p.title.as_str()),
                    (503, unavailable),
                    "{path} update"
                );
                assert_eq!(
                    p.detail, handing_off,
                    "{path} update reached the paused owner"
                );
            }
            other => panic!("{path} update: expected 503, got {other:?}"),
        }

        let r = server
            .activate_ad_hoc_sub_process_activities_impl(
                &models::ActivateAdHocSubProcessActivitiesPathParams {
                    ad_hoc_sub_process_instance_key: key.clone(),
                },
                &models::AdHocSubProcessActivateActivitiesInstruction::new(vec![
                    models::AdHocSubProcessActivateActivityReference::new("toolA".into()),
                ]),
            )
            .await
            .expect("ad-hoc handler");
        match r {
                ah::ActivateAdHocSubProcessActivitiesResponse::Status503_TheServiceIsCurrentlyUnavailable(p) => {
                    assert_eq!((p.status, p.title.as_str()), (503, unavailable), "{path} ad-hoc");
                    assert_eq!(p.detail, handing_off, "{path} ad-hoc reached the paused owner");
                }
                other => panic!("{path} ad-hoc: expected 503, got {other:?}"),
            }
    }

    leader.release_handoff_lease(partition);
    for h in handles.drain(..) {
        h.abort();
    }
}

#[tokio::test]
async fn topology_reports_every_node_and_its_partitions() {
    // A 2-node, 4-partition cluster: ownership is p % num_nodes, so node 0
    // owns partitions 0 & 2 and node 1 owns 1 & 3. The topology response must
    // surface BOTH brokers, each listing only its own partitions (1-based).
    let node0 = clustered_node(0);
    use apis::cluster::GetTopologyResponse as Resp;
    let t = match node0.get_topology_impl().await.unwrap() {
        Resp::Status200_ObtainsTheCurrentTopologyOfTheClusterTheGatewayIsPartOf(t) => t,
        other => panic!("expected 200 topology, got {other:?}"),
    };

    assert_eq!(t.cluster_size, 2, "two nodes");
    assert_eq!(t.partitions_count, 4, "four partitions cluster-wide");
    assert_eq!(t.replication_factor, 1, "stage 2 is still RF=1");
    assert_eq!(t.brokers.len(), 2, "one broker per node");

    let mut by_node: std::collections::HashMap<i32, Vec<i32>> = std::collections::HashMap::new();
    for b in &t.brokers {
        assert_eq!(
            b.partitions.iter().filter(|p| p.role != "leader").count(),
            0
        );
        by_node.insert(
            b.node_id,
            b.partitions.iter().map(|p| p.partition_id).collect(),
        );
    }
    // 1-based partition ids: node 0 owns internal {0,2} -> {1,3}; node 1 {1,3} -> {2,4}.
    assert_eq!(
        by_node.get(&0),
        Some(&vec![1, 3]),
        "node 0 owns partitions 1 & 3 (1-based)"
    );
    assert_eq!(
        by_node.get(&1),
        Some(&vec![2, 4]),
        "node 1 owns partitions 2 & 4 (1-based)"
    );

    // The response advertises that this is a nanobpmn gateway so SDK clients
    // can detect the engine and upgrade to the Falcon protocol.
    let nano = t
        .nano
        .expect("nanobpmn topology must advertise the `nano` object");
    assert_eq!(nano.engine, "nanobpmn");
    assert_eq!(nano.falcon_path, "/falcon");
    assert!(
        nano.version.is_some(),
        "nano advertises the gateway version"
    );
    // #1871: the matching `@nanobpm/engine-wasm` npm version is the version
    // engine-wasm/scripts/stamp-pkg.mjs stamps — server/Cargo.toml's — so a
    // downstream app can pin exactly the engine this server runs.
    let cargo_version = include_str!("../../Cargo.toml")
        .lines()
        .find_map(|l| l.strip_prefix("version = \""))
        .and_then(|v| v.strip_suffix('"'))
        .expect("server/Cargo.toml [package] version");
    assert_eq!(nano.engine_wasm_version.as_deref(), Some(cargo_version));
}

#[tokio::test]
async fn topology_reports_replication_factor_and_follower_roles() {
    // A 3-node, 3-partition cluster at RF=3: every node is a replica of every
    // partition, leading the one it owns and following the other two. The
    // topology must surface RF=3 and a leader/follower role per partition —
    // not the old hardcoded RF=1, owner-only, all-"leader" view.
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://n0".into(), "http://n1".into(), "http://n2".into()],
        num_partitions: 3,
        replication_factor: 3,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node0 = build_server_in_memory(journals, topology);

    use apis::cluster::GetTopologyResponse as Resp;
    let t = match node0.get_topology_impl().await.unwrap() {
        Resp::Status200_ObtainsTheCurrentTopologyOfTheClusterTheGatewayIsPartOf(t) => t,
        other => panic!("expected 200 topology, got {other:?}"),
    };

    assert_eq!(t.replication_factor, 3, "RF=3 is reported, not hardcoded 1");
    assert_eq!(t.brokers.len(), 3, "one broker per node");

    // Every broker replicates all 3 partitions, leading exactly one of them.
    for b in &t.brokers {
        assert_eq!(
            b.partitions.len(),
            3,
            "node {} replicates all 3 partitions under RF=3",
            b.node_id
        );
        let leaders = b.partitions.iter().filter(|p| p.role == "leader").count();
        let followers = b.partitions.iter().filter(|p| p.role == "follower").count();
        assert_eq!(leaders, 1, "node {} leads exactly one partition", b.node_id);
        assert_eq!(followers, 2, "node {} follows the other two", b.node_id);
        // The partition a node leads is the one it owns (1-based).
        let led: Vec<i32> = b
            .partitions
            .iter()
            .filter(|p| p.role == "leader")
            .map(|p| p.partition_id)
            .collect();
        assert_eq!(led, vec![b.node_id + 1], "node leads its owned partition");
    }
}

#[test]
fn parse_host_port_extracts_authority() {
    assert_eq!(
        parse_host_port("http://10.0.0.1:8080"),
        Some(("10.0.0.1".to_string(), 8080))
    );
    assert_eq!(
        parse_host_port("https://node-2.svc:9000/v2"),
        Some(("node-2.svc".to_string(), 9000))
    );
    assert_eq!(
        parse_host_port("127.0.0.1:7000"),
        Some(("127.0.0.1".to_string(), 7000))
    );
    // No usable host/port (single-node self address) -> None, caller falls back.
    assert_eq!(parse_host_port(""), None);
    assert_eq!(parse_host_port("http://"), None);
}

#[test]
fn next_create_placement_spreads_across_the_cluster() {
    // node 0 of a 2-node, 4-partition cluster owns partitions 0 & 2; node 1
    // owns 1 & 3. Cluster-wide placement round-robins over ALL four
    // partitions, so half of node 0's placements are local (None) and half
    // are remote, owned by node 1 (Some(1)).
    let node0 = clustered_node(0);
    let mut local = 0;
    let mut remote_to_1 = 0;
    for _ in 0..8 {
        match node0.engine.next_create_placement() {
            None => local += 1,
            Some(1) => remote_to_1 += 1,
            Some(other) => panic!("unexpected remote placement to node {other}"),
        }
    }
    assert_eq!(local, 4, "half of 8 placements (partitions 0,2) are local");
    assert_eq!(remote_to_1, 4, "half (partitions 1,3) forward to node 1");
}

#[test]
fn next_create_partition_round_robins_every_partition() {
    // The leader-aware stream create placement (`stream_leader_placement`)
    // rides this cursor: it must sweep EVERY partition in the cluster, not
    // just the ones this node owns, so a producer on one gateway can drive
    // instances on peer-led partitions (incl. a recovered node's). node 0 of a
    // 2-node, 4-partition cluster still sees all four ids come round.
    let node0 = clustered_node(0);
    let mut seen = std::collections::HashSet::new();
    for _ in 0..8 {
        seen.insert(
            node0
                .engine
                .next_create_partition()
                .expect("multi-partition cluster yields a placement partition"),
        );
    }
    assert_eq!(
        seen,
        std::collections::HashSet::from([0, 1, 2, 3]),
        "placement sweeps every partition in the cluster"
    );
}

#[test]
fn leader_node_for_create_does_not_consume_a_placement_slot() {
    // #2690: `leader_node_for_create` is called from fallback and readiness
    // paths; it must read the round-robin cursor, never advance it, or every
    // probe skews or skips a create placement slot.
    let node0 = clustered_node(0);
    let before = node0.engine.peek_create_partition();
    for _ in 0..5 {
        let _ = node0.leader_node_for_create();
    }
    assert_eq!(node0.engine.peek_create_partition(), before);
    assert_eq!(node0.engine.next_create_partition(), before);
    let fb = node0.engine.peek_fallback_partition();
    for _ in 0..5 {
        let _ = node0.leader_node_for_create();
    }
    assert_eq!(node0.engine.peek_fallback_partition(), fb);
}

#[test]
fn fallback_cursor_rotates_independently_of_placement_cursor() {
    // #2690 (balanced mode): placement must not be the only thing moving the
    // fallback scan start, and dispatches must rotate it over every partition.
    let node0 = clustered_node(0);
    let n = node0.engine.partition_count() as u64;
    assert!(n > 1);
    let start = node0.engine.peek_fallback_partition().unwrap();
    let _ = node0.engine.next_create_partition();
    assert_eq!(node0.engine.peek_fallback_partition(), Some(start));
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..n {
        seen.insert(node0.engine.peek_fallback_partition().unwrap());
        node0.engine.advance_fallback_cursor();
    }
    assert_eq!(
        seen.len() as u64,
        n,
        "fallback scan start visits every partition"
    );
}

#[test]
fn single_node_next_create_partition_is_local() {
    // A single-node cluster owns every partition, so the leader-aware stream
    // placement is always local (None) — no forwarding, byte-identical fast
    // path.
    let solo = ServerImpl::default();
    for _ in 0..16 {
        assert!(
            solo.engine.next_create_partition().is_none(),
            "single node never forwards a stream create"
        );
    }
}

#[test]
fn single_node_create_placement_is_always_local() {
    // A single-node cluster owns every partition, so placement never forwards
    // — the create path stays byte-identical to the pre-cluster fast path.
    let solo = ServerImpl::default();
    for _ in 0..16 {
        assert!(
            solo.engine.next_create_placement().is_none(),
            "single node must always place creates locally"
        );
    }
}

#[test]
fn drain_guard_gates_admission_when_engaged() {
    // Wiring test: the drain-stall guard's published state must actually gate
    // the create-admission path. The hard valve sheds via `admission_shed` /
    // blocks via `create_admission_blocked`; the soft servo only *meters*
    // (paces credits) and must NOT hard-block or shed. State is published by
    // the ~1 Hz monitor; here we publish directly.
    let server = ServerImpl::default();
    let guard = server.drain_guard().clone();

    // Hard valve engaged: creates are shed with the halt reason and intake is
    // blocked, regardless of any other rail's state.
    guard.publish(true, true);
    assert!(guard.is_halted());
    assert!(server.create_admission_blocked());
    let reason = server.admission_shed().expect("halt must shed");
    assert!(
        reason.contains("halting new instance creation"),
        "halt reason should win: {reason}"
    );

    // Servo metering only (no halt): intake is paced, not blocked or shed.
    guard.publish(true, false);
    assert!(guard.is_metering() && !guard.is_halted());
    assert!(
        !server.create_admission_blocked(),
        "the servo paces credits; it must not hard-block creates"
    );
    assert!(
        server.admission_shed().is_none(),
        "the servo must not surface as an admission shed"
    );

    // Cleared: the guard no longer blocks creates.
    guard.publish(false, false);
    assert!(!server.drain_guard().blocks_creates());
}

/// #2839 server-level: a pre-load with no workers past 75% of the backlog cap
/// must never be paced to zero by the drain-stall guard; once a worker
/// connects, activation demand re-arms the guard, the drain works, and a
/// shrinking backlog is not paced (#2865). Drives the guard exactly as the
/// ~1 Hz monitor does (the shared `DrainWindow`
/// sampler + `DrainStateMachine`), one tick per batch.
#[tokio::test]
async fn drain_guard_admits_a_no_worker_preload_then_drains() {
    use crate::drain_guard::{DrainSample, DrainStateMachine, DrainWindow};
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("preload")
        .start_event("s")
        .service_task("work", "preload-work")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "e")
        .build()
        .expect("valid definition");
    let mut names = std::collections::HashMap::new();
    names.insert("preload".to_string(), "preload.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let guard = server.drain_guard().clone();
    let cfg = crate::drain_guard::DrainGuardCfg {
        meter_engage_ticks: 1,
        ..crate::drain_guard::DrainGuardCfg::default()
    };
    let mut sm = DrainStateMachine::new(cfg);
    let mut window = DrainWindow::new(&guard);
    // Small cap: 75% engage = 30 instances, pre-load to 38 (95%).
    let cap: i64 = 40;
    let mut tick = |sm: &mut DrainStateMachine, backlog: i64| {
        let w = window.advance(&guard);
        let d = sm.observe(DrainSample {
            completes_per_sec: w.completed as f64,
            completed_in_window: w.completed,
            backlog,
            backlog_cap: cap,
            actor_alive: true,
            drain_demand: w.demand(),
        });
        guard.publish(d.metering, d.halted);
        d
    };

    let mut created = 0i64;
    while created < 38 {
        for _ in 0..2 {
            server
                .create_for_stream(Some("preload".into()), None, Default::default())
                .await
                .expect("pre-load create admitted");
            created += 1;
        }
        let d = tick(&mut sm, created);
        assert!(
            !d.metering && !d.halted,
            "no-worker pre-load paced at backlog {created}/{cap}"
        );
        assert!(!server.create_admission_blocked());
    }
    assert_eq!(guard.paced(), 0, "nothing held back during the pre-load");

    // A worker connects and drains the pre-load. The backlog only shrinks, so
    // intake is not outrunning drain and the servo must not pace (#2865).
    let mut drained = 0i64;
    let mut metered = false;
    while drained < created {
        let jobs = server
            .activate_for_stream("preload-work", "w", 8, 60_000, None)
            .await;
        assert!(!jobs.is_empty(), "pre-loaded jobs activate");
        for j in jobs {
            let key: u64 = j.job_key.0.parse().expect("numeric job key");
            server
                .complete_job_for_stream(key, Default::default(), None, None)
                .await
                .expect("complete")
                .wait()
                .await;
            server.note_job_completion("stream");
            drained += 1;
        }
        let d = tick(&mut sm, created - drained);
        assert!(!d.halted, "a working drain never trips the hard valve");
        metered |= d.metering;
    }
    assert!(
        !metered,
        "a healthy drain of a shrinking pre-load must not be paced (#2865)"
    );
}

/// Review on #2841: a zero-capacity activation poll can drain nothing, so it
/// must not register drain demand (else repeated `maxJobsToActivate <= 0`
/// polls would arm the guard and pace a no-worker pre-load to zero). A
/// positive-capacity poll is demand even when it returns no job, and leaves
/// nothing in flight once it returns.
#[tokio::test]
async fn zero_capacity_activation_is_not_drain_demand() {
    let server = ServerImpl::default();
    let guard = server.drain_guard().clone();
    let before = guard.activations();
    let _ = server
        .activate_for_stream("nobody", "w", 0, 60_000, None)
        .await;
    assert_eq!(
        guard.activations(),
        before,
        "zero-capacity poll is not demand"
    );
    let _ = server
        .activate_for_stream("nobody", "w", 1, 60_000, None)
        .await;
    assert_eq!(guard.activations(), before + 1, "a capacity poll is demand");
    assert_eq!(guard.in_flight(), 0, "no drain work left in flight");
}

#[tokio::test]
async fn create_forwards_to_a_peer_partition() {
    // A create whose cluster placement lands on a peer's partition is
    // forwarded to that peer, which mints the instance on one of ITS OWN
    // partitions and returns the full result. node 1 owns partitions 1 & 3.
    let node1 = clustered_node(1);
    // node 1 owns no deployment partition, so install the demo over the wire
    // path (mirrors the centralized broadcast) before it can create.
    node1
        .install_replicated_deployment(demo_deployment_events().await, None)
        .await
        .expect("deployment install");
    let node1_url = serve_node(&node1).await;

    // node 0 is the gateway the client hits; it points at the served node 1.
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), node1_url],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node0 = build_server_in_memory(journals, topology);

    use apis::process_instance::CreateProcessInstanceResponse as R;
    let resp = node0
        .forward_create(
            1,
            Some("demo".into()),
            None,
            None,
            vec![],
            None,
            false,
            None,
            None,
            None,
            "rest",
        )
        .await;
    let result = match resp {
        R::Status200_TheProcessInstanceWasCreated(r) => r,
        other => panic!("expected a forwarded 200 create, got {other:?}"),
    };
    let instance_key: u64 = result.process_instance_key.0.parse().expect("numeric key");
    let p = nanobpmn_engine_core::partition_of(instance_key);
    assert!(
        p == 1 || p == 3,
        "the forwarded instance must live on a node-1-owned partition (1 or 3), got {p}"
    );
}

#[tokio::test]
async fn worker_pulls_and_completes_a_peer_owned_job() {
    // Job aggregation: a worker attached to one gateway is fed jobs from a
    // peer's partitions, and its completion is routed back to that peer.
    //
    // node 0 owns partitions 0 & 2, seeds the demo, and parks a `demo-work`
    // job on one of its partitions. node 1 (a different gateway) pulls that
    // job over the Falcon protocol (activate_from_peer) and completes it via
    // the stream-completion forward.
    let node0 = clustered_node(0);
    let (_instance, _) = node0
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("owner creates the demo instance");
    let node0_url = serve_node(&node0).await;

    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);

    // node 1 owns no demo job locally; it must pull from node 0.
    let local = node1
        .activate_for_stream("demo-work", "w", 10, 60_000, None)
        .await;
    assert!(local.is_empty(), "node 1 owns no demo-work job of its own");

    let pulled = node1
        .activate_from_peer(0, "demo-work", "w", 10, 60_000, None, false)
        .await;
    assert_eq!(pulled.len(), 1, "node 1 pulls the peer's parked job");
    let job_key: u64 = pulled[0].job_key.0.parse().expect("numeric job key");
    let p = nanobpmn_engine_core::partition_of(job_key);
    assert!(
        p == 0 || p == 2,
        "the pulled job lives on a node-0 partition, got {p}"
    );

    // The owner owns the job's partition, so the completion must forward.
    let owner = node1
        .remote_owner_of(job_key)
        .expect("the job's partition is owned by node 0");
    assert_eq!(owner, 0);
    let (status, _) = node1
        .forward_complete_job_stream(owner, job_key, JobCompletion::default())
        .await;
    assert!(
        is_ok_status(status),
        "forwarded completion succeeds, got {status}"
    );

    // Re-completing the same job is rejected — proof it mutated node 0's state.
    let (again, _) = node1
        .forward_complete_job_stream(owner, job_key, JobCompletion::default())
        .await;
    assert!(
        !is_ok_status(again),
        "re-completing must not succeed, got {again}"
    );
}

#[test]
fn single_node_has_no_peers_to_aggregate() {
    // A single-node cluster owns every partition, so job aggregation finds no
    // peers and the dispatcher's fan-out loop never runs (zero overhead).
    let solo = ServerImpl::default();
    assert!(
        solo.peer_nodes().is_empty(),
        "a single node must report no remote peers"
    );
}

#[test]
fn clustered_node_reports_its_peers() {
    // node 0 of a 2-node cluster owns partitions 0 & 2; node 1 owns 1 & 3, so
    // node 0 reports exactly node 1 as its job-aggregation peer.
    let node0 = clustered_node(0);
    assert_eq!(node0.peer_nodes(), vec![1]);
}

#[tokio::test]
async fn rest_activate_jobs_aggregates_a_peer_owned_job() {
    // The REST `activateJobs` long poll, like the stream dispatcher, tops up
    // from peers: a REST worker hitting one gateway is fed jobs that live on
    // another node's partitions.
    //
    // node 0 owns partitions 0 & 2, seeds the demo, and parks a `demo-work`
    // job. node 1 (a different gateway) owns no such job locally but must
    // aggregate it from node 0.
    let node0 = clustered_node(0);
    let (_instance, _) = node0
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("owner creates the demo instance");
    let node0_url = serve_node(&node0).await;

    let topology = cluster::Topology {
        node_id: 1,
        peers: vec![node0_url, "http://unused".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node1 = build_server_in_memory(journals, topology);

    // Long polling disabled (requestTimeout < 0): the only way this returns a
    // job is by aggregating from node 0 in the same pass.
    let mut req = models::JobActivationRequest::new("demo-work".into(), 60_000, 10);
    req.request_timeout = Some(-1);
    let resp = node1.activate_jobs_impl(&req).await.expect("activate ok");
    use apis::job::ActivateJobsResponse as R;
    let jobs = match resp {
        R::Status200_TheListOfActivatedJobs(r) => r.jobs,
        other => panic!("expected 200 list, got {other:?}"),
    };
    assert_eq!(
        jobs.len(),
        1,
        "node 1 aggregates the peer's parked job over REST"
    );
    let job_key: u64 = jobs[0].job_key.0.parse().expect("numeric job key");
    let p = nanobpmn_engine_core::partition_of(job_key);
    assert!(
        p == 0 || p == 2,
        "the aggregated job lives on a node-0 partition, got {p}"
    );
}

#[tokio::test]
async fn raft_rpcs_replicate_a_command_across_two_nodes_over_the_falcon() {
    // Proves the falcon Raft binding: two served nodes host a 2-voter
    // Raft group for partition 0, carry AppendEntries/Vote RPCs over the real
    // Falcon protocol (PeerTransport -> ClientFrame::Raft -> dispatch_raft_rpc),
    // and a command proposed on the leader commits via quorum and applies on
    // BOTH nodes.
    use std::collections::BTreeMap;

    use openraft::BasicNode;

    use crate::raft::RaftPartition;

    // Pre-bind both listeners so each node can embed the other's real URL.
    let l0 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 0");
    let p0 = l0.local_addr().expect("addr0").port();
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 1");
    let p1 = l1.local_addr().expect("addr1").port();
    let peers = vec![
        crate::test_peer_url::peer_url(p0),
        crate::test_peer_url::peer_url(p1),
    ];

    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 4,
            replication_factor: 2,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let node0 = build_node(0);
    let node1 = build_node(1);

    // Serve both nodes' falcon endpoints so the PeerTransport can reach
    // them. (Serve BEFORE bootstrapping voters so inbound RPCs are accepted as
    // soon as the group starts electing.)
    for (server, listener) in [(node0.clone(), l0), (node1.clone(), l1)] {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }

    // Host a Raft group for partition 0 on BOTH nodes, each driving its peer
    // over its own PeerTransport (the production falcon carrier). A
    // voter must be able to RECEIVE AppendEntries before the group forms, so
    // construct + register every member first, then initialize once.
    let part0 = Arc::new(
        RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            node0.raft_transport(),
            None,
            false,
        )
        .await
        .expect("boot raft member on node 0"),
    );
    node0.raft_registry().insert(part0.clone());

    let part1 = Arc::new(
        RaftPartition::bootstrap_member(
            1,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            node1.raft_transport(),
            None,
            false,
        )
        .await
        .expect("boot raft member on node 1"),
    );
    node1.raft_registry().insert(part1.clone());

    // Form the {0,1} group on node 0 and let it win the initial election —
    // every Vote/AppendEntries to node 1 rides the real Falcon protocol.
    let mut members = BTreeMap::new();
    members.insert(0u64, BasicNode::new(peers[0].clone()));
    members.insert(1u64, BasicNode::new(peers[1].clone()));
    part0.initialize(members).await.expect("form group");

    let wait_until = |part: Arc<RaftPartition>, want: u64| async move {
        for _ in 0..300 {
            if part.raft.metrics().borrow().current_leader == Some(want) {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        false
    };
    assert!(
        wait_until(part0.clone(), 0).await,
        "node 0 should win the initial election over the wire"
    );

    // Deploy a process by proposing through the leader: with RF=2 this commits
    // only once node 1 acks the entry over the Falcon protocol.
    let proc = ProcessBuilder::new("raft-demo")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    let events = part0
        .propose(Command::DeployProcess(proc), 1_000)
        .await
        .expect("propose deploy via the leader");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::ProcessDeployed { .. })),
        "the deploy committed via quorum and applied on the leader (got {events:?})"
    );

    let target = part0
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|l| l.index)
        .unwrap_or(0);
    assert!(target >= 1, "leader applied at least the deploy entry");

    // Node 1 converges to the same applied index — the entry replicated to and
    // applied on the follower purely over the falcon Raft binding.
    let mut applied = false;
    for _ in 0..300 {
        let idx = part1
            .raft
            .metrics()
            .borrow()
            .last_applied
            .map(|l| l.index)
            .unwrap_or(0);
        if idx >= target {
            applied = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        applied,
        "node 1 did not apply up to index {target} over the Falcon protocol"
    );

    part0.raft.shutdown().await.expect("clean shutdown node 0");
    part1.raft.shutdown().await.expect("clean shutdown node 1");
}

/// A multi-node RF=1 in-memory cluster has no replica to backfill a
/// partition from, so a Shutdown core there must NOT be "recovered" onto an
/// empty uninitialized member (silent data loss + permanent unavailability
/// reported as recovered). Guard keys on `effective_rf() == 1`, not cluster
/// size (issue #53 review).
#[tokio::test]
async fn a_shutdown_rf1_in_memory_partition_on_a_multi_node_cluster_is_not_recovered() {
    use std::collections::BTreeMap;

    use openraft::BasicNode;

    use crate::raft::RaftPartition;

    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused-0".into(), "http://unused-1".into()],
        num_partitions: 4,
        replication_factor: 1,
    };
    assert!(!topology.is_single_node());
    assert_eq!(topology.effective_rf(), 1);
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node0 = build_server_in_memory(journals, topology);
    assert!(
        raft_log_dir_for(0).is_none(),
        "test requires in-memory mode"
    );

    let part0 = Arc::new(
        RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            node0.raft_transport(),
            None,
            false,
        )
        .await
        .expect("boot raft member on node 0"),
    );
    node0.raft_registry().insert(part0.clone());
    let mut members = BTreeMap::new();
    members.insert(0u64, BasicNode::new("http://unused-0".to_string()));
    part0
        .initialize(members)
        .await
        .expect("form sole-voter group");
    part0.raft.shutdown().await.expect("drive core to shutdown");
    assert!(part0.is_shutdown());

    assert!(
        !node0.recover_shutdown_partition(0).await,
        "an RF=1 in-memory partition must not be recovered onto an empty member"
    );
    let still = node0.raft_registry().get(0).expect("p0 still registered");
    assert!(
        Arc::ptr_eq(&still, &part0),
        "the dead core must not be swapped for an empty uninitialized member"
    );
}
/// Two served in-memory nodes hosting partition 0, node 0 leading, in the
/// given replication `mode` (quorum: 2 voters; leader-durable: voter +
/// learner). Shared by the #53 Shutdown-recovery tests.
async fn two_node_p0_group(
    mode: ReplicationMode,
) -> (
    ServerImpl,
    ServerImpl,
    Arc<crate::raft::RaftPartition>,
    Arc<crate::raft::RaftPartition>,
) {
    use std::collections::BTreeMap;

    use openraft::BasicNode;

    use crate::raft::RaftPartition;

    let l0 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 0");
    let p0 = l0.local_addr().expect("addr0").port();
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 1");
    let p1 = l1.local_addr().expect("addr1").port();
    let peers = vec![
        crate::test_peer_url::peer_url(p0),
        crate::test_peer_url::peer_url(p1),
    ];

    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 4,
            replication_factor: 2,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let mut node0 = build_node(0);
    let mut node1 = build_node(1);
    node0.replication_mode = mode;
    node1.replication_mode = mode;

    for (server, listener) in [(node0.clone(), l0), (node1.clone(), l1)] {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }

    // Host a 2-voter group for partition 0 on both nodes; node 0 leads.
    let part0 = Arc::new(
        RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            node0.raft_transport(),
            None,
            false,
        )
        .await
        .expect("boot raft member on node 0"),
    );
    node0.raft_registry().insert(part0.clone());
    let part1 = Arc::new(
        RaftPartition::bootstrap_member(
            1,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            node1.raft_transport(),
            None,
            false,
        )
        .await
        .expect("boot raft member on node 1"),
    );
    node1.raft_registry().insert(part1.clone());

    // Quorum: a 2-VOTER group. Leader-durable: node 0 is the sole voter and
    // node 1 a non-voting learner (ADR 0003), the shape that mode forms.
    let mut members = BTreeMap::new();
    members.insert(0u64, BasicNode::new(peers[0].clone()));
    if mode == ReplicationMode::Quorum {
        members.insert(1u64, BasicNode::new(peers[1].clone()));
    }
    part0.initialize(members).await.expect("form group");

    // Wait for node 0 to be the established leader.
    let mut leader_ok = false;
    for _ in 0..300 {
        if part0.raft.metrics().borrow().current_leader == Some(0) {
            leader_ok = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(leader_ok, "node 0 should win the initial election");
    if mode == ReplicationMode::LeaderDurable {
        part0
            .add_learner_blocking(1, BasicNode::new(peers[1].clone()))
            .await
            .expect("add node 1 as a learner");
    }
    (node0, node1, part0, part1)
}

/// #53 review: an in-memory QUORUM voter must never be rebuilt empty. With no
/// durable log to resume, the rebuilt member would rejoin as an amnesiac
/// voter — no log, no persisted vote — able to vote twice in a term or help
/// elect a stale replica and discard acknowledged writes. Recovery must
/// refuse and keep the dead core registered (loud, for an operator restart).
#[tokio::test]
async fn an_in_memory_quorum_voter_is_not_rebuilt_empty() {
    let (_node0, node1, part0, part1) = two_node_p0_group(ReplicationMode::Quorum).await;
    part1
        .raft
        .shutdown()
        .await
        .expect("drive the voter to shutdown");
    assert!(part1.is_shutdown(), "the voter's core reports Shutdown");

    assert!(
        !node1.recover_shutdown_partition(0).await,
        "an in-memory quorum voter must not be recovered onto an empty member"
    );
    let still = node1.raft_registry().get(0).expect("p0 still registered");
    assert!(
        Arc::ptr_eq(&still, &part1),
        "the dead voter must not be swapped for an empty member"
    );
    assert!(
        node1.recover_shutdown_partitions_once().await.is_empty(),
        "the supervisor pass must not recover it either"
    );

    part0.raft.shutdown().await.ok();
}

/// Serializes the tests that raise `nanobpm_raft_divergence_total` for
/// (p0, node 1) — see `a_diverged_follower_fail_stops_and_resyncs_from_the_leader`.
static DIVERGENCE_METRIC_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// ADR 0066 slice 5 (#1664) false-positive guard: no hosted member of
/// partitions `0..partitions` on `nodes` fail-stopped on a divergence, and
/// every two members that applied the same index carry the same chain.
fn assert_no_divergence(nodes: &[&ServerImpl], partitions: u64) {
    for p in 0..partitions {
        let mut by_index: std::collections::BTreeMap<u64, crate::raft::DigestClaim> =
            std::collections::BTreeMap::new();
        for (n, node) in nodes.iter().enumerate() {
            let Some(part) = node.raft_registry().get(p) else {
                continue;
            };
            assert!(
                part.divergence().is_none(),
                "false-positive divergence on node {n} p{p}: {:?}",
                part.divergence()
            );
            if let Some(claim) = part.digest_claim() {
                let seen = by_index.entry(claim.index).or_insert(claim);
                if seen.chain.comparable(&claim.chain) {
                    assert_eq!(
                        *seen, claim,
                        "node {n} p{p} chain disagrees at {}",
                        claim.index
                    );
                }
            }
        }
    }
}

/// Waits (bounded) until node's p0 member has applied at least the
/// leader's current applied index; returns whether it did.
async fn wait_follower_applied(node: &ServerImpl, leader: &crate::raft::RaftPartition) -> bool {
    let target = leader
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|l| l.index)
        .unwrap_or(0);
    for _ in 0..500 {
        let idx = node
            .raft_registry()
            .get(0)
            .and_then(|p| p.raft.metrics().borrow().last_applied.map(|l| l.index))
            .unwrap_or(0);
        if idx >= target {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    false
}

fn deploy_cmd(id: &str) -> Command {
    Command::DeployProcess(
        ProcessBuilder::new(id)
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .expect("valid process"),
    )
}

/// ADR 0066 slice 5 (#1664): a follower whose state DIVERGES from the
/// leader's is detected at the next digest point, fail-stops its apply
/// (never continuing on the diverged state), raises the operator metric,
/// and — via the recovery supervisor — resyncs from the leader as a fresh
/// receiver, after which its chain matches the leader's again (no false
/// positive after the resync).
#[tokio::test]
async fn a_diverged_follower_fail_stops_and_resyncs_from_the_leader() {
    // The divergence metric is process-global per (partition, node):
    // serialize every test that trips it so the exact-delta assertion
    // never counts a concurrent test's increment.
    let _metric = DIVERGENCE_METRIC_TESTS.lock().await;
    let (_node0, node1, part0, part1) = two_node_p0_group(ReplicationMode::LeaderDurable).await;
    part0
        .propose(deploy_cmd("d-1"), 1_000)
        .await
        .expect("deploy 1");
    assert!(
        wait_follower_applied(&node1, &part0).await,
        "follower catches up"
    );
    // The replicated digest cutover (#1692) re-bases every replica's chain
    // from genesis on the first entry proposed once the capability gates
    // open — which also wipes any perturbation injected before it. Inject
    // only AFTER the follower has applied the cutover, so the divergence
    // under test survives to the next digest point.
    let mut cut_over = false;
    for round in 0..50 {
        let last_cutover = part1
            .sm_engine()
            .with(|journal| {
                journal
                    .raft_applied()
                    .and_then(|(_, state)| nano_server_storage::digest::entry_digest_of(&state))
            })
            .await;
        if last_cutover.is_some_and(|d| d.cutover) {
            cut_over = true;
            break;
        }
        part0
            .propose(deploy_cmd(&format!("warm-{round}")), 1_000)
            .await
            .expect("warm-up deploy");
        assert!(
            wait_follower_applied(&node1, &part0).await,
            "follower catches up"
        );
    }
    assert!(cut_over, "the replicated digest cutover is committed");
    // Healthy replicas agree on the chain: no false positive so far.
    assert!(part1.divergence().is_none());
    assert_eq!(part0.digest_claim(), part1.digest_claim(), "chains agree");
    let before = nano_server_storage::metrics::raft_divergence_count(0, 1);

    // Inject the divergence on the FOLLOWER only (test hook): its chain
    // now differs from the leader's from the next entry on.
    part1
        .sm_engine()
        .with(|journal| journal.perturb_chain_for_test())
        .await;
    // Entry A folds from the perturbed chain on the follower; entry B
    // carries the leader's claim for A, so the follower detects it there.
    part0
        .propose(deploy_cmd("d-2"), 2_000)
        .await
        .expect("deploy A");
    part0
        .propose(deploy_cmd("d-3"), 3_000)
        .await
        .expect("deploy B");

    let mut stopped = false;
    for _ in 0..500 {
        if part1.is_shutdown() {
            stopped = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(stopped, "the diverged follower must fail-stop its apply");
    let d = part1.divergence().expect("divergence latched");
    assert!(d.detected_at > d.index, "detected at a later entry: {d}");
    assert_ne!(d.leader, d.local);
    assert_eq!(
        nano_server_storage::metrics::raft_divergence_count(0, 1),
        before + 1,
        "the operator-visible divergence metric is raised"
    );
    assert!(
        part0.divergence().is_none(),
        "the leader never diverges on its own claims"
    );

    // Resync: the supervisor rebuilds the member fresh from the leader.
    let recovered = node1.recover_shutdown_partitions_once().await;
    assert!(
        recovered.contains(&0),
        "diverged partition is resynced: {recovered:?}"
    );
    let rebuilt = node1.raft_registry().get(0).expect("node 1 hosts p0");
    assert!(!rebuilt.is_shutdown());
    assert!(
        rebuilt.divergence().is_none(),
        "the resynced member starts clean"
    );

    part0
        .propose(deploy_cmd("d-4"), 4_000)
        .await
        .expect("deploy after resync");
    part0
        .propose(deploy_cmd("d-5"), 5_000)
        .await
        .expect("deploy after resync");
    assert!(
        wait_follower_applied(&node1, &part0).await,
        "resynced follower catches up"
    );
    let rebuilt = node1.raft_registry().get(0).expect("node 1 hosts p0");
    assert!(!rebuilt.is_shutdown(), "no false positive after the resync");
    assert!(rebuilt.divergence().is_none());
    assert_eq!(
        part0.digest_claim(),
        rebuilt.digest_claim(),
        "the resynced follower's chain matches the leader's"
    );

    part0.raft.shutdown().await.ok();
    rebuilt.raft.shutdown().await.ok();
}

/// #1664 review: a diverged follower is never PROMOTED (e.g. by the
/// leader-durable recovery tick after its incumbent vanishes) — promotion
/// would rebuild from its own diverged lineage and drop the latch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_diverged_follower_is_never_promoted() {
    // Latch a divergence on the OWNING node's member with a still-healthy
    // engine: without the promotion guard, `retire_and_resolve_engine`
    // would carry that engine into a fresh leader with no latch.
    let (node0, _node1, part0, _part1) = two_node_p0_group(ReplicationMode::LeaderDurable).await;
    part0
        .propose(deploy_cmd("d-1"), 1_000)
        .await
        .expect("deploy 1");
    let chain = nano_server_storage::digest::ChainDigest::genesis(0);
    part0.latch_divergence_for_test(crate::raft::Divergence {
        index: 1,
        detected_at: 2,
        leader: chain,
        local: chain,
    });
    part0.raft.shutdown().await.ok();

    node0.promote_partition(0, 1).await;

    let cur = node0
        .raft_registry()
        .get(0)
        .expect("partition still registered");
    assert!(
        Arc::ptr_eq(&cur, &part0) && cur.divergence().is_some(),
        "promotion must not replace the latched, fail-stopped core"
    );
    assert!(!node0.i_lead_raft(0), "a diverged member must never lead");
}

/// #1664 review: a diverged quorum VOTER is never resynced onto an empty
/// volatile log (that would hand the group an amnesiac voter that lost its
/// persisted vote/log); recovery fails closed and leaves it down.
#[tokio::test]
async fn a_diverged_quorum_voter_is_not_rebuilt_empty() {
    // The divergence metric is process-global per (partition, node):
    // serialize every test that trips it so the exact-delta assertion
    // never counts a concurrent test's increment.
    let _metric = DIVERGENCE_METRIC_TESTS.lock().await;
    let (_node0, node1, part0, part1) = two_node_p0_group(ReplicationMode::Quorum).await;
    part0
        .propose(deploy_cmd("q-1"), 1_000)
        .await
        .expect("deploy 1");
    assert!(wait_follower_applied(&node1, &part0).await, "caught up");
    part1
        .sm_engine()
        .with(|journal| journal.perturb_chain_for_test())
        .await;
    part0.propose(deploy_cmd("q-2"), 2_000).await.ok();
    part0.propose(deploy_cmd("q-3"), 3_000).await.ok();
    let mut stopped = false;
    for _ in 0..500 {
        if part1.is_shutdown() {
            stopped = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(stopped, "the diverged voter must fail-stop");
    assert!(part1.divergence().is_some());
    let recovered = node1.recover_shutdown_partitions_once().await;
    assert!(
        !recovered.contains(&0),
        "a diverged quorum voter must not be rebuilt empty: {recovered:?}"
    );
    let still = node1.raft_registry().get(0).expect("node 1 hosts p0");
    assert!(still.is_shutdown(), "left down for the operator");
    part0.raft.shutdown().await.ok();
}

/// Issue #53: a partition whose Raft core enters `Shutdown` must be
/// auto-recovered in place (rebuilt in the registry so it rejoins its group),
/// not left dead until a manual process restart.
///
/// Two served nodes host partition 0 in leader-durable mode (node 0 the sole
/// voter and leader, node 1 a disposable learner; an in-memory quorum voter
/// is refused instead, see `an_in_memory_quorum_voter_is_not_rebuilt_empty`).
/// The follower (node 1) core is driven to `Shutdown` (a graceful `shutdown()`
/// terminates the core, which reports `ServerState::Shutdown` — the same
/// terminal state a `Fatal` storage error produces). Before the fix the
/// partition stays dead forever: `applied` freezes and the registry keeps the
/// corpse. The recovery supervisor must rebuild it so it catches back up and
/// applies new entries.
#[tokio::test]
async fn a_shutdown_partition_is_auto_recovered_in_place() {
    let (_node0, node1, part0, part1) = two_node_p0_group(ReplicationMode::LeaderDurable).await;

    // Commit one entry so the group has real state the follower must re-attain.
    let proc = ProcessBuilder::new("survives-recovery")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    part0
        .propose(Command::DeployProcess(proc), 1_000)
        .await
        .expect("propose deploy via the leader");

    // Drive the FOLLOWER (node 1) core into Shutdown. A graceful shutdown
    // terminates the RaftCore, which reports `ServerState::Shutdown` — the
    // same terminal state an unrecoverable `Fatal` storage error produces.
    assert!(!part1.is_shutdown(), "follower starts healthy");
    part1
        .raft
        .shutdown()
        .await
        .expect("drive follower to shutdown");
    // The registry still holds the (now-dead) member; it reads Shutdown.
    let reg_part = node1.raft_registry().get(0).expect("node 1 hosts p0");
    assert!(
        reg_part.is_shutdown(),
        "the hosted member reports Shutdown after its core terminated"
    );

    // The defect: without recovery the partition stays dead. The supervisor
    // pass must rebuild it. Run one deterministic recovery pass on node 1.
    let recovered = node1.recover_shutdown_partitions_once().await;
    assert!(
        recovered.contains(&0),
        "the shutdown partition must be recovered in place, got {recovered:?}"
    );

    // The rebuilt member is live (not Shutdown) and registered.
    let rebuilt = node1.raft_registry().get(0).expect("node 1 still hosts p0");
    assert!(
        !rebuilt.is_shutdown(),
        "the rebuilt member is a live core, not Shutdown"
    );

    // Proof of recovery: the leader commits a NEW entry after the rebuild and
    // the rebuilt follower catches up and applies it (it rejoins the group and
    // backfills from the leader). This is the real acceptance signal — the
    // partition is no longer stranded.
    let proc2 = ProcessBuilder::new("post-recovery")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    part0
        .propose(Command::DeployProcess(proc2), 2_000)
        .await
        .expect("propose a post-recovery deploy via the leader");
    let target = part0
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|l| l.index)
        .unwrap_or(0);

    let mut caught_up = false;
    for _ in 0..500 {
        let idx = node1
            .raft_registry()
            .get(0)
            .and_then(|p| p.raft.metrics().borrow().last_applied.map(|l| l.index))
            .unwrap_or(0);
        if idx >= target {
            caught_up = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        caught_up,
        "the rebuilt follower must catch up to the leader's applied index {target}"
    );

    // And the recovered member applied BOTH processes (no state lost across
    // the rebuild — the leader backfilled the pre-shutdown entry too).
    let dump = node1
        .engine_handle_for(0)
        .expect("node 1 has a p0 engine")
        .with(|j| format!("{:?}", j.state()))
        .await;
    assert!(
        dump.contains("survives-recovery") && dump.contains("post-recovery"),
        "the recovered follower holds both the pre- and post-recovery deployments"
    );

    part0.raft.shutdown().await.ok();
    if let Some(p) = node1.raft_registry().get(0) {
        p.raft.shutdown().await.ok();
    }
}

/// #1473 (review): legacy multi-partition durable recovery fails CLOSED with
/// a typed, operator-actionable error — its `RaftEntryApplied` records have
/// no partition attribution, so a partition is never guessed. A
/// single-partition legacy journal (every record is `p`'s) is allowed.
#[test]
fn legacy_multi_partition_recovery_fails_closed_with_a_typed_error() {
    let err = check_legacy_recovery_attribution(1, 4).expect_err("multi-partition refused");
    let typed = err
        .get_ref()
        .and_then(|e| e.downcast_ref::<LegacyRecoveryAttributionError>())
        .expect("the refusal is the typed attribution error");
    assert_eq!((typed.partition, typed.num_partitions), (1, 4));
    assert!(err.to_string().contains("Operator action"));
    check_legacy_recovery_attribution(0, 1).expect("single-partition legacy is attributable");
}

/// #1473 (defect 4): a rebuild must never reuse the predecessor's FENCED
/// journal. When a replica fails closed on a committed Raft entry
/// (`abort_raft_entry` sets the journal's fence, #1405), its engine may hold
/// the entry's partial, non-durable effects and every later apply is
/// refused. Rebuilding the core over that same fenced journal would strand
/// the partition even after the environmental fault heals. The rebuild must
/// instead reconstruct the engine from authoritative durable state — here,
/// a fresh replica the leader backfills — so the recovered partition applies
/// new entries again, all without a process restart.
#[tokio::test]
async fn a_fenced_predecessor_journal_is_rebuilt_not_reused() {
    let (_node0, node1, part0, part1) = two_node_p0_group(ReplicationMode::LeaderDurable).await;

    // Commit one entry so the group has real state.
    let proc = ProcessBuilder::new("pre-fence")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    part0
        .propose(Command::DeployProcess(proc), 1_000)
        .await
        .expect("propose deploy via the leader");

    // Fence the FOLLOWER's replica journal (the #1405 abort path), then
    // drive its core to Shutdown — the state the #53 supervisor recovers.
    // The fixture boots the member with an ad-hoc engine, so register it as
    // the partition's replica engine first — that is the handle the rebuild
    // path inspects and (because it is fenced) replaces.
    let replica = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    node1
        .raft_replicas
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(0, replica);
    let replica = node1.engine_handle_for(0).expect("node 1 has a p0 engine");
    replica.with(|j| j.abort_raft_entry()).await;
    let fenced = replica.with(|j| j.is_fenced()).await;
    assert!(fenced, "the replica journal is fenced after the abort");
    part1
        .raft
        .shutdown()
        .await
        .expect("drive the fenced follower to shutdown");

    // Recover. The predecessor's journal is fenced, so the rebuild must NOT
    // reuse it — it reconstructs the engine (a fresh replica the leader
    // backfills) instead.
    let recovered = node1.recover_shutdown_partitions_once().await;
    assert!(
        recovered.contains(&0),
        "the fenced shutdown partition must be recovered, got {recovered:?}"
    );

    // The recovered partition's engine is UNFENCED (reconstructed, not the
    // reused fenced one) — it can apply again.
    let engine = node1.engine_handle_for(0).expect("node 1 has a p0 engine");
    let still_fenced = engine.with(|j| j.is_fenced()).await;
    assert!(
        !still_fenced,
        "the recovered partition's engine must be reconstructed unfenced, not the reused fenced journal"
    );

    // Proof of recovery: the leader commits a NEW entry after the rebuild and
    // the recovered follower applies it — impossible had the fenced journal
    // been reused (every apply would be refused).
    let proc2 = ProcessBuilder::new("post-heal")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    part0
        .propose(Command::DeployProcess(proc2), 2_000)
        .await
        .expect("propose a post-recovery deploy via the leader");
    let target = part0
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|l| l.index)
        .unwrap_or(0);
    let mut caught_up = false;
    for _ in 0..500 {
        let idx = node1
            .raft_registry()
            .get(0)
            .and_then(|p| p.raft.metrics().borrow().last_applied.map(|l| l.index))
            .unwrap_or(0);
        if idx >= target {
            caught_up = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        caught_up,
        "the recovered (previously fenced) follower must apply new entries, target {target}"
    );

    part0.raft.shutdown().await.ok();
    if let Some(p) = node1.raft_registry().get(0) {
        p.raft.shutdown().await.ok();
    }
}

/// #1473 (defect 1): a rebuild must never reuse a DEAD engine actor's handle.
/// `DeepthiHandle::with` still queues work onto a dead actor's mailbox, but no
/// consumer drains it, so a successor that restores a snapshot or replays
/// commands through the handle would wait forever for a reply — hanging the
/// serial recovery pass for every other partition. The rebuild must detect
/// the dead actor and reconstruct the engine (a fresh replica the leader
/// backfills) instead of reusing the corpse.
#[tokio::test]
async fn a_dead_predecessor_engine_actor_is_rebuilt_not_reused() {
    let (_node0, node1, part0, part1) = two_node_p0_group(ReplicationMode::LeaderDurable).await;

    // Commit one entry so the group has real state the follower re-attains.
    let proc = ProcessBuilder::new("survives-dead-actor")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    part0
        .propose(Command::DeployProcess(proc), 1_000)
        .await
        .expect("propose deploy via the leader");

    // Register a replica engine for p0 on node 1, then KILL its actor thread
    // (a panicking command unwinds the single writer; its `AliveGuard` clears
    // `alive`). The handle still enqueues — the defect — but nothing drains.
    let replica = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    node1
        .raft_replicas
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(0, replica.clone());
    replica.spawn_job(|_journal| panic!("kill the engine actor"));
    // Wait (bounded) for the actor to report dead.
    let mut dead = false;
    for _ in 0..300 {
        if !replica.is_alive() {
            dead = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(dead, "the engine actor thread died");
    part1
        .raft
        .shutdown()
        .await
        .expect("drive the follower core to shutdown");

    // Recover. The predecessor's engine actor is dead, so the rebuild must
    // NOT reuse its handle (that would hang); it reconstructs a fresh engine.
    // Crucially this RETURNS (bounded) rather than hanging the recovery pass.
    let recovered = node1.recover_shutdown_partitions_once().await;
    assert!(
        recovered.contains(&0),
        "the shutdown partition with a dead engine actor must be recovered, got {recovered:?}"
    );

    // The recovered partition's engine is a LIVE actor (a fresh one), able to
    // answer commands.
    let engine = node1.engine_handle_for(0).expect("node 1 has a p0 engine");
    assert!(
        engine.is_alive(),
        "the recovered partition's engine must be a live actor, not the reused corpse"
    );

    // Proof of recovery: a new entry proposed via the leader is applied by
    // the recovered follower.
    let proc2 = ProcessBuilder::new("post-dead-actor")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    part0
        .propose(Command::DeployProcess(proc2), 2_000)
        .await
        .expect("propose a post-recovery deploy via the leader");
    let target = part0
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|l| l.index)
        .unwrap_or(0);
    let mut caught_up = false;
    for _ in 0..500 {
        let idx = node1
            .raft_registry()
            .get(0)
            .and_then(|p| p.raft.metrics().borrow().last_applied.map(|l| l.index))
            .unwrap_or(0);
        if idx >= target {
            caught_up = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        caught_up,
        "the recovered follower (dead actor replaced) must apply new entries, target {target}"
    );

    part0.raft.shutdown().await.ok();
    if let Some(p) = node1.raft_registry().get(0) {
        p.raft.shutdown().await.ok();
    }
}

/// Defect-class guard (issue #53 follow-through): rebuilding a follower as a
/// fresh receiver reverts its local log, and the leader's replication
/// progress must NOT panic on that reversion (openraft's
/// `follower log reversion is not allowed` guard, loosened via the
/// `loosen-follower-log-revert` feature). Before the loosening, recovering one
/// partition cascaded into the LEADER's death (a `Panicked` Fatal) — turning
/// a single-partition failure into a two-partition outage. This drives the
/// exact reversion and asserts the leader survives and keeps serving.
#[tokio::test]
async fn the_leader_survives_a_rebuilt_followers_log_reversion() {
    let (_node0, node1, part0, part1) = two_node_p0_group(ReplicationMode::LeaderDurable).await;

    // Commit several entries so the follower has a non-trivial log to revert.
    for i in 0..3u64 {
        let proc = ProcessBuilder::new(format!("p{i}"))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .expect("valid process");
        part0
            .propose(Command::DeployProcess(proc), 1_000 + i)
            .await
            .expect("propose");
    }
    // The follower must genuinely hold these entries (the leader's progress
    // records a non-zero `matching` for it), or the rebuild below is no
    // reversion at all. A bounded metrics-watch barrier, not a sleep loop.
    let leader_idx = part0.raft.metrics().borrow().last_applied.map(|l| l.index);
    part1
        .raft
        .wait(Some(std::time::Duration::from_secs(10)))
        .applied_index_at_least(leader_idx, "follower catches up before the rebuild")
        .await
        .expect("the follower applies the leader's entries before it is rebuilt");

    // Rebuild the follower as a fresh receiver (empty log) — the reversion.
    node1.recover_shutdown_partitions_once().await; // no-op: not shutdown
    part1.raft.shutdown().await.ok();
    assert!(
        node1.recover_shutdown_partition(0).await,
        "rebuild follower"
    );

    // The leader commits MORE entries against the reverted follower. Without
    // the loosened guard this panics the leader core; with it the leader
    // re-syncs the follower and keeps serving.
    let proc = ProcessBuilder::new("after-revert")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    part0
        .propose(Command::DeployProcess(proc), 9_000)
        .await
        .expect("the leader survives the follower's log reversion and keeps serving");
    // In leader-durable mode the sole voter commits alone, so the proposal
    // returning proves nothing about the reversion. Wait until the REBUILT
    // follower has applied the new entry: that requires the leader to have
    // replicated to it, meeting its reverted (empty) log and re-syncing it,
    // which is exactly the path the loosened guard handles.
    let after_idx = part0.raft.metrics().borrow().last_applied.map(|l| l.index);
    node1
        .raft_registry()
        .get(0)
        .expect("node 1 hosts the rebuilt member")
        .raft
        .wait(Some(std::time::Duration::from_secs(10)))
        .applied_index_at_least(after_idx, "rebuilt follower re-syncs")
        .await
        .expect("the rebuilt follower re-syncs from the leader after its log reversion");
    assert!(
        !part0.is_shutdown(),
        "the leader core must not panic/Shutdown on a rebuilt follower's log reversion"
    );

    part0.raft.shutdown().await.ok();
    if let Some(p) = node1.raft_registry().get(0) {
        p.raft.shutdown().await.ok();
    }
}

/// #1657 / ADR 0066: cluster-variable writes fail closed on the untagged
/// multi-partition legacy journal with a 503 naming the mode and remedy;
/// single-partition legacy, segmented and in-memory runs are unaffected.
#[test]
fn cluster_variable_writes_refused_on_untagged_multi_partition_journal() {
    let (status, msg) =
        check_cluster_variable_journal_mode(true, 3).expect_err("untagged multi-partition refused");
    assert_eq!(status, 503);
    assert!(msg.contains("NANOBPMN_JOURNAL_SEGMENTED=0"), "{msg}");
    assert!(msg.contains("single-partition"), "{msg}");
    check_cluster_variable_journal_mode(true, 1).expect("single-partition legacy ok");
    check_cluster_variable_journal_mode(false, 3).expect("segmented / in-memory ok");
}

#[test]
fn raft_refuses_unsegmented_journal() {
    // #1405: a Raft node on the legacy unsegmented journal fails at startup.
    let err = check_raft_journal_mode(true, false).expect_err("raft + unsegmented refused");
    assert!(err.contains("NANOBPMN_JOURNAL_SEGMENTED"), "{err}");
    assert!(check_raft_journal_mode(true, true).is_ok());
    assert!(check_raft_journal_mode(false, false).is_ok());
    assert!(check_raft_journal_mode(false, true).is_ok());
}

#[test]
fn boot_offheap_reconcile_is_disabled_under_raft() {
    // #1387: Raft startup must leave unresolved spilled orphans flagged.
    assert!(!boot_offheap_reconcile_allowed(true));
    assert!(boot_offheap_reconcile_allowed(false));
}

#[test]
fn boot_backoff_rearm_waits_for_raft_recovery() {
    // #933 review: under Raft the spawn-time scan would race the snapshot
    // restore in `raft_bootstrap`, which re-arms the wakes itself instead.
    assert!(!boot_backoff_rearm_at_spawn(true));
    assert!(boot_backoff_rearm_at_spawn(false));
}

#[tokio::test]
async fn raft_bootstrap_forms_every_group_and_elects_leaders_across_two_nodes() {
    // L2a: the env-gated startup orchestration. Two served nodes (RF=2, so
    // each replicates all 4 partitions) run `raft_bootstrap`; afterwards every
    // partition must have formed its group and elected its owner as leader —
    // entirely over the Falcon protocol, with the multi-process startup race
    // (a peer still booting when initialize runs) absorbed by retry.
    use crate::raft::RaftPartition;

    let l0 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 0");
    let p0 = l0.local_addr().expect("addr0").port();
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 1");
    let p1 = l1.local_addr().expect("addr1").port();
    let peers = vec![
        crate::test_peer_url::peer_url(p0),
        crate::test_peer_url::peer_url(p1),
    ];

    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 4,
            replication_factor: 2,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let node0 = build_node(0);
    let node1 = build_node(1);

    for (server, listener) in [(node0.clone(), l0), (node1.clone(), l1)] {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }

    // Both nodes bootstrap concurrently — exactly as the two `main()`s would.
    tokio::join!(node0.raft_bootstrap(), node1.raft_bootstrap());

    // Each node hosts a member for all 4 partitions (RF=2, 2 nodes).
    for (node, who) in [(&node0, 0u32), (&node1, 1u32)] {
        for p in 0..4u64 {
            assert!(
                node.raft_registry().get(p).is_some(),
                "node {who} should host a member for partition {p}"
            );
        }
    }

    // Every partition's owner becomes its leader, observed via that owner's
    // hosted member — the whole 4-group cluster converged over the wire.
    let leader_of = |node: &ServerImpl, p: u64| -> Option<u64> {
        node.raft_registry()
            .get(p)
            .and_then(|part: Arc<RaftPartition>| part.raft.metrics().borrow().current_leader)
    };
    for p in 0..4u64 {
        let owner = p % 2; // owner_of(p) for 2 nodes
        let owner_node = if owner == 0 { &node0 } else { &node1 };
        let mut elected = false;
        for _ in 0..400 {
            if leader_of(owner_node, p) == Some(owner) {
                elected = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            elected,
            "partition {p} did not elect its owner (node {owner}) as leader"
        );
    }

    // Clean up every hosted group on both nodes.
    for node in [&node0, &node1] {
        for p in 0..4u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test]
async fn raft_routed_create_and_complete_commit_via_quorum_across_two_nodes() {
    // L2b: client writes route through the partition leader's Raft log and
    // commit via QUORUM (RF=2, so both nodes must ack). A create + complete
    // submitted to node 0 replicate to node 1 and apply on the leader's engine
    // actor (the same actor the server serves reads from). Node 1 hosts a
    // dedicated replica engine actor for node 0's partitions so it can apply
    // the replicated log.
    use crate::raft::RaftPartition;

    let l0 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 0");
    let p0 = l0.local_addr().expect("addr0").port();
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 1");
    let p1 = l1.local_addr().expect("addr1").port();
    let peers = vec![
        crate::test_peer_url::peer_url(p0),
        crate::test_peer_url::peer_url(p1),
    ];

    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 4,
            replication_factor: 2,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let node0 = build_node(0);
    let node1 = build_node(1);

    // A service-task process (parks at the job), deployed once the groups
    // are formed.
    let proc = ProcessBuilder::new("intake")
        .start_event("start")
        .service_task("work", "do-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert("intake".to_string(), "intake.bpmn".to_string());
    for (server, listener) in [(node0.clone(), l0), (node1.clone(), l1)] {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }

    // Both nodes bootstrap (building follower replica engine actors) and
    // form every group over the Falcon protocol.
    tokio::join!(node0.raft_bootstrap(), node1.raft_bootstrap());

    // Wait until node 0 leads its owned partitions (0 & 2).
    let leads = |node: &ServerImpl, p: u64, who: u64| -> bool {
        node.raft_registry()
            .get(p)
            .and_then(|part: Arc<RaftPartition>| part.raft.metrics().borrow().current_leader)
            == Some(who)
    };
    for p in [0u64, 2] {
        let mut ok = false;
        for _ in 0..400 {
            if leads(&node0, p, 0) {
                ok = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(ok, "node 0 must lead partition {p}");
    }
    // Deploy through partition 0's Raft log (#2224): node 1's replica of
    // partition 0 folds it from the log, its owned partitions get it
    // through the peer broadcast.
    node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy through partition 0's leader");

    // Drive a create through node 0. The create replicates to node 1 and
    // commits via quorum (the registry is populated, so the write path routes
    // through Raft — no env needed in tests).
    let create = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await;
    let (instance_key, completed) = match create {
        Ok(v) => v,
        Err(e) => {
            panic!("raft-routed create should commit via quorum, got {e:?}");
        }
    };
    assert!(!completed, "instance parks at the service task");
    let part = nanobpmn_engine_core::partition_of(instance_key);
    assert!(
        part == 0 || part == 2,
        "create lands on a node-0 partition (got {part})"
    );

    // The committed instance is materialized on the leader's engine actor.
    let present = node0
        .engine
        .local_for_partition(part)
        .expect("leader owns the partition")
        .with(move |journal| {
            journal
                .engine()
                .state()
                .instances
                .contains_key(&instance_key)
        })
        .await;
    assert!(present, "the committed instance is visible on the leader");

    // Activate the parked job locally, then complete it through the Raft log.
    let mut job_key = None;
    for _ in 0..50 {
        let jobs = node0
            .activate_for_stream("do-work", "w", 10, 60_000, None)
            .await;
        if let Some(j) = jobs.into_iter().next() {
            job_key = Some(j.job_key.0.parse::<u64>().expect("numeric job key"));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let job_key = job_key.expect("the parked job activates on the leader");

    let commit = node0
        .complete_job_for_stream(job_key, Default::default(), None, None)
        .await
        .expect("raft-routed complete commits via quorum");
    commit.wait().await;

    // Re-completing the same job is rejected THROUGH the Raft log, proving the
    // first completion mutated the leader's durable state via propose().
    let err = match node0
        .complete_job_for_stream(job_key, Default::default(), None, None)
        .await
    {
        Ok(_) => panic!("re-complete of a completed job must be rejected"),
        Err(e) => e,
    };
    assert!(
        err.0 == 404 || err.0 == 409,
        "re-complete should be a 404/409, got {err:?}"
    );

    for node in [&node0, &node1] {
        for p in 0..4u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test]
async fn a_raft_routed_complete_converges_the_follower_replica_actor() {
    raft_job_completion_converges(false, false, ActivationPolicy::Always).await;
}

const LEASE_ACTIVATION_POLICIES: [ActivationPolicy; 4] = [
    ActivationPolicy::Always,
    ActivationPolicy::LeaderLocal,
    ActivationPolicy::Digest,
    ActivationPolicy::Auto,
];

#[tokio::test]
async fn leased_rest_completion_converges_with_same_type_soft_activations() {
    for policy in LEASE_ACTIVATION_POLICIES {
        raft_job_completion_converges(true, true, policy).await;
    }
}

#[tokio::test]
async fn unleased_agent_registration_preserves_replicated_activation_context() {
    for policy in LEASE_ACTIVATION_POLICIES {
        raft_job_completion_converges(false, true, policy).await;
    }
}

async fn raft_job_completion_converges(
    with_lease: bool,
    agent_registration: bool,
    policy: ActivationPolicy,
) {
    // s3-failover correctness: because activation is now a LOGGED command, the
    // follower's replica engine actor locks the job in lockstep, so a later
    // replicated `CompleteJob` applies cleanly there too and the instance
    // COMPLETES on the follower — not stuck parked at the service task (the
    // pre-fix divergence, where the follower swallowed `JobNotActivated`).
    use crate::raft::RaftPartition;

    let l0 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 0");
    let p0 = l0.local_addr().expect("addr0").port();
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 1");
    let p1 = l1.local_addr().expect("addr1").port();
    let peers = vec![
        crate::test_peer_url::peer_url(p0),
        crate::test_peer_url::peer_url(p1),
    ];

    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 4,
            replication_factor: 2,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let mut node0 = build_node(0);
    let mut node1 = build_node(1);
    node0.activation_policy = policy;
    node1.activation_policy = policy;

    let proc = ProcessBuilder::new("intake")
        .start_event("start")
        .agent_task(
            "work",
            "do-work",
            nanobpmn_engine_core::AgentType::AiAgentTask,
        )
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid process");
    let soft_proc = ProcessBuilder::new("soft-intake")
        .start_event("start")
        .service_task("work", "do-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut names = std::collections::HashMap::new();
    names.insert("intake".to_string(), "intake.bpmn".to_string());
    names.insert("soft-intake".to_string(), "soft-intake.bpmn".to_string());

    for (server, listener) in [(node0.clone(), l0), (node1.clone(), l1)] {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    tokio::join!(node0.raft_bootstrap(), node1.raft_bootstrap());

    let leads = |node: &ServerImpl, p: u64, who: u64| -> bool {
        node.raft_registry()
            .get(p)
            .and_then(|part: Arc<RaftPartition>| part.raft.metrics().borrow().current_leader)
            == Some(who)
    };
    for p in [0u64, 2] {
        let mut ok = false;
        for _ in 0..400 {
            if leads(&node0, p, 0) {
                ok = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(ok, "node 0 must lead partition {p}");
    }
    // Deploy through partition 0's Raft log once the groups are formed
    // (#2224): node 1's replica of partition 0 folds it from the log, its
    // owned partitions get it through the peer broadcast.
    node0
        .deploy_resources_locally(
            vec![proc, soft_proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy through partition 0's leader");

    let (mut instance_key, _completed) = node0
        .create_for_stream(
            Some(
                if agent_registration {
                    "soft-intake"
                } else {
                    "intake"
                }
                .into(),
            ),
            None,
            Default::default(),
        )
        .await
        .expect("raft-routed create commits");
    let part = nanobpmn_engine_core::partition_of(instance_key);
    if agent_registration {
        let soft = node0
            .activate_for_stream("do-work", "soft", 1, 60_000, None)
            .await;
        assert_eq!(soft.len(), 1);
        let created = node0
            .raft
            .get(part)
            .unwrap()
            .propose_result(Command::create_instance("intake"), now_millis())
            .await
            .unwrap();
        instance_key = created
            .events
            .iter()
            .find_map(|event| match event {
                Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                _ => None,
            })
            .unwrap();
    }

    // Grab the follower's replica engine actor up front so we can watch it
    // apply each replicated command in lockstep.
    let replica = {
        let map = node1.raft_replicas.lock().unwrap();
        map.get(&part).cloned()
    }
    .expect("node 1 hosts a replica engine actor for the leader's partition");

    // Phase 1: the create must replicate and apply on the follower, parking
    // the instance at the service task. It stays parked until we activate +
    // complete below, so this reliably observes it present before eviction.
    let mut saw_parked = false;
    for _ in 0..400 {
        if replica
            .with(move |journal| journal.engine().instance(instance_key).is_some())
            .await
        {
            saw_parked = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        saw_parked,
        "the follower replica applied the create and parked the instance"
    );

    // Activate through the leader (a LOGGED ActivateJobs), then complete.
    let mut job_key = None;
    let mut lease_token = None;
    let mut element_instance_key = None;
    let mut activation_deadline = 0;
    for _ in 0..50 {
        let jobs = node0
            .activate_for_stream_with_lease(
                "do-work",
                "w",
                10,
                if agent_registration { 1 } else { 60_000 },
                None,
                with_lease,
            )
            .await;
        if let Some(j) = jobs.into_iter().next() {
            activation_deadline = j.deadline as u64;
            element_instance_key = Some(j.element_instance_key);
            lease_token = match j.job_lease_token {
                types::Nullable::Present(token) => Some(token),
                _ => None,
            };
            job_key = Some(j.job_key.0.parse::<u64>().expect("numeric job key"));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let job_key = job_key.expect("the parked job activates on the leader");
    if agent_registration {
        assert_eq!(lease_token.is_some(), with_lease);
        let expected = lease_token.clone();
        let mut replicated = false;
        for _ in 0..400 {
            let expected = expected.clone();
            if replica
                .with(move |journal| {
                    journal.state().jobs.get(&job_key).is_some_and(|job| {
                        job.lease_token == expected
                            && job.state == nanobpmn_engine_core::JobState::Activated
                    })
                })
                .await
            {
                replicated = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            replicated,
            "leased activation selects the same job on every replica despite soft locks"
        );
        let creation = serde_json::from_value(serde_json::json!({
            "elementInstanceKey": element_instance_key,
            "jobKey": job_key.to_string(), "jobLease": lease_token.clone().unwrap_or_default(),
            "history": [{
                "historyItemId":"configuration", "loopIteration":1,
                "role":"CONFIGURATION", "content":[], "producedAt":"2026-01-01T00:00:00Z",
                "model":"model", "provider":"provider",
                "systemPrompt":[{"contentType":"TEXT","text":"prompt"}]
            }]
        }))
        .unwrap();
        let apis::agent_instance::CreateAgentInstanceResponse::Status200_TheAgentInstanceWasCreated(
            created,
        ) = node1.create_agent_instance_impl(&creation).await.unwrap()
        else {
            panic!("expected agent registration");
        };
        let agent_key: Key = created.agent_instance_key.0.parse().unwrap();
        let mut agent_replicated = false;
        for _ in 0..400 {
            if replica
                .with(move |journal| journal.agent_instance_ownership(agent_key).is_some())
                .await
            {
                agent_replicated = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            agent_replicated,
            "explicit agent registration must replicate its minted keys"
        );
        while now_millis() < activation_deadline {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        node0
            .tick_partition_via_raft(part, now_millis(), true)
            .await;
        let mut expired = false;
        for _ in 0..400 {
            if replica
                .with(move |journal| {
                    journal
                        .engine()
                        .job(job_key)
                        .is_some_and(|job| job.state == nanobpmn_engine_core::JobState::Created)
                        && journal
                            .instance(instance_key)
                            .and_then(|instance| instance.agent_history.get(&agent_key))
                            .is_some_and(|history| {
                                history.len() == 1
                                    && history.iter().all(|record| {
                                        record.commit_status
                                            == agent_model::AgentHistoryCommitStatus::Pending
                                    })
                            })
                })
                .await
            {
                expired = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            expired,
            "expiry must release the lock and preserve pending history on every replica under {policy:?}"
        );
        let mut reactivated = node0
            .activate_for_stream_with_lease("do-work", "next-worker", 10, 60_000, None, with_lease)
            .await;
        let renewed = reactivated
            .iter_mut()
            .find(|job| job.job_key.0 == job_key.to_string())
            .unwrap();
        let renewed_token = match &renewed.job_lease_token {
            types::Nullable::Present(token) => Some(token.clone()),
            _ => None,
        };
        if with_lease {
            assert_ne!(renewed_token, lease_token);
        }
        lease_token = renewed_token;
        let update = serde_json::from_value(serde_json::json!({
            "elementInstanceKey":renewed.element_instance_key,
            "jobKey":job_key.to_string(),"jobLease":lease_token.clone().unwrap_or_default(),
            "status":"THINKING","history":[{
                "historyItemId":"attempt-2","loopIteration":1,"role":"USER",
                "content":[{"contentType":"TEXT","text":"next attempt"}],
                "producedAt":"2026-01-01T00:00:00Z"
            }]
        }))
        .unwrap();
        assert!(matches!(node1.update_agent_instance_impl(
                &models::UpdateAgentInstancePathParams { agent_instance_key:agent_key.to_string() },
                &update).await.unwrap(),
                apis::agent_instance::UpdateAgentInstanceResponse::Status200_TheAgentInstanceWasUpdatedSuccessfully(_)));
        let request =
            Some(serde_json::from_value(serde_json::json!({"leaseToken": lease_token})).unwrap());
        assert!(matches!(
            node0
                .complete_job_impl(
                    &models::CompleteJobPathParams {
                        job_key: job_key.to_string()
                    },
                    &request
                )
                .await
                .unwrap(),
            apis::job::CompleteJobResponse::Status204_TheJobWasCompletedSuccessfully
        ));
    } else {
        node0
            .complete_job_for_stream(job_key, Default::default(), None, None)
            .await
            .expect("raft-routed complete commits via quorum")
            .wait()
            .await;
    }

    // Phase 2: the follower's REPLICA engine actor must converge to the
    // instance being COMPLETED — proof it applied the replicated `CompleteJob`
    // cleanly (the pre-fix divergence swallowed `JobNotActivated` and left the
    // instance stuck PARKED forever). A follower has no exporter, so `apply`
    // then reclaims the terminal shell (the RF>1 leak fix); since we already
    // saw it parked, its disappearance is proof it reached terminal — the only
    // follower removal path is terminal eviction (a diverged instance would
    // stay parked and present, never evicting).
    let mut converged = false;
    for _ in 0..400 {
        let (present, done) = replica
            .with(move |journal| {
                let e = journal.engine();
                (
                    e.instance(instance_key).is_some(),
                    e.is_completed(instance_key),
                )
            })
            .await;
        if done || !present {
            converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    if !converged {
        let diag = replica
            .with(move |journal| {
                let e = journal.engine();
                let inst = e.instance(instance_key).map(|i| format!("{:?}", i.state));
                let njobs = e.state().jobs.len();
                let ninst = e.state().instances.len();
                let job = e
                    .job(job_key)
                    .map(|j| format!("{:?} activated={}", j.state, j.activated));
                format!("instance={inst:?} njobs={njobs} ninst={ninst} job={job:?}")
            })
            .await;
        panic!("follower did not converge: {diag}");
    }
    assert!(
        converged,
        "follower replica must converge: the instance completes there too \
             (logged activation keeps the replica in lockstep for the complete), \
             then its terminal shell is evicted since a follower has no exporter"
    );

    for node in [&node0, &node1] {
        for p in 0..4u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #1954 review: a resource deletion reaches every other partition only
/// through that partition's own Raft log. A follower of partition 1 that
/// is DOWN while partition 1 commits a `CreateInstance` of the definition
/// and then the deletion catches up afterwards and applies both in log
/// order: the create still finds the definition, the tombstone lands
/// after it, and the follower's engine ends byte-identical to its peers'.
/// (Under the old out-of-log fan-in the tombstone reached the lagging
/// replica first, which then rejected the committed create.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_resource_deletion_orders_through_each_partition_log() {
    use crate::raft::RaftPartition;

    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..3u32 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|_| panic!("bind node {i}"));
        ports.push(l.local_addr().expect("addr").port());
        listeners.push(l);
    }
    let peers: Vec<String> = ports
        .iter()
        .map(|p| crate::test_peer_url::peer_url(*p))
        .collect();
    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 3,
            replication_factor: 3,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let nodes = [build_node(0), build_node(1), build_node(2)];
    for server in &nodes {
        let listener = listeners.remove(0);
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    tokio::join!(
        nodes[0].raft_bootstrap(),
        nodes[1].raft_bootstrap(),
        nodes[2].raft_bootstrap()
    );
    let leader_of = |node: &ServerImpl, p: u64| -> Option<u64> {
        node.raft_registry()
            .get(p)
            .and_then(|part: Arc<RaftPartition>| part.raft.metrics().borrow().current_leader)
    };
    let applied = |node: &ServerImpl, p: u64| -> u64 {
        node.raft_registry()
            .get(p)
            .and_then(|part| part.raft.metrics().borrow().last_applied.map(|l| l.index))
            .unwrap_or(0)
    };
    let mut leaders = [None, None];
    for _ in 0..500 {
        leaders = [leader_of(&nodes[0], 0), leader_of(&nodes[0], 1)];
        if leaders.iter().all(Option::is_some) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let p0_leader = &nodes[leaders[0].expect("partition 0 elects a leader") as usize];
    let p1_leader_id = leaders[1].expect("partition 1 elects a leader") as usize;
    let p1_leader = &nodes[p1_leader_id];

    // A start->end process: its instances complete at once, so the
    // cluster-wide live check never blocks the deletion.
    let proc = ProcessBuilder::new("fast")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert("fast".to_string(), "fast.bpmn".to_string());
    p0_leader
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy through partition 0's leader");
    let definition = p0_leader
        .engine_handle_for(0)
        .expect("p0 leader hosts p0")
        .with(|journal| journal.engine().state().processes["fast"].key)
        .await;
    // Every replica of partition 1 holds the deployment before the lag.
    for node in &nodes {
        let handle = node.engine_handle_for(1).expect("RF3 hosts p1 everywhere");
        let mut seen = false;
        for _ in 0..500 {
            if handle
                .with(move |j| j.engine().state().process_by_key(definition).is_some())
                .await
            {
                seen = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(seen, "every p1 replica learns the deployment");
    }

    // Stall a follower's partition-1 state machine: its engine actor is
    // parked, so it keeps receiving the log but applies nothing until
    // released — a lagging follower.
    let lagging_id = (0..3).find(|n| *n != p1_leader_id).expect("a follower");
    let lagging = &nodes[lagging_id];
    let (release, parked) = std::sync::mpsc::channel::<()>();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let stalled = lagging
        .raft_registry()
        .get(1)
        .expect("follower hosts p1")
        .sm_engine()
        .clone();
    let stall = tokio::spawn(async move {
        stalled
            .with(move |_| {
                entered_tx.send(()).ok();
                parked.recv().ok();
            })
            .await
    });
    entered_rx.await.expect("the follower's engine is parked");
    let lag_start = applied(lagging, 1);

    // Partition 1 commits a create of the definition, then the deletion.
    p1_leader
        .propose_partition_command_ref(
            nanobpmn_engine_core::compose_key(1, 0),
            Command::CreateInstance {
                process_id: String::new(),
                variables: Default::default(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: Some(definition),
                version: None,
            },
            false,
            None,
        )
        .await
        .expect("create commits on partition 1 with the lagging follower down")
        .1
        .wait()
        .await;
    let kind = p0_leader
        .delete_resource_local(definition, None, false)
        .await
        .expect("deletion commits and fans out through each partition log");
    assert_eq!(kind, nanobpmn_engine_core::DeletedResourceKind::Process);
    let p1_head = applied(p1_leader, 1);
    assert!(
        applied(lagging, 1) < p1_head && applied(lagging, 1) <= lag_start,
        "the follower lagged across the create and the deletion"
    );

    // Release the follower: it applies the backlog in log order.
    release.send(()).expect("release the parked follower");
    stall.await.expect("the stall task ends");
    let mut caught_up = false;
    for _ in 0..1000 {
        if applied(lagging, 1) >= p1_head {
            caught_up = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        caught_up,
        "the lagging follower catches up: {} < {p1_head} (divergence {:?})",
        applied(lagging, 1),
        lagging.raft_registry().get(1).and_then(|p| p.divergence())
    );

    // Every replica of partition 1 ends byte-identical, holding the
    // tombstone, with no divergence latched.
    let mut images = Vec::new();
    for (n, node) in nodes.iter().enumerate() {
        let part = node.raft_registry().get(1).expect("hosts p1");
        assert!(part.divergence().is_none(), "node {n} p1 diverged");
        let target = applied(p1_leader, 1);
        for _ in 0..500 {
            if applied(node, 1) >= target {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let (tombstoned, image) = part
            .sm_engine()
            .with(move |j| {
                let state = j.engine().state();
                (
                    state.deleted_resources.contains_key(&definition)
                        && state.process_by_key(definition).is_none(),
                    serde_json::to_vec(&j.engine().snapshot()).expect("snapshot encodes"),
                )
            })
            .await;
        assert!(tombstoned, "node {n} p1 applied the deletion");
        images.push(image);
    }
    assert!(
        images.windows(2).all(|w| w[0] == w[1]),
        "every partition-1 replica ends byte-identical"
    );

    for node in &nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killing_the_leader_keeps_the_partition_serving_on_the_new_leader() {
    // s3-failover continuity: a 3-node RF=3 group commits an instance through
    // partition 0's leader (node 0). We then SHUT DOWN node 0's Raft groups.
    // The two survivors {1,2} re-elect a leader for partition 0 (quorum 2/3).
    // Because serving now follows leadership (`led_partitions()` /
    // `engine_handle_for()`), the new leader — which only REPLICATED partition 0
    // before — can now activate the parked job and complete the instance over a
    // fresh quorum. Proves data survival + write continuity past a leader loss.
    use crate::raft::RaftPartition;

    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..3u32 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|_| panic!("bind node {i}"));
        ports.push(l.local_addr().expect("addr").port());
        listeners.push(l);
    }
    let peers: Vec<String> = ports
        .iter()
        .map(|p| crate::test_peer_url::peer_url(*p))
        .collect();

    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 3,
            replication_factor: 3,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let node0 = build_node(0);
    let node1 = build_node(1);
    let node2 = build_node(2);

    let proc = ProcessBuilder::new("intake")
        .start_event("start")
        .service_task("work", "do-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert("intake".to_string(), "intake.bpmn".to_string());
    let served = [
        (node0.clone(), listeners.remove(0)),
        (node1.clone(), listeners.remove(0)),
        (node2.clone(), listeners.remove(0)),
    ];
    for (server, listener) in served {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    tokio::join!(
        node0.raft_bootstrap(),
        node1.raft_bootstrap(),
        node2.raft_bootstrap()
    );

    let leader_of = |node: &ServerImpl, p: u64| -> Option<u64> {
        node.raft_registry()
            .get(p)
            .and_then(|part: Arc<RaftPartition>| part.raft.metrics().borrow().current_leader)
    };

    // Node 0 must lead partition 0 before we create through it.
    let mut ok = false;
    for _ in 0..500 {
        if leader_of(&node0, 0) == Some(0) {
            ok = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(ok, "node 0 must lead partition 0");
    // Deploy through partition 0's Raft log once the groups are formed
    // (#2224), so every replica of partition 0 folds it from the log.
    node0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy through partition 0's leader");

    let (instance_key, _completed) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("raft-routed create commits via quorum");
    assert_eq!(
        nanobpmn_engine_core::partition_of(instance_key),
        0,
        "the instance is minted on node 0's owned partition 0"
    );

    // Kill the leader: shut down ALL of node 0's Raft groups.
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }

    // The survivors {1,2} must elect a new leader for partition 0.
    let survivors = [&node1, &node2];
    let mut new_leader: Option<&ServerImpl> = None;
    'elect: for _ in 0..500 {
        for node in survivors {
            match leader_of(node, 0) {
                Some(l) if l != 0 => {
                    new_leader = Some(if l == 1 { &node1 } else { &node2 });
                    break 'elect;
                }
                _ => {}
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let new_leader = new_leader.expect("survivors must re-elect a leader for partition 0");

    // Data survived the failover: the parked instance exists on the new leader's
    // engine handle for partition 0 (which it only replicated before). Winning
    // the election only makes the node leader in the raft metrics; it does not
    // guarantee the committed create entry has been *applied* to this node's
    // engine state machine yet. Raft only marks prior-term entries committed
    // (and thus applies them) once the new leader commits its own no-op for the
    // current term, so there is a bounded apply lag between the metrics
    // reporting a new leader and the instance materializing on its handle.
    // Poll for it, like every other convergence check in this test.
    let handle = new_leader
        .engine_handle_for(0)
        .expect("new leader materializes partition 0");
    let mut survived = false;
    for _ in 0..500 {
        if handle
            .with(move |journal| journal.engine().instance(instance_key).is_some())
            .await
        {
            survived = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        survived,
        "the committed instance must survive the leader loss"
    );

    // Write continuity: activate + complete on the NEW leader over a fresh quorum.
    let mut job_key = None;
    for _ in 0..200 {
        let jobs = new_leader
            .activate_for_stream("do-work", "w", 10, 60_000, None)
            .await;
        if let Some(j) = jobs.into_iter().next() {
            job_key = Some(j.job_key.0.parse::<u64>().expect("numeric job key"));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let job_key = job_key.expect("the parked job activates on the new leader after failover");
    new_leader
        .complete_job_for_stream(job_key, Default::default(), None, None)
        .await
        .expect("complete commits via the new quorum")
        .wait()
        .await;

    let handle = new_leader
        .engine_handle_for(0)
        .expect("new leader materializes partition 0");
    let mut completed = false;
    for _ in 0..400 {
        if handle
            .with(move |journal| journal.engine().is_completed(instance_key))
            .await
        {
            completed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        completed,
        "the instance completes on the NEW leader after the original leader was killed"
    );
    // #1664: no false-positive divergence across the leader failover.
    assert_no_divergence(&[&node1, &node2], 3);

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// Boots a 3-node RF=3 cluster (3 partitions; node i owns partition i, every
/// node replicates every partition) hosting the `intake` process, serves all
/// three over the real Falcon protocol, bootstraps the Raft groups, and waits
/// until node 0 leads partition 0. Returns the three nodes. Used by the
/// broadened failover tests below.
async fn boot_rf3_intake_cluster() -> (ServerImpl, ServerImpl, ServerImpl) {
    let (n0, n1, n2, _h) = boot_rf3_intake_cluster_cfg2(false, false).await;
    (n0, n1, n2)
}

/// As [`boot_rf3_intake_cluster`], but the cluster runs in leader-durable
/// replication mode (`NANOBPMN_REPLICATION=leader-durable`, ADR 0003): each led
/// group is formed with the leader as the sole voter and the other replicas as
/// learners, so writes ack on the leader without follower quorum.
async fn boot_rf3_leader_durable_cluster() -> (ServerImpl, ServerImpl, ServerImpl) {
    let (n0, n1, n2, _h) = boot_rf3_intake_cluster_cfg2(false, true).await;
    (n0, n1, n2)
}

/// As [`boot_rf3_intake_cluster`], but when `digest` is set the cluster runs in
/// best-effort lease-digest mode (`NANOBPMN_REPLICATE_ACTIVATION=digest`):
/// leader-local activation plus a soft lease broadcast. Tests can't set the env
/// var (it would race other parallel tests), so the relevant per-node state is
/// configured directly before the nodes are served and bootstrapped.
async fn boot_rf3_intake_cluster_cfg(digest: bool) -> (ServerImpl, ServerImpl, ServerImpl) {
    let (n0, n1, n2, _h) = boot_rf3_intake_cluster_cfg2(digest, false).await;
    (n0, n1, n2)
}

/// Backing helper for the RF=3 cluster boots: `digest` enables lease-digest
/// mode (ADR 0002 B) and `leader_durable` enables leader-durable replication
/// (ADR 0003). Both default off (plain `quorum` + fully-replicated activation).
/// Per-node state is set directly because the env readers can't be used safely
/// under parallel tests. Also returns the three serve-task handles (node order)
/// so a test can `abort()` a node's falcon server to make it genuinely
/// unreachable (the leader-durable failure detector keys on peer reachability).
async fn boot_rf3_intake_cluster_cfg2(
    digest: bool,
    leader_durable: bool,
) -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    boot_rf3_intake_cluster_with(digest, leader_durable, None, None, Vec::new()).await
}

/// As [`boot_rf3_intake_cluster_cfg2`], plus: `spill` builds a per-node spill
/// config (each node gets its own store, applied to its owned engines and —
/// via `ServerImpl::spill_config` — to every replica engine it later builds),
/// `activation` pins the activation-replication policy on every node (the
/// env reader can't be used under parallel tests), and `extra` deploys
/// additional processes alongside `intake`/`auto`.
async fn boot_rf3_intake_cluster_with(
    digest: bool,
    leader_durable: bool,
    activation: Option<ActivationPolicy>,
    spill: Option<fn() -> SpillConfig>,
    extra: Vec<ProcessDefinition>,
) -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    boot_rf3_intake_cluster_inner(
        digest,
        leader_durable,
        activation,
        spill,
        extra,
        None,
        Node2Binary::Current,
    )
    .await
}

/// Which binary node 2 models in [`boot_rf3_intake_cluster_inner`].
#[derive(Clone, Copy)]
pub(super) enum Node2Binary {
    /// The current build: advertises every feature.
    Current,
    /// A pre-#1661 binary: sends no feature header at all.
    Featureless,
    /// A previous release lacking exactly these features (#2471).
    Withholding(&'static [&'static str]),
}

/// Backing helper for every RF=3 cluster boot. `journal_root`, when set,
/// backs each node's partitions with a disk-segmented shared writer under
/// `<journal_root>/node<i>` (instead of in-memory journals), so a test can
/// read the persisted record envelopes each replica journaled.
/// `node2` picks the binary node 2 models from boot: a featureless
/// pre-#1661 member keeps every cluster-wide capability gate closed
/// through bootstrap; a withholding one keeps only the named gates closed.
async fn boot_rf3_intake_cluster_inner(
    digest: bool,
    leader_durable: bool,
    activation: Option<ActivationPolicy>,
    spill: Option<fn() -> SpillConfig>,
    extra: Vec<ProcessDefinition>,
    journal_root: Option<std::path::PathBuf>,
    node2_binary: Node2Binary,
) -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..3u32 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|_| panic!("bind node {i}"));
        ports.push(l.local_addr().expect("addr").port());
        listeners.push(l);
    }
    let peers: Vec<String> = ports
        .iter()
        .map(|p| crate::test_peer_url::peer_url(*p))
        .collect();

    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 3,
            replication_factor: 3,
        };
        let owned = topology.local_partitions();
        let journals: Vec<Journal> = match &journal_root {
            None => owned
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect(),
            Some(root) => {
                let dir = root.join(format!("node{node_id}"));
                let varstore = Arc::new(varstore::VarStore::open(None).expect("varstore"));
                let (writer, recovery) =
                    SharedWriter::open_segmented(&dir, &owned, 4, Some(&varstore))
                        .expect("open segmented writer");
                let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
                    recovery.engines.into_iter().collect();
                owned
                    .iter()
                    .map(|&p| {
                        let engine = engines
                            .remove(&p)
                            .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
                        Journal::from_engine_shared(p, engine, true, &writer)
                    })
                    .collect()
            }
        };
        build_server_in_memory(journals, topology)
    };
    let mut node0 = build_node(0);
    let mut node1 = build_node(1);
    let mut node2 = build_node(2);
    match node2_binary {
        Node2Binary::Current => {}
        Node2Binary::Featureless => node2
            .advertise_cluster_features
            .store(false, std::sync::atomic::Ordering::Relaxed),
        Node2Binary::Withholding(features) => {
            *node2
                .withheld_cluster_features
                .write()
                .unwrap_or_else(|e| e.into_inner()) = features.to_vec();
        }
    }

    // Digest mode = leader-local activation PLUS the soft lease broadcast.
    // Configure the policy directly (the env reader can't be used safely under
    // parallel tests). Lenient completion is replicated engine state (#1661):
    // each partition leader proposes it through the Raft log on its tick.
    if digest {
        for node in [&mut node0, &mut node1, &mut node2] {
            node.activation_policy = ActivationPolicy::Digest;
            node.lease_digest = true;
        }
    }

    // Leader-durable replication (ADR 0003): set the tier directly before
    // bootstrap so each leader forms its group as the sole voter + learners.
    // `replication_mode` is a plain `Copy` field read in `raft_bootstrap`, so it
    // must be set before that runs (and before the `clone()` that serves each
    // node).
    if leader_durable {
        for node in [&mut node0, &mut node1, &mut node2] {
            node.replication_mode = ReplicationMode::LeaderDurable;
        }
    }

    if let Some(policy) = activation {
        for node in [&mut node0, &mut node1, &mut node2] {
            node.activation_policy = policy;
            node.lease_digest = policy.broadcasts_lease_digest();
        }
    }

    // Spill tiers: one store per node (a node's spill rows are local state),
    // applied to the owned engines now and to every replica engine built
    // later in `raft_bootstrap` / recovery via `spill_config`.
    if let Some(make_spill) = spill {
        for node in [&mut node0, &mut node1, &mut node2] {
            let config = make_spill();
            for handle in node.engine.all() {
                let config = config.clone();
                handle.with(move |journal| config.apply(journal)).await;
            }
            node.spill_config = Some(config);
        }
    }

    let proc = ProcessBuilder::new("intake")
        .start_event("start")
        .service_task("work", "do-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid process");
    // An auto-completing process (start -> end, no wait state) so tests can
    // exercise the synchronous-completion / awaitCompletion path through Raft.
    let auto = ProcessBuilder::new("auto")
        .start_event("start")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid auto process");
    let mut names = std::collections::HashMap::new();
    names.insert("intake".to_string(), "intake.bpmn".to_string());
    names.insert("auto".to_string(), "auto.bpmn".to_string());
    for extra_proc in &extra {
        names.insert(extra_proc.id.clone(), format!("{}.bpmn", extra_proc.id));
    }
    let mut procs = vec![proc, auto];
    procs.extend(extra);

    let served = [
        (node0.clone(), listeners.remove(0)),
        (node1.clone(), listeners.remove(0)),
        (node2.clone(), listeners.remove(0)),
    ];
    let mut serve_handles = Vec::new();
    for (server, listener) in served {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        serve_handles.push(tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        }));
    }
    tokio::join!(
        node0.raft_bootstrap(),
        node1.raft_bootstrap(),
        node2.raft_bootstrap()
    );

    // Every partition must have an elected leader before creates fan out
    // round-robin across all three; otherwise a create routed to a partition
    // whose leader hasn't been elected yet (e.g. on a slow CI runner) comes
    // back non-200. Check each partition from its owning node (node `p` leads
    // partition `p` in this symmetric topology) — node 0 is only a learner for
    // partitions 1 and 2 under leader-durable replication, so it can't observe
    // their leaders.
    let nodes = [&node0, &node1, &node2];
    let leads_own = |p: usize| -> bool {
        nodes[p]
            .raft_registry()
            .get(p as u64)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
            == Some(p as u64)
    };
    let mut ok = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if (0..3).all(leads_own) {
            ok = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        ok,
        "every partition must have its owning node as leader before creates"
    );
    // Deploy through partition 0's Raft log, as production does once the
    // groups are formed (#2224): every replica of partition 0 folds the
    // deployment from the log; every other partition takes it through its
    // own log as an `InstallDeployment` (#2284).
    node0
        .deploy_resources_locally(
            procs,
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy through partition 0's leader");
    // A leader-local policy needs the partition's REPLICATED lenient flag
    // before any leader-local lock is granted (#1661). In production the
    // first clock tick proposes it; run that tick here so the cluster starts
    // in the steady state the activation-policy tests exercise.
    if node0.activation_policy.may_be_leader_local() {
        for node in nodes {
            for p in 0..3u64 {
                node.tick_partition_via_raft(p, now_millis(), true).await;
            }
        }
        let flags = await_lenient_flags(nodes, true).await;
        assert!(
            flags.iter().all(|f| *f),
            "every replica applied the replicated lenient flag: {flags:?}"
        );
    }
    (node0, node1, node2, serve_handles)
}

// --- issue #100: leader/follower replica parity --------------------------
//
// Defect class: once the log is fully applied, the leader and every follower
// must agree on per-instance and per-job state. #100 observed followers
// stranding a load-scaling fraction of instances as `Active` (a completion
// the leader applied but a follower did not). The guards below drive every
// local, non-replicated mechanism that can make a follower's apply differ
// from the leader's — cold spill, variable spill, leader-local lock expiry,
// replicated timer firing, and snapshot-install catch-up after a log purge —
// then wait on an applied-index barrier (never a sleep) and compare the
// exact KEY sets, not counts.

/// Spill tiers for the parity guards: variable spill sheds on every command
/// (budget 0) and cold spill is forced deterministically via
/// `force_cold_spill_all`; the RAM-gated sweep watermark is unreachable so it
/// never fires on its own. One in-memory store per call (= per node).
fn parity_spill_config() -> SpillConfig {
    SpillConfig {
        store: Arc::new(varspill::VarSpillStore::open(None).expect("in-memory var-spill store")),
        var: Some(VarSpillCfg::Budget(0)),
        cold: Some((u64::MAX, u64::MAX)),
    }
}

/// `start -> timer(1ms) -> service(do-timed) -> end`: its job only exists
/// once a replicated `TriggerTimers` fires the catch event.
fn parity_timed_process() -> ProcessDefinition {
    ProcessBuilder::new("timed")
        .start_event("start")
        .timer_intermediate_catch_event("wait", 1)
        .service_task("work", "do-timed")
        .end_event("end")
        .connect("start", "wait")
        .connect("wait", "work")
        .connect("work", "end")
        .build()
        .expect("valid timed process")
}

async fn boot_parity_cluster() -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    boot_rf3_intake_cluster_with(
        false,
        true,
        Some(ActivationPolicy::LeaderLocal),
        Some(parity_spill_config),
        vec![parity_timed_process()],
    )
    .await
}

/// Every hosted engine's (owned + replica) replicated lenient flag, per node.
async fn lenient_flags(nodes: [&ServerImpl; 3]) -> Vec<bool> {
    let mut flags = Vec::new();
    for node in nodes {
        for p in 0..3u64 {
            if let Some(h) = node.engine_handle_for(p) {
                flags.push(h.with(|j| j.engine().replicated_lenient_completion()).await);
            }
        }
    }
    flags
}

/// Polls until every hosted replica reports `want` (followers apply the
/// committed entry asynchronously). Returns the final flags.
async fn await_lenient_flags(nodes: [&ServerImpl; 3], want: bool) -> Vec<bool> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let flags = lenient_flags(nodes).await;
        if flags.iter().all(|f| *f == want) || std::time::Instant::now() > deadline {
            return flags;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// #1661: lenient completion is replicated engine state, not host config.
/// No replica is lenient until the partition leader commits
/// `SetLenientCompletion` through the Raft log (so a leader-local lock is
/// never granted before every replica will accept its completion), after
/// which EVERY replica — leader and followers — holds the flag; a policy
/// flip back never clears it (one-way).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_lenient_completion_is_replicated_through_the_log() {
    let (mut n0, mut n1, mut n2, _serve) = boot_rf3_intake_cluster_with(
        false,
        false,
        Some(ActivationPolicy::Always),
        None,
        Vec::new(),
    )
    .await;
    let before = lenient_flags([&n0, &n1, &n2]).await;
    assert_eq!(before.len(), 9, "3 partitions x RF3 replicas");
    assert!(
        before.iter().all(|f| !f),
        "strict under `always`: {before:?}"
    );

    // Switching to a leader-local policy configures nothing locally: the
    // flag only arrives through the log, proposed by each partition leader
    // on its tick, and then holds on EVERY replica.
    for node in [&mut n0, &mut n1, &mut n2] {
        node.activation_policy = ActivationPolicy::LeaderLocal;
    }
    assert!(lenient_flags([&n0, &n1, &n2]).await.iter().all(|f| !f));
    parity_tick([&n0, &n1, &n2], now_millis()).await;
    let after = await_lenient_flags([&n0, &n1, &n2], true).await;
    assert!(
        after.iter().all(|f| *f),
        "every replica applied the flag: {after:?}"
    );

    // One-way (ADR 0002 notes): flipping the policy back never clears the
    // flag — a replica may hold a leader-local activation its peers never
    // saw. Nothing is proposed; every replica stays lenient.
    for node in [&mut n0, &mut n1, &mut n2] {
        node.activation_policy = ActivationPolicy::Always;
    }
    parity_tick([&n0, &n1, &n2], now_millis()).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let kept = lenient_flags([&n0, &n1, &n2]).await;
    assert!(
        kept.iter().all(|f| *f),
        "lenience is one-way on every replica: {kept:?}"
    );
}

/// #1661 rolling upgrade (ADR 0066): with ONE pre-#1661 member (it
/// advertises no features), the leader never emits `SetLenientCompletion`
/// — every node runs today's legacy lenient flag from its policy, and
/// leader-local completions still apply. Once every member advertises the
/// feature, the command is emitted and lenience becomes log-derived on every
/// replica; from then on a featureless (old) binary is refused at join.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_mixed_version_cutover_gates_replicated_lenience() {
    use nano_falcon_protocol::cluster_join::FEATURE_REPLICATED_LENIENT_COMPLETION as F;
    let (mut n0, mut n1, mut n2, _serve) = boot_rf3_intake_cluster_with(
        false,
        false,
        Some(ActivationPolicy::Always),
        None,
        Vec::new(),
    )
    .await;
    // Re-dial every link so the handshakes observe the current advertisement.
    async fn redial(nodes: [&ServerImpl; 3]) {
        for (i, node) in nodes.iter().enumerate() {
            for peer in 0..3u32 {
                if peer as usize != i {
                    node.peers.fail_node(peer).await;
                    node.peers.heal_node(peer).await;
                }
            }
        }
    }

    // Node 2 is an old binary. Every node starts under a leader-local policy
    // with the legacy host flag, exactly as `ServerImpl::new` sets it.
    n2.advertise_cluster_features
        .store(false, std::sync::atomic::Ordering::Relaxed);
    for node in [&mut n0, &mut n1, &mut n2] {
        node.activation_policy = ActivationPolicy::LeaderLocal;
        for p in 0..3u64 {
            if let Some(h) = node.engine_handle_for(p) {
                h.with(|j| j.set_legacy_lenient_completion(true)).await;
            }
        }
    }
    redial([&n0, &n1, &n2]).await;
    parity_tick([&n0, &n1, &n2], now_millis()).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mixed = lenient_flags([&n0, &n1, &n2]).await;
    assert!(
        mixed.iter().all(|f| !f),
        "no SetLenientCompletion while an old member is present: {mixed:?}"
    );
    assert!(!n0.peers.requires_feature(F));
    // Leader-local completions still apply under the legacy flag.
    for node in [&n0, &n1, &n2] {
        node.create_for_stream(Some("intake".into()), None, Default::default())
            .await
            .expect("create commits");
    }
    let mut completed = 0;
    for node in [&n0, &n1, &n2] {
        completed += parity_activate_complete(node, "do-work", 4).await;
    }
    assert!(completed >= 1, "completions apply in the mixed cluster");

    // Every member upgraded: the leader emits the command; lenience is now
    // log-derived on every replica.
    n2.advertise_cluster_features
        .store(true, std::sync::atomic::Ordering::Relaxed);
    redial([&n0, &n1, &n2]).await;
    parity_tick([&n0, &n1, &n2], now_millis()).await;
    let upgraded = await_lenient_flags([&n0, &n1, &n2], true).await;
    assert!(
        upgraded.iter().all(|f| *f),
        "every replica holds the replicated flag: {upgraded:?}"
    );

    // A featureless (pre-#1661) binary is now refused at join. The
    // upgrade also opened the cluster-wide #1949 gate, so the entries
    // committed since carry ack-paced remote delivery and require that
    // capability too (one-way, like lenience) — and likewise latched the
    // #2037 v2 ack output, the #2004 event-gateway runtime, the #2387
    // staged deployment install, the #2404 start-dispatch
    // acknowledgement protocol, the #2660 sticky fan-out bounds
    // latch and the #2906 ad-hoc script tools latch, so all are required too.
    assert_eq!(
        n0.required_cluster_features().await,
        Some(vec![
            F,
            nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK,
            nano_falcon_protocol::cluster_join::FEATURE_EVENT_GATEWAY_RUNTIME,
            nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK_V2,
            nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL,
            nano_falcon_protocol::cluster_join::FEATURE_START_DISPATCH_ACK,
            nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BOUNDS,
            nano_falcon_protocol::cluster_join::FEATURE_ADHOC_SCRIPT_TOOLS,
        ])
    );
    assert!(
        n0.peers.requires_feature(F),
        "outbound dials require it too"
    );
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
    let url = format!(
        "{}/cluster",
        nano_server_net::cluster_addr::internal_base_url(&n0.engine.topology().peers[0])
            .expect("derivable internal port")
            .replacen("http://", "ws://", 1)
    );
    let err = match tokio_tungstenite::connect_async(url.into_client_request().expect("req")).await
    {
        Ok(_) => panic!("an old binary must be refused once the feature is in use"),
        Err(e) => e,
    };
    assert!(format!("{err:?}").contains("409"), "got {err:?}");
}

/// #1661: `prepare_activation` grants a leader-local (soft, unjournaled)
/// lock only once the partition's REPLICATED state is lenient; before that
/// the activation is forced through the log even under a leader-local policy.
/// #1661: the non-Raft tick may journal the irreversible replicated flag
/// only on a genuinely single-node deployment — never on a multi-node node
/// (mid-bootstrap with an empty Raft registry, or explicit non-Raft), where
/// it would diverge replicas / bypass the peer-compatibility gate.
#[test]
fn local_lenient_reconcile_only_on_single_node() {
    let multi = cluster::Topology {
        node_id: 0,
        peers: vec!["http://a".into(), "http://b".into()],
        num_partitions: 2,
        replication_factor: 1,
    };
    for policy in [
        ActivationPolicy::LeaderLocal,
        ActivationPolicy::Digest,
        ActivationPolicy::Auto,
        ActivationPolicy::Always,
    ] {
        assert!(!local_lenient_reconcile(&multi, policy), "{policy:?}");
        assert_eq!(
            local_lenient_reconcile(&cluster::Topology::single(1), policy),
            policy.may_be_leader_local()
        );
    }
}

#[test]
fn soft_activation_requires_replicated_lenient_completion() {
    let mut journal = Journal::in_memory();
    let process = ProcessBuilder::new("p")
        .start_event("s")
        .service_task("t", "soft")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid");
    let (_, _commit) = journal
        .apply_command_at(Command::DeployProcess(process), 1)
        .expect("deploy");
    let (_, _commit) = journal
        .apply_command_at(Command::create_instance("p"), 1)
        .expect("create");
    let activate = || Command::activate_jobs("soft", "w", 1, 60_000, 2);
    assert!(
        matches!(
            prepare_activation(&mut journal, activate(), false),
            PreparedActivation::Durable(_)
        ),
        "strict replicated state forces a journaled activation"
    );
    reconcile_lenient_completion_local(&mut journal, true, 2);
    assert!(journal.engine().lenient_completion());
    assert!(
        matches!(
            prepare_activation(&mut journal, activate(), false),
            PreparedActivation::Soft(ref jobs) if jobs.len() == 1
        ),
        "a committed lenient flag permits the leader-local lock"
    );
}

/// Spill tally for one [`parity_force_spill`] sweep: the per-command
/// variable-budget shed and the whole-instance cold shed are counted
/// separately so the test can assert each tier engaged on its own — the
/// cold tally says nothing about variable spill.
#[derive(Default)]
struct ParitySpill {
    var: usize,
    cold: usize,
}

/// Spills on EVERY engine (owned + replica) of every node — spill is local
/// and unreplicated, so each replica sheds a different working set from the
/// leader. Forces BOTH tiers deterministically: `force_spill_scan` runs the
/// per-command variable-budget shed (`Budget(0)` spills every spill
/// candidate) without waiting out the 256-command amortisation — the
/// RAM-pressure sweep (`maybe_var_spill_pressure`) is a no-op under
/// `Budget`, so without this the variable tier never engages — and
/// `force_cold_spill_all` evicts every dormant instance.
async fn parity_force_spill(nodes: [&ServerImpl; 3]) -> ParitySpill {
    let mut total = ParitySpill::default();
    for node in nodes {
        for p in 0..3u64 {
            if let Some(h) = node.engine_handle_for(p) {
                let sweep = h
                    .with(|journal| {
                        let before = journal.engine().resident_spillable_count();
                        journal.force_spill_scan();
                        let var = before - journal.engine().resident_spillable_count();
                        ParitySpill {
                            var,
                            cold: journal.force_cold_spill_all(),
                        }
                    })
                    .await;
                total.var += sweep.var;
                total.cold += sweep.cold;
            }
        }
    }
    total
}

/// #1986 regression through the production tick (`tick_partition_via_raft`):
/// with no client write and nothing due, an idle cluster records the
/// #1949 / #2037 capability latches on every replica as soon as the
/// cluster-wide gate opens — and never while it is closed, nor proposes
/// further entries once they are recorded (no perpetual no-op proposals).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_tick_activates_capability_latches_once_the_gate_opens() {
    // Node 2 starts as a legacy member: every gate is closed from boot.
    // `Always` (fully replicated activation) proposes no lenient-completion
    // entry, so the only thing that can record a latch is the activation
    // entry under test.
    let (n0, n1, n2, _serve) = boot_rf3_intake_cluster_inner(
        false,
        false,
        Some(ActivationPolicy::Always),
        None,
        Vec::new(),
        None,
        Node2Binary::Featureless,
    )
    .await;
    async fn redial(nodes: [&ServerImpl; 3]) {
        for (i, node) in nodes.iter().enumerate() {
            for peer in 0..3u32 {
                if peer as usize != i {
                    node.peers.fail_node(peer).await;
                    node.peers.heal_node(peer).await;
                }
            }
        }
    }
    // Every replica of each partition in `parts`: [remote_buffered, ack_v2].
    async fn latches(nodes: [&ServerImpl; 3], parts: &[u64]) -> Vec<[bool; 2]> {
        let mut out = Vec::new();
        for node in nodes {
            for &p in parts {
                if let Some(h) = node.engine_handle_for(p) {
                    out.push(
                        h.with(|j| {
                            let s = j.engine().state();
                            [
                                s.remote_buffered_delivery_latched,
                                s.message_correlation_ack_v2_latched,
                            ]
                        })
                        .await,
                    );
                }
            }
        }
        out
    }
    fn log_indexes(nodes: [&ServerImpl; 3], parts: &[u64]) -> Vec<Option<u64>> {
        let mut out = Vec::new();
        for node in nodes {
            for &p in parts {
                if let Some(part) = node.raft_registry().get(p) {
                    out.push(part.raft.metrics().borrow().last_log_index);
                }
            }
        }
        out
    }
    let nodes = [&n0, &n1, &n2];
    // Node `p` leads partition `p`. The gate is closed for the groups led
    // by nodes 0 and 1 (node 2 withholds its features); node 2 itself sees
    // only upgraded peers, so its own partition 2 is not part of the
    // closed-gate phase.
    const GATED: [u64; 2] = [0, 1];
    const ALL: [u64; 3] = [0, 1, 2];

    let before = latches(nodes, &GATED).await;
    assert!(
        before.iter().all(|l| *l == [false, false]),
        "bootstrap records no capability latch: {before:?}"
    );
    // Every replica must have applied the bootstrap log before the
    // baseline, or a lagging follower advances it spuriously.
    parity_barrier(nodes).await;
    let idx_closed = log_indexes(nodes, &GATED);
    for _ in 0..5 {
        parity_tick(nodes, now_millis()).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let closed = latches(nodes, &GATED).await;
    assert!(
        closed.iter().all(|l| *l == [false, false]),
        "closed gate: no latch recorded: {closed:?}"
    );
    assert_eq!(
        log_indexes(nodes, &GATED),
        idx_closed,
        "closed gate: an idle tick proposes no activation entry"
    );

    // Every member upgraded: idle ticks alone activate every replica.
    n2.advertise_cluster_features
        .store(true, std::sync::atomic::Ordering::Relaxed);
    redial(nodes).await;
    let mut activated = Vec::new();
    for _ in 0..100 {
        parity_tick(nodes, now_millis()).await;
        activated = latches(nodes, &ALL).await;
        if !activated.is_empty() && activated.iter().all(|l| *l == [true, true]) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        !activated.is_empty() && activated.iter().all(|l| *l == [true, true]),
        "open gate: idle ticks record both latches on every replica: {activated:?}"
    );

    // Recorded: further idle ticks append nothing.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let idx_open = log_indexes(nodes, &ALL);
    for _ in 0..5 {
        parity_tick(nodes, now_millis()).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(
        log_indexes(nodes, &ALL),
        idx_open,
        "latched: idle ticks propose no further activation entry"
    );
    for node in nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// One replicated clock tick at `now` on every partition (only the leader
/// proposes): fires due timers and expires due leases.
async fn parity_tick(nodes: [&ServerImpl; 3], now: u64) {
    for node in nodes {
        for p in 0..3u64 {
            node.tick_partition_via_raft(p, now, true).await;
        }
    }
}

/// Activates up to `max` jobs of `job_type` on `node` and completes them all
/// with a payload. Returns how many completed.
async fn parity_activate_complete(node: &ServerImpl, job_type: &str, max: usize) -> usize {
    let jobs = node
        .activate_for_stream(job_type, "parity-worker", max, 60_000, None)
        .await;
    let n = jobs.len();
    for job in jobs {
        let key = job.job_key.0.parse::<u64>().expect("numeric job key");
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("result".to_string(), Value::Str("r".repeat(512)));
        node.complete_job_for_stream(key, vars, None, None)
            .await
            .expect("completion commits through the leader")
            .wait()
            .await;
    }
    n
}

#[derive(Default)]
struct ParityTally {
    created: usize,
    abandoned: usize,
    completed: usize,
    timed_completed: usize,
    /// Whole-instance (cold) sheds, aggregated over every replica.
    shed: usize,
    /// Variable-tier sheds, aggregated over every replica. Counted
    /// separately from `shed`: a cold-only tally could be satisfied
    /// without the variable spill path ever engaging.
    var_shed: usize,
}

/// One round of the mixed workload: creates (with payload), cold/var spill,
/// abandoned short leases expired by a replicated tick that also fires the
/// timers, then activate+complete of both job types, with spill between.
async fn parity_workload_round(nodes: [&ServerImpl; 3], tally: &mut ParityTally) {
    for node in nodes {
        for i in 0..6 {
            let mut vars = std::collections::BTreeMap::new();
            vars.insert(
                "payload".to_string(),
                Value::Str(format!("{i}").repeat(256)),
            );
            node.create_for_stream(Some("intake".into()), None, vars)
                .await
                .expect("intake create acks");
            tally.created += 1;
        }
        for _ in 0..3 {
            node.create_for_stream(Some("timed".into()), None, Default::default())
                .await
                .expect("timed create acks");
            tally.created += 1;
        }
    }
    // Fire the timers while their instances are still hot. (The cold-on-
    // the-leader tick path is exercised separately by
    // `raft_tick_fires_timers_of_cold_spilled_instances` — #1483.)
    let far_future = now_millis() + 600_000;
    parity_tick(nodes, far_future).await;
    // Create/tick acks are leader-durable: they do NOT wait for the
    // learners. Barrier here so a delayed follower has applied the creates
    // and timer firings before the spill sweep — otherwise it spills
    // nothing, later applies the whole workload against hot state, and its
    // cold/var rehydration paths go untested (while the aggregate tally is
    // still satisfied by the other replicas).
    parity_barrier(nodes).await;
    let spill = parity_force_spill(nodes).await;
    tally.shed += spill.cold;
    tally.var_shed += spill.var;
    // Lease with a 1 ms timeout and abandon (rehydrating cold instances):
    // leader-local locks the followers never see, reclaimed by the expiry.
    for node in nodes {
        tally.abandoned += node
            .activate_for_stream("do-work", "abandoner", 3, 1, None)
            .await
            .len();
    }
    parity_tick(nodes, now_millis() + 1_200_000).await;
    // Same barrier: the expiry tick is leader-durable too, so every replica
    // must have applied it before this sweep for the sweep to shed (and
    // later rehydrate) on all three.
    parity_barrier(nodes).await;
    let spill = parity_force_spill(nodes).await;
    tally.shed += spill.cold;
    tally.var_shed += spill.var;
    for node in nodes {
        tally.completed += parity_activate_complete(node, "do-work", 4).await;
        tally.timed_completed += parity_activate_complete(node, "do-timed", 2).await;
    }
    let spill = parity_force_spill(nodes).await;
    tally.shed += spill.cold;
    tally.var_shed += spill.var;
}

/// Applied-index barrier: for every partition, every replica (leader and
/// learners) has applied up to the leader's last log index.
async fn parity_barrier(nodes: [&ServerImpl; 3]) {
    for p in 0..3u64 {
        let leader = nodes[p as usize]
            .raft_registry()
            .get(p)
            .expect("owner hosts its partition");
        let metrics = leader.raft.metrics().borrow().clone();
        assert_eq!(
            metrics.current_leader,
            Some(p),
            "node {p} leads partition {p}"
        );
        let idx = metrics.last_log_index;
        for (n, node) in nodes.iter().enumerate() {
            node.raft_registry()
                .get(p)
                .unwrap_or_else(|| panic!("node {n} replicates partition {p}"))
                .raft
                .wait(Some(std::time::Duration::from_secs(30)))
                .applied_index_at_least(idx, "replica applies the full log")
                .await
                .unwrap_or_else(|e| panic!("node {n} must apply partition {p} up to {idx:?}: {e}"));
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ReplicaView {
    /// Live instance keys, hot ∪ cold, BEFORE rehydration.
    live: std::collections::BTreeSet<Key>,
    /// `Active` instance keys after rehydrating every cold instance.
    active: std::collections::BTreeSet<Key>,
    /// Non-terminal job keys (`Created`/`Activated`/`Failed`).
    jobs: std::collections::BTreeSet<Key>,
    /// Cold rows that could not be rehydrated (absent or unreadable).
    unreadable: usize,
}

async fn replica_view(node: &ServerImpl, p: u64) -> ReplicaView {
    node.engine_handle_for(p)
        .expect("replica engine exists")
        .with(|journal| {
            let mut live = std::collections::BTreeSet::new();
            journal.collect_live_instance_keys(&mut live);
            let (_restored, unreadable) = journal.rehydrate_all_cold();
            let state = journal.engine().state();
            ReplicaView {
                live: live.into_iter().collect(),
                active: state
                    .instances
                    .values()
                    .filter(|i| matches!(i.state, ProcessInstanceState::Active))
                    .map(|i| i.key)
                    .collect(),
                jobs: state
                    .jobs
                    .values()
                    .filter(|j| {
                        matches!(
                            j.state,
                            nanobpmn_engine_core::JobState::Created
                                | nanobpmn_engine_core::JobState::Activated
                                | nanobpmn_engine_core::JobState::Failed
                        )
                    })
                    .map(|j| j.key)
                    .collect(),
                unreadable,
            }
        })
        .await
}

/// Asserts every replica of every partition holds exactly the leader's
/// Active-instance and non-terminal-job key sets; on mismatch, reports the
/// diverging keys. Returns the total number of Active instances (so callers
/// can prove the comparison is non-vacuous).
async fn assert_replica_parity(nodes: [&ServerImpl; 3]) -> usize {
    // #1664: parity also means no replica fail-stopped on a (false)
    // divergence, and replicas at the same applied index agree on the chain.
    assert_no_divergence(&nodes, 3);
    let mut total_active = 0;
    for p in 0..3u64 {
        let leader = replica_view(nodes[p as usize], p).await;
        assert_eq!(leader.unreadable, 0, "leader p{p} off-heap rows readable");
        assert_eq!(
            leader.live, leader.active,
            "leader p{p}: the hot∪cold live set equals the rehydrated Active set"
        );
        total_active += leader.active.len();
        for (n, node) in nodes.iter().enumerate() {
            if n == p as usize {
                continue;
            }
            let view = replica_view(node, p).await;
            let diff = |a: &std::collections::BTreeSet<Key>,
                        b: &std::collections::BTreeSet<Key>| {
                (
                    a.difference(b).copied().collect::<Vec<_>>(),
                    b.difference(a).copied().collect::<Vec<_>>(),
                )
            };
            assert_eq!(view.unreadable, 0, "node {n} p{p} off-heap rows readable");
            let (only_f, only_l) = diff(&view.live, &leader.live);
            assert!(
                only_f.is_empty() && only_l.is_empty(),
                "node {n} p{p} live instances diverge: follower-only {only_f:?}, leader-only {only_l:?}"
            );
            let (only_f, only_l) = diff(&view.active, &leader.active);
            assert!(
                only_f.is_empty() && only_l.is_empty(),
                "node {n} p{p} Active instances diverge: follower-only {only_f:?}, leader-only {only_l:?}"
            );
            let (only_f, only_l) = diff(&view.jobs, &leader.jobs);
            assert!(
                only_f.is_empty() && only_l.is_empty(),
                "node {n} p{p} non-terminal jobs diverge: follower-only {only_f:?}, leader-only {only_l:?}"
            );
        }
    }
    total_active
}

async fn parity_shutdown(nodes: [&ServerImpl; 3], handles: Vec<tokio::task::JoinHandle<()>>) {
    for node in nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles {
        h.abort();
    }
}

// --- #2284: deployments reach every partition through its own Raft log ---
//
// Defect class: a replica holding a definition (version, DRG, suspension
// state) its partition's log did not deliver diverges from its leader the
// moment a create resolves it differently. Under Raft every partition takes
// deployments and suspension changes through its OWN log, so every replica
// of a partition holds exactly the same definitions at the same index.

/// Every hosted replica's deployment set (definitions, DRGs, forms,
/// resources and suspension state) of partition `p`, per node.
async fn deployment_sets(nodes: [&ServerImpl; 3], p: u64) -> Vec<Vec<Event>> {
    let mut sets = Vec::new();
    for node in nodes {
        let handle = node.engine_handle_for(p).expect("every node replicates p");
        sets.push(handle.with(|j| deployment_replication_events(j)).await);
    }
    sets
}

/// Asserts every replica of every partition holds partition 0's leader's
/// deployment set, after an applied-index barrier. Returns that set.
async fn assert_deployment_parity(nodes: [&ServerImpl; 3]) -> Vec<Event> {
    parity_barrier(nodes).await;
    let reference = deployment_sets(nodes, 0).await.remove(0);
    for p in 0..3u64 {
        for (n, set) in deployment_sets(nodes, p).await.into_iter().enumerate() {
            assert_eq!(
                set, reference,
                "node {n} partition {p} holds exactly partition 0's deployment set"
            );
        }
    }
    reference
}

fn rf3_callee() -> ProcessDefinition {
    ProcessBuilder::new("callee")
        .start_event("start")
        .service_task("work", "callee-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .expect("valid callee")
}

fn rf3_caller() -> ProcessDefinition {
    ProcessBuilder::new("caller")
        .start_event("start")
        .call_activity("call", "callee")
        .end_event("end")
        .connect("start", "call")
        .connect("call", "end")
        .build()
        .expect("valid caller")
}

fn rf3_drg() -> nanobpmn_engine_core::dmn::DecisionRequirementsGraph {
    nanobpmn_engine_core::dmn::parse_dmn(
            r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="rf3-drg" name="RF3 DRG">
              <decision id="rf3-decision" name="RF3 Decision">
                <decisionTable hitPolicy="FIRST">
                  <input id="i"><inputExpression id="ie" typeRef="string"><text>lang</text></inputExpression></input>
                  <output id="o" name="result" typeRef="string" />
                  <rule id="r1"><inputEntry id="ie1"><text>-</text></inputEntry>
                    <outputEntry id="oe1"><text>"ok"</text></outputEntry></rule>
                </decisionTable>
              </decision>
            </definitions>"##,
        )
        .expect("valid DMN")
}

async fn rf3_deploy(
    node: &ServerImpl,
    processes: Vec<ProcessDefinition>,
    drgs: Vec<nanobpmn_engine_core::dmn::DecisionRequirementsGraph>,
) -> Arc<Vec<Event>> {
    let names = processes
        .iter()
        .map(|p| (p.id.clone(), format!("{}.bpmn", p.id)))
        .collect();
    let drg_names = drgs
        .iter()
        .map(|d| (d.id.clone(), format!("{}.dmn", d.id)))
        .collect();
    node.deploy_resources_locally(processes, &names, drgs, &drg_names, "<default>")
        .await
        .expect("deploy through partition 0's leader")
        .1
}

/// Creates a `process_id` instance on partition `p` through its leader
/// (node `p`), as the create path does.
async fn rf3_create_on(nodes: [&ServerImpl; 3], p: u64, process_id: &str) {
    nodes[p as usize]
        .propose_partition_command(
            nanobpmn_engine_core::compose_key(p, 0),
            Command::create_instance(process_id),
            false,
        )
        .await
        .unwrap_or_else(|e| panic!("create {process_id} on partition {p}: {e:?}"))
        .1
        .wait()
        .await;
}

/// #2284: a DMN, a call-activity callee and its caller deployed after boot
/// reach every replica of EVERY partition through that partition's own log
/// (no replica holds a definition its log did not deliver), and callers
/// created on partitions 1 and 2 spawn the same callee instances on every
/// replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_dmn_and_callee_reach_every_partition_through_its_log() {
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    rf3_deploy(&n0, vec![rf3_callee(), rf3_caller()], vec![rf3_drg()]).await;
    let set = assert_deployment_parity(nodes).await;
    assert!(
        set.iter()
            .any(|e| matches!(e, Event::DecisionRequirementsDeployed { .. }))
            && set
                .iter()
                .any(|e| matches!(e, Event::DecisionDeployed { .. })),
        "the DRG and its decision are in the replicated set"
    );
    for p in 0..3u64 {
        for node in nodes {
            let has = node
                .engine_handle_for(p)
                .expect("replica")
                .with(|j| {
                    let s = j.engine().state();
                    s.decision_version("rf3-decision", 1).is_some()
                        && s.latest_active_process("callee").is_some()
                        && s.latest_active_process("caller").is_some()
                })
                .await;
            assert!(has, "partition {p}: DMN, callee and caller are installed");
        }
    }
    for p in [1u64, 2] {
        rf3_create_on(nodes, p, "caller").await;
    }
    parity_barrier(nodes).await;
    let active = assert_replica_parity(nodes).await;
    assert!(
        active >= 4,
        "two callers + two callees are Active on every replica ({active})"
    );
    parity_shutdown(nodes, serve).await;
}

/// #2284: suspending a definition reaches every replica of every partition
/// through its log, so a create resolving the suspended callee fails (or
/// succeeds) identically on the leader and every follower.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_definition_suspension_reaches_every_partition_through_its_log() {
    use apis::process_definition::SuspendProcessDefinitionsResponse as Suspend;
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    rf3_deploy(&n0, vec![rf3_callee(), rf3_caller()], Vec::new()).await;
    let mut by_id = models::ProcessDefinitionSuspensionInstructionById::new("callee".into());
    by_id.include_process_instances = Some(false);
    match n0
            .suspend_process_definitions_impl(
                &models::ProcessDefinitionSuspensionInstruction::ProcessDefinitionSuspensionInstructionById(by_id),
            )
            .await
            .unwrap()
        {
            Suspend::Status200_TheSuspensionRequestWasAccepted(_) => {}
            other => panic!("expected 200 suspension, got {other:?}"),
        }
    let set = assert_deployment_parity(nodes).await;
    assert!(
        set.iter().any(|e| matches!(
            e,
            Event::ProcessDefinitionSuspensionChanged {
                suspended: true,
                ..
            }
        )),
        "the suspension is in the replicated set"
    );
    for p in 0..3u64 {
        for node in nodes {
            let suspended = node
                .engine_handle_for(p)
                .expect("replica")
                .with(|j| j.engine().state().latest_active_process("callee").is_none())
                .await;
            assert!(
                suspended,
                "partition {p}: the callee is suspended on every replica"
            );
        }
    }
    for p in [1u64, 2] {
        rf3_create_on(nodes, p, "caller").await;
    }
    parity_barrier(nodes).await;
    assert_replica_parity(nodes).await;
    parity_shutdown(nodes, serve).await;
}

/// #2284 review: the reconcile pass reads partition 0's deployment set only
/// after partition 0's read barrier. A failed barrier (a new leader that
/// has not applied its predecessor's committed deployment) must leave the
/// pass uncompleted — term unrecorded, `pending` kept — so a later tick
/// re-runs it; a passing barrier completes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_reconcile_waits_for_partition0_barrier_before_reading() {
    use std::sync::atomic::Ordering;
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    rf3_deploy(&n0, vec![rf3_callee()], Vec::new()).await;
    let reconcile = &n0.deployment_log_reconcile;
    reconcile.term.store(u64::MAX, Ordering::SeqCst);
    reconcile.pending.store(true, Ordering::SeqCst);
    assert_eq!(
        n0.reconcile_deployment_logs_with(async { false }).await,
        ReconcileOutcome::BarrierFailed
    );
    assert_eq!(reconcile.term.load(Ordering::SeqCst), u64::MAX);
    assert!(reconcile.pending.load(Ordering::SeqCst));
    assert_eq!(
        n0.reconcile_deployment_logs().await,
        ReconcileOutcome::Ran,
        "the real barrier passes on a settled leader"
    );
    assert_ne!(reconcile.term.load(Ordering::SeqCst), u64::MAX);
    assert!(!reconcile.pending.load(Ordering::SeqCst));
    assert_eq!(
        n0.reconcile_deployment_logs().await,
        ReconcileOutcome::Skipped,
        "once per term"
    );
    assert_deployment_parity(nodes).await;
    parity_shutdown(nodes, serve).await;
}

/// #2252 review: an in-request repair on a node that does not lead
/// partition 0 must fail closed (retryable) rather than report success,
/// and a background tick queued behind a request that completed this
/// term's pass must not re-run it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_repair_fails_closed_off_leader_and_queued_tick_rechecks() {
    use std::sync::atomic::Ordering;
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    rf3_deploy(&n0, vec![rf3_callee()], Vec::new()).await;
    let leader = *nodes
        .iter()
        .find(|n| n.partition0_leader_term().is_some())
        .expect("a partition-0 leader");
    let follower = *nodes
        .iter()
        .find(|n| n.partition0_leader_term().is_none())
        .expect("a partition-0 follower");
    {
        let _g = follower.deploy_pipeline.clone().lock_owned().await;
        assert!(
            follower
                .ensure_deployment_logs_repaired_locked()
                .await
                .is_err(),
            "off-leader repair fails closed"
        );
    }
    let reconcile = &leader.deployment_log_reconcile;
    reconcile.term.store(u64::MAX, Ordering::SeqCst);
    reconcile.pending.store(true, Ordering::SeqCst);
    let guard = leader.deploy_pipeline.clone().lock_owned().await;
    let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let tick = leader.reconcile_deployment_logs_with(async {
        ran.store(true, Ordering::SeqCst);
        true
    });
    tokio::pin!(tick);
    // Poll the tick until it is queued on the lock (past its due check).
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), &mut tick)
            .await
            .is_err()
    );
    assert_eq!(
        leader.ensure_deployment_logs_repaired_locked().await,
        Ok(())
    );
    drop(guard);
    assert_eq!(tick.await, ReconcileOutcome::Skipped);
    assert!(!ran.load(Ordering::SeqCst), "queued tick did not re-run");
    assert_deployment_parity(nodes).await;
    parity_shutdown(nodes, serve).await;
}

/// Moves partition `p`'s leadership to `nodes[to]` (an up-to-date follower
/// calls an election) and waits until every node agrees.
async fn rf3_transfer_leadership(nodes: [&ServerImpl; 3], p: u64, to: usize) {
    let leader_of = |n: &ServerImpl| {
        n.raft_registry()
            .get(p)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
    };
    for _ in 0..500 {
        if nodes.iter().all(|n| leader_of(n) == Some(to as u64)) {
            return;
        }
        if leader_of(nodes[to]) != Some(to as u64)
            && let Some(part) = nodes[to].raft_registry().get(p)
        {
            part.raft.trigger().elect().await.ok();
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("node {to} never became the agreed leader of partition {p}");
}

/// Whether every replica of partitions 1 and 2 lacks `process_id`.
async fn rf3_missing_outside_partition0(nodes: [&ServerImpl; 3], process_id: &str) -> bool {
    for p in [1u64, 2] {
        for node in nodes {
            let id = process_id.to_string();
            let has = node
                .engine_handle_for(p)
                .expect("replica")
                .with(move |j| j.engine().state().latest_active_process(&id).is_some())
                .await;
            if has {
                return false;
            }
        }
    }
    true
}

/// #2252: partition 0's leader commits a deployment and crashes BEFORE
/// fanning it out, so partitions 1 and 2 never receive it. An UNCHANGED
/// retry on partition 0's NEW leader emits no deployment events — yet it
/// must not answer until every partition holds the definition, without
/// relying on the background reconcile tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_deploy_crash_between_commit_and_fanout_is_repaired_by_unchanged_retry() {
    use std::sync::atomic::Ordering;
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    rf3_transfer_leadership(nodes, 0, 0).await;
    n0.crash_before_fanout_for_test
        .store(true, Ordering::SeqCst);
    let names = [("callee".to_string(), "callee.bpmn".to_string())]
        .into_iter()
        .collect();
    let crashed = n0
        .deploy_resources_locally(
            vec![rf3_callee()],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await;
    assert!(crashed.is_err(), "the proposer crashed before answering");
    parity_barrier(nodes).await;
    for node in nodes {
        let committed = node
            .engine_handle_for(0)
            .expect("replica of partition 0")
            .with(|j| j.engine().state().latest_active_process("callee").is_some())
            .await;
        assert!(committed, "partition 0 committed the deployment");
    }
    assert!(
        rf3_missing_outside_partition0(nodes, "callee").await,
        "the crash left partitions 1 and 2 without the definition"
    );
    rf3_transfer_leadership(nodes, 0, 1).await;
    rf3_deploy(&n1, vec![rf3_callee()], Vec::new()).await;
    // Back to the static owner only so the parity helpers' leader check
    // holds; nothing reconciles on the way (no background tick here).
    rf3_transfer_leadership(nodes, 0, 0).await;
    assert_deployment_parity(nodes).await;
    for p in [1u64, 2] {
        rf3_create_on(nodes, p, "callee").await;
    }
    parity_barrier(nodes).await;
    assert_replica_parity(nodes).await;
    parity_shutdown(nodes, serve).await;
}

/// #2252 review: when the in-request repair cannot run (partition 0's
/// read barrier fails on the new leader), an unchanged retry must answer
/// a retryable error, never success with partitions still unrepaired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_unchanged_retry_fails_closed_when_repair_cannot_run() {
    use std::sync::atomic::Ordering;
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    rf3_transfer_leadership(nodes, 0, 0).await;
    rf3_deploy(&n0, vec![rf3_callee()], Vec::new()).await;
    n0.crash_before_fanout_for_test
        .store(true, Ordering::SeqCst);
    let selection = || nano_falcon_protocol::DefinitionSelection::Id {
        process_definition_id: "callee".into(),
        version: None,
        tenant_id: None,
    };
    assert!(
        n0.apply_definition_suspension_local(selection(), true)
            .await
            .is_err()
    );
    parity_barrier(nodes).await;
    rf3_transfer_leadership(nodes, 0, 1).await;
    n1.fail_reconcile_barrier_for_test
        .store(true, Ordering::SeqCst);
    let err = n1
        .apply_definition_suspension_local(selection(), true)
        .await
        .expect_err("an unrepaired unchanged suspension retry fails closed");
    assert_eq!(err.0, 503, "retryable: {err:?}");
    let names = [("callee".to_string(), "callee.bpmn".to_string())]
        .into_iter()
        .collect();
    let deployed = n1
        .deploy_resources_locally(
            vec![rf3_callee()],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await;
    assert!(
        deployed.is_err(),
        "an unrepaired unchanged deploy retry fails closed"
    );
    n1.fail_reconcile_barrier_for_test
        .store(false, Ordering::SeqCst);
    n1.apply_definition_suspension_local(selection(), true)
        .await
        .expect("the retry succeeds once the repair can run");
    rf3_transfer_leadership(nodes, 0, 0).await;
    assert_deployment_parity(nodes).await;
    parity_shutdown(nodes, serve).await;
}

/// #2252 review: the barrier succeeds but one partition rejects the
/// install mid fan-out (partition 1 takes it, partition 2 does not). The
/// unchanged retry must fail closed with `pending` still set, and a retry
/// after the partition recovers must repair every partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_unchanged_retry_fails_closed_on_partial_fanout_failure() {
    use std::sync::atomic::Ordering;
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    rf3_transfer_leadership(nodes, 0, 0).await;
    rf3_deploy(&n0, vec![rf3_callee()], Vec::new()).await;
    n0.crash_before_fanout_for_test
        .store(true, Ordering::SeqCst);
    let selection = || nano_falcon_protocol::DefinitionSelection::Id {
        process_definition_id: "callee".into(),
        version: None,
        tenant_id: None,
    };
    assert!(
        n0.apply_definition_suspension_local(selection(), true)
            .await
            .is_err()
    );
    parity_barrier(nodes).await;
    rf3_transfer_leadership(nodes, 0, 1).await;
    n1.fail_partition_install_for_test
        .store(2, Ordering::SeqCst);
    let err = n1
        .apply_definition_suspension_local(selection(), true)
        .await
        .expect_err("a partially repaired unchanged retry fails closed");
    assert_eq!(err.0, 503, "retryable: {err:?}");
    assert!(
        n1.deployment_log_reconcile.pending.load(Ordering::SeqCst),
        "the deferred partition keeps the reconcile pending"
    );
    n1.fail_partition_install_for_test
        .store(0, Ordering::SeqCst);
    n1.apply_definition_suspension_local(selection(), true)
        .await
        .expect("the retry succeeds once the partition recovers");
    assert!(!n1.deployment_log_reconcile.pending.load(Ordering::SeqCst));
    rf3_transfer_leadership(nodes, 0, 0).await;
    assert_deployment_parity(nodes).await;
    parity_shutdown(nodes, serve).await;
}

/// #2252: the same crash window for a definition SUSPENSION: partition 0
/// commits it, the proposer crashes before fan-out, and an unchanged
/// retry (`changed: false`, no events) on the new leader still repairs
/// every partition before answering.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_suspension_crash_between_commit_and_fanout_is_repaired_by_unchanged_retry() {
    use std::sync::atomic::Ordering;
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    rf3_transfer_leadership(nodes, 0, 0).await;
    rf3_deploy(&n0, vec![rf3_callee()], Vec::new()).await;
    assert_deployment_parity(nodes).await;
    let selection = || nano_falcon_protocol::DefinitionSelection::Id {
        process_definition_id: "callee".into(),
        version: None,
        tenant_id: None,
    };
    let suspended_everywhere = |p: u64| async move {
        let mut all = true;
        for node in nodes {
            all &= node
                .engine_handle_for(p)
                .expect("replica")
                .with(|j| j.engine().state().latest_active_process("callee").is_none())
                .await;
        }
        all
    };
    n0.crash_before_fanout_for_test
        .store(true, Ordering::SeqCst);
    assert!(
        n0.apply_definition_suspension_local(selection(), true)
            .await
            .is_err(),
        "the proposer crashed before answering"
    );
    parity_barrier(nodes).await;
    assert!(suspended_everywhere(0).await, "partition 0 committed it");
    for p in [1u64, 2] {
        for node in nodes {
            let active = node
                .engine_handle_for(p)
                .expect("replica")
                .with(|j| j.engine().state().latest_active_process("callee").is_some())
                .await;
            assert!(active, "the crash left partition {p} unsuspended");
        }
    }
    rf3_transfer_leadership(nodes, 0, 2).await;
    let outcomes = n2
        .apply_definition_suspension_local(selection(), true)
        .await
        .expect("the retry applies on the new leader");
    assert!(
        outcomes.iter().all(|o| !o.changed),
        "the retry is unchanged: {outcomes:?}"
    );
    rf3_transfer_leadership(nodes, 0, 0).await;
    assert_deployment_parity(nodes).await;
    for p in 0..3u64 {
        assert!(suspended_everywhere(p).await, "partition {p} is suspended");
    }
    parity_shutdown(nodes, serve).await;
}

/// #2284 review: a partition-log install reaches partition `p`'s leader
/// even when the caller's first candidate is not it — a non-leader replica
/// answers a retryable 503 and the next candidate is tried.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_install_from_a_non_leader_reaches_the_partition_leader() {
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    let events = rf3_deploy(&n0, vec![rf3_callee()], Vec::new()).await;
    let carried: Vec<Event> = events
        .iter()
        .filter(|e| e.is_deployment())
        .cloned()
        .collect();
    // Pick a follower of partition 1: proposing locally there is refused,
    // and the routed install still lands on the leader.
    let leader = n0
        .raft_registry()
        .get(1)
        .and_then(|part| part.raft.metrics().borrow().current_leader)
        .expect("partition 1 has a leader");
    let follower = nodes
        .into_iter()
        .find(|n| n.engine.topology().node_id as u64 != leader)
        .expect("RF3 has a follower");
    assert!(
        follower
            .propose_deployment_install_local(1, carried.clone(), Default::default(), None)
            .await
            .is_err()
    );
    follower
        .install_through_partition_log(1, carried, Default::default(), None)
        .await
        .expect("the install reaches partition 1's leader");
    assert_deployment_parity(nodes).await;
    parity_shutdown(nodes, serve).await;
}

/// #2284: a LATE delivery of an older deployment (the reconciler
/// re-proposing the whole set, or an install that lost a race with a newer
/// one) is applied idempotently in log order: it never regresses the newer
/// version, never wedges a replica's apply, and every replica of every
/// partition stays in parity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_late_older_deployment_replays_idempotently_in_log_order() {
    let (n0, n1, n2, serve) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    let v1 = rf3_deploy(&n0, vec![rf3_callee()], vec![rf3_drg()]).await;
    let v2_proc = ProcessBuilder::new("callee")
        .start_event("start")
        .service_task("work2", "callee-work-v2")
        .end_event("end")
        .connect("start", "work2")
        .connect("work2", "end")
        .build()
        .expect("valid callee v2");
    rf3_deploy(&n0, vec![v2_proc], Vec::new()).await;
    // Late, older: re-deliver v1's records into partitions 1 and 2 AFTER v2.
    for p in [1u64, 2] {
        nodes[p as usize]
            .propose_deployment_install_local(
                p,
                v1.iter().cloned().collect(),
                Default::default(),
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("late install on partition {p}: {e:?}"));
    }
    // And the reconciler re-proposing the whole current set.
    n0.deployment_log_reconcile
        .pending
        .store(true, std::sync::atomic::Ordering::SeqCst);
    n0.reconcile_deployment_logs().await;
    assert_deployment_parity(nodes).await;
    for p in 0..3u64 {
        for node in nodes {
            let latest = node
                .engine_handle_for(p)
                .expect("replica")
                .with(|j| {
                    j.engine()
                        .state()
                        .latest_active_process("callee")
                        .map(|d| d.version)
                })
                .await;
            assert_eq!(latest, Some(2), "partition {p}: v2 stays the latest");
        }
    }
    for p in [1u64, 2] {
        rf3_create_on(nodes, p, "callee").await;
    }
    parity_barrier(nodes).await;
    assert!(assert_replica_parity(nodes).await >= 2);
    parity_shutdown(nodes, serve).await;
}

/// #100 guard: under leader-durable RF=3 with leader-local activation and
/// lenient followers, a create/activate/complete workload with cold spill,
/// variable spill, lock expiry and timer firing leaves every replica with
/// the leader's exact Active-instance and non-terminal-job key sets once the
/// log is fully applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_agree_on_instance_and_job_state_after_full_apply() {
    let (node0, node1, node2, handles) = boot_parity_cluster().await;
    let nodes = [&node0, &node1, &node2];
    let mut tally = ParityTally::default();
    for _ in 0..3 {
        parity_workload_round(nodes, &mut tally).await;
    }
    assert!(tally.shed > 0, "cold spill engaged");
    assert!(
        tally.var_shed > 0,
        "variable spill engaged (Budget(0) sheds every spill candidate)"
    );
    assert!(tally.abandoned > 0, "leases were abandoned for expiry");
    assert!(tally.completed > 0, "intake jobs completed");
    assert!(
        tally.timed_completed > 0,
        "timers fired and their jobs completed"
    );

    parity_barrier(nodes).await;
    let active = assert_replica_parity(nodes).await;
    assert!(active > 0, "the parity comparison covers live instances");
    assert!(
        active < tally.created,
        "the parity comparison covers completed instances too"
    );
    parity_shutdown(nodes, handles).await;
}

/// #1483 guard: the Raft tick pre-check must see a timer whose instance is
/// COLD on the leader. Spilling before the tick used to leave the hot-only
/// gate blind, so `TriggerTimers` was never proposed and the timer never
/// fired (`do-timed` jobs never created). Now the hot ∪ cold probe proposes
/// the tick, which rehydrates the instance and fires the timer on every
/// replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_tick_fires_timers_of_cold_spilled_instances() {
    let (node0, node1, node2, handles) = boot_parity_cluster().await;
    let nodes = [&node0, &node1, &node2];
    for node in nodes {
        node.create_for_stream(Some("timed".into()), None, Default::default())
            .await
            .expect("timed create acks");
    }
    // Spill BEFORE the tick: every timed instance is cold on every replica,
    // so the leader's pre-check sees no hot timer at all.
    let spill = parity_force_spill(nodes).await;
    assert!(
        spill.cold >= 3,
        "every timed instance spilled (cold={}, var={})",
        spill.cold,
        spill.var
    );
    let far_future = now_millis() + 600_000;
    parity_tick(nodes, far_future).await;
    parity_barrier(nodes).await;
    let mut timed_completed = 0;
    for node in nodes {
        timed_completed += parity_activate_complete(node, "do-timed", 3).await;
    }
    assert_eq!(
        timed_completed, 3,
        "the tick fired the cold-spilled timers, so every do-timed job completes"
    );
    parity_shutdown(nodes, handles).await;
}

/// #100 guard, snapshot-install path: after the leader snapshots and PURGES
/// its log mid-workload, a learner rebuilt empty can only catch up by
/// installing the leader's snapshot (cold set included). It must then apply
/// the rest of the workload and agree with the leader key-for-key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learner_caught_up_by_snapshot_install_agrees_with_the_leader() {
    let (node0, node1, node2, handles) = boot_parity_cluster().await;
    let nodes = [&node0, &node1, &node2];
    let mut tally = ParityTally::default();
    parity_workload_round(nodes, &mut tally).await;
    parity_barrier(nodes).await;

    // Snapshot partition 0 on its leader, then purge the log it covers.
    let leader = node0.raft_registry().get(0).expect("node 0 hosts p0");
    let applied = leader
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|l| l.index)
        .expect("p0 applied the workload");
    leader
        .raft
        .trigger()
        .snapshot()
        .await
        .expect("trigger snapshot");
    let snap = leader
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .metrics(
            |m| m.snapshot.is_some_and(|s| s.index >= applied),
            "leader snapshot covers the applied workload",
        )
        .await
        .expect("leader builds its snapshot")
        .snapshot
        .expect("snapshot present")
        .index;
    leader
        .raft
        .trigger()
        .purge_log(snap)
        .await
        .expect("trigger purge");
    leader
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .metrics(
            |m| m.purged.is_some_and(|l| l.index >= snap),
            "leader purges its log up to the snapshot",
        )
        .await
        .expect("leader purges the snapshotted prefix");

    // Rebuild node 1's p0 member as an EMPTY receiver with a FRESH engine:
    // the purged prefix is unavailable, so the leader must install its snapshot.
    node1
        .raft_registry()
        .get(0)
        .expect("node 1 replicates p0")
        .raft
        .shutdown()
        .await
        .ok();
    node1
        .raft_replicas
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&0);
    assert!(
        node1.recover_shutdown_partition(0).await,
        "node 1 rebuilds its p0 member as a fresh receiver"
    );

    // More workload on top of the snapshot: completions of jobs the learner
    // only knows from the installed snapshot, plus new creates/timers/expiry.
    parity_workload_round(nodes, &mut tally).await;
    parity_barrier(nodes).await;

    let installed = node1
        .raft_registry()
        .get(0)
        .expect("rebuilt p0 member")
        .raft
        .metrics()
        .borrow()
        .snapshot
        .map(|s| s.index);
    assert!(
        installed.is_some_and(|i| i >= snap),
        "the rebuilt learner caught up by snapshot install (installed {installed:?}, purged to {snap})"
    );
    // #1664 review: the installed snapshot carried the leader's chain, so
    // the learner's claims are NOT silently disabled (a lost digest reads
    // as `None` / a different base, which `assert_no_divergence` skips):
    // at a common applied index both claims are present and equal.
    let mut common = None;
    for _ in 0..500 {
        let lead = node0.raft_registry().get(0).and_then(|p| p.digest_claim());
        let learner = node1.raft_registry().get(0).and_then(|p| p.digest_claim());
        if let (Some(l), Some(r)) = (lead, learner)
            && l.index == r.index
        {
            common = Some((l, r));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let (lead, learner) =
        common.expect("leader and learner both claim a digest at a common applied index");
    assert_eq!(
        lead, learner,
        "the learner continues the leader's chain after the snapshot install"
    );
    assert!(
        tally.shed > 0 && tally.var_shed > 0 && tally.completed > 0 && tally.timed_completed > 0,
        "cold and variable spill both engaged, and both job types completed"
    );
    let active = assert_replica_parity(nodes).await;
    assert!(active > 0, "the parity comparison covers live instances");
    parity_shutdown(nodes, handles).await;
}

/// #100 candidate (a) = #1405: a follower whose own cold row is UNREADABLE
/// when a replicated completion arrives must not silently advance past the
/// entry with the instance stranded `Active`. Either it fails closed (does not
/// reach the leader's applied index) or, once applied, it agrees with the
/// leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "candidate (a) of #100 is #1405; enable when PR #1452 (fail closed on unreadable state during apply) lands"]
async fn a_follower_with_an_unreadable_cold_row_never_diverges_silently() {
    let (node0, node1, node2, handles) = boot_parity_cluster().await;
    let nodes = [&node0, &node1, &node2];
    let (instance_key, _) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("create acks");
    assert_eq!(partition_of(instance_key), 0);
    parity_barrier(nodes).await;
    let follower = node1.engine_handle_for(0).expect("node 1 replica of p0");
    assert!(follower.with(|j| j.force_cold_spill_all()).await > 0);
    assert!(
        node1
            .spill_config
            .as_ref()
            .expect("spill configured")
            .store
            .corrupt_cold_row(instance_key),
        "inject an unreadable cold row on the follower"
    );

    assert_eq!(
        parity_activate_complete(&node0, "do-work", 1).await,
        1,
        "the leader activates and completes the job"
    );
    let idx = node0
        .raft_registry()
        .get(0)
        .expect("leader p0")
        .raft
        .metrics()
        .borrow()
        .last_log_index
        .expect("leader has a log after the completion");
    let follower_p0 = node1.raft_registry().get(0).expect("follower p0");
    let reached = follower_p0
            .raft
            .wait(Some(std::time::Duration::from_secs(30)))
            .metrics(
                |m| {
                    m.state == openraft::ServerState::Shutdown
                        || m.last_applied.is_some_and(|l| l.index >= idx)
                },
                "follower applies the completion or fails closed",
            )
            .await
            .expect("follower neither applied the completion nor failed closed (a bare timeout is a failure)");
    let applied_idx = reached.last_applied.map(|l| l.index);
    let reached = applied_idx.is_some_and(|i| i >= idx);
    if !reached {
        // Fail-closed branch: the follower must have entered Shutdown AND
        // must not have applied the completion entry.
        assert!(
            follower_p0.is_shutdown(),
            "follower stopped short of the completion without failing closed"
        );
        assert!(
            applied_idx.is_none_or(|i| i < idx),
            "a fail-closed follower must not apply the completion (applied {applied_idx:?}, completion at {idx})"
        );
    } else {
        let still_live = follower
            .with(move |j| {
                let mut live = std::collections::BTreeSet::new();
                j.collect_live_instance_keys(&mut live);
                live.contains(&instance_key)
            })
            .await;
        assert!(
            !still_live,
            "follower advanced past the completion but still holds {instance_key} live"
        );
    }
    parity_shutdown(nodes, handles).await;
}

fn self_observed_failover_leader(views: &[(u64, Option<u64>); 2]) -> Option<usize> {
    views
        .iter()
        .position(|(node_id, leader)| *leader == Some(*node_id))
}

#[test]
fn failover_readiness_uses_each_survivors_own_view() {
    let observations = [None, Some(0), Some(1), Some(2), Some(99)];
    for first in observations {
        for second in observations {
            let views = [(1, first), (2, second)];
            match self_observed_failover_leader(&views) {
                Some(index) => assert_eq!(
                    views[index].1,
                    Some(views[index].0),
                    "a peer report cannot make another survivor ready: {views:?}"
                ),
                None => assert!(
                    views.iter().all(|(id, leader)| *leader != Some(*id)),
                    "a self-observed leader must be selected: {views:?}"
                ),
            }
        }
    }
}

/// Polls survivors until one sees itself leading partition `p`. A peer's
/// report does not establish that the returned node's local routes are ready.
async fn wait_new_leader<'a>(n1: &'a ServerImpl, n2: &'a ServerImpl, p: u64) -> &'a ServerImpl {
    use crate::raft::RaftPartition;
    let leader_of = |node: &ServerImpl, p: u64| -> Option<u64> {
        node.raft_registry()
            .get(p)
            .and_then(|part: Arc<RaftPartition>| part.raft.metrics().borrow().current_leader)
    };
    let nodes = [n1, n2];
    for _ in 0..500 {
        let views = nodes.map(|node| (node.engine.topology().node_id as u64, leader_of(node, p)));
        if let Some(index) = self_observed_failover_leader(&views) {
            return nodes[index];
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("survivors must re-elect a leader for partition {p}");
}

/// Blocks until `node` has *observed* a peer as the leader of at least one
/// partition (`leader_node_for_create()` is `Some`).
///
/// The "leads nothing" forward tests make `node0` lead nothing by shutting
/// down its Raft groups. Once shut down those groups stop receiving
/// AppendEntries, so `node0` can no longer learn who leads a partition — the
/// forward path then relies entirely on the peer-leader view `node0` *already*
/// held when it was still a live follower. `boot_rf3_intake_cluster` only
/// guarantees "node `p` leads partition `p`"; it does NOT guarantee `node0`
/// (a voter/follower for the partitions it doesn't lead) has yet recorded
/// their leaders. On a contended CI runner that record can lag, leaving
/// `node0` blind after the shutdown and shedding a spurious 503. Waiting for
/// the view here — while the groups are still up, so heartbeats keep it
/// converging — makes the forward deterministic without touching production.
async fn wait_until_observes_peer_leader(node: &ServerImpl) {
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if node.leader_node_for_create().is_some() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("node must observe a peer partition leader before it leads nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_placement_routes_to_the_current_leader_after_failover() {
    // #2690 red/green at the server level: node 1 loses leadership of the one
    // partition it owns (its group shuts down, a survivor takes over). Create
    // placement from node 2 must then route partition 1's slot to the NEW
    // leader; routing to the static owner (node 1, which leads nothing) can
    // never commit on partition 1.
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;
    let part1 = node1
        .raft_registry()
        .get(1)
        .expect("node1 hosts partition 1");
    part1.raft.shutdown().await.ok();
    let new_leader = wait_new_leader(&node0, &node2, 1).await;
    let new_id = new_leader.engine.topology().node_id;
    assert_ne!(new_id, 1);
    let expected = if new_id == 2 { None } else { Some(new_id) };
    let mut observed = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if node2.create_target_of(1) == expected {
            observed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        observed,
        "partition 1 creates must target its new leader node {new_id}"
    );
    // A full round-robin sweep through every placement entry point never
    // targets the deposed owner.
    let n = node2.engine.partition_count();
    for _ in 0..n {
        assert_ne!(node2.next_create_placement_leader_aware(), Some(1));
        assert_ne!(
            node2.next_create_placement_leader_aware_avoiding(&[]),
            Some(1)
        );
        assert_ne!(node2.next_create_placement_weighted(&[]), Some(1));
    }
    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failover_preserves_every_in_flight_instance() {
    // s3-test: quorum-scale survival. Many instances commit through partition
    // 0's leader; after the leader is killed, the NEW leader must activate and
    // complete EVERY one of them (no data loss across the failover, not just a
    // single instance).
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;

    const N: usize = 12;
    // Pin every create to partition 0 by proposing directly to its Raft
    // group. Cluster-wide leader-aware placement now spreads stream creates
    // across EVERY partition (a producer on one gateway drives the whole
    // cluster), so `create_for_stream` no longer lands all creates on
    // partition 0. This test specifically exercises failover durability for
    // the instances committed through partition 0's leader, so it targets
    // that partition explicitly.
    let part0 = node0
        .raft_registry()
        .get(0)
        .expect("node0 leads partition 0");
    let mut instances = Vec::new();
    for _ in 0..N {
        let item = part0
            .propose_result(
                Command::create_instance_full("intake", Default::default(), Vec::new(), None),
                now_millis(),
            )
            .await
            .expect("raft-routed create commits via quorum");
        assert!(item.error.is_none(), "create rejected: {:?}", item.error);
        let key = item
            .events
            .iter()
            .find_map(Event::instance_key)
            .expect("create produced an instance key");
        assert_eq!(nanobpmn_engine_core::partition_of(key), 0);
        instances.push(key);
    }

    // Kill the leader.
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    let new_leader = wait_new_leader(&node1, &node2, 0).await;

    // Drain + complete every parked job on the new leader.
    let mut completed = 0usize;
    for _ in 0..2000 {
        let jobs = new_leader
            .activate_for_stream("do-work", "w", N, 60_000, None)
            .await;
        for j in jobs {
            let job_key = j.job_key.0.parse::<u64>().expect("numeric job key");
            new_leader
                .complete_job_for_stream(job_key, Default::default(), None, None)
                .await
                .expect("complete commits via the new quorum")
                .wait()
                .await;
            completed += 1;
        }
        if completed >= N {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(completed, N, "every job re-offers on the new leader");

    let handle = new_leader
        .engine_handle_for(0)
        .expect("new leader materializes partition 0");
    for key in instances {
        let mut done = false;
        for _ in 0..400 {
            if handle
                .with(move |journal| journal.engine().is_completed(key))
                .await
            {
                done = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(done, "instance {key} must complete on the new leader");
    }

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_key_reads_reach_the_owner_read_model_while_a_peer_leads() {
    // #2130: in quorum mode only the STATIC OWNER projects a partition into
    // its read model (a replica engine has no exporter, whether or not it
    // leads). Once a peer holds Raft leadership of the owner's partition —
    // e.g. the owner restarted after its peers re-elected — a by-key read
    // must still reach the owner. Routing it to the leader served a false
    // 404 for every instance of the partition, from every non-owner node.
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;

    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("raft-routed create commits via quorum");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);

    // Move partition 0's leadership off its owner (node 0) to node 1, with
    // the owner alive and following.
    let leader_of = |node: &ServerImpl| {
        node.raft_registry()
            .get(0)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
    };
    let mut moved = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if [&node0, &node1, &node2]
            .iter()
            .all(|n| leader_of(n) == Some(1))
        {
            moved = true;
            break;
        }
        if leader_of(&node1) != Some(1)
            && let Some(part) = node1.raft_registry().get(0)
        {
            part.raft.trigger().elect().await.ok();
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(moved, "every node agrees node 1 leads partition 0");

    // Every node routes the read to the owner's read model; the owner
    // serves it locally.
    assert_eq!(node0.read_route(instance_key), None);
    assert_eq!(node1.read_route(instance_key), Some(0));
    assert_eq!(node2.read_route(instance_key), Some(0));

    use apis::process_instance::GetProcessInstanceResponse as R;
    let path = models::GetProcessInstancePathParams {
        process_instance_key: instance_key.to_string(),
    };
    for node in [&node0, &node1, &node2] {
        match node.get_process_instance_impl(&path).await.unwrap() {
            R::Status200_TheProcessInstanceIsSuccessfullyReturned(r) => {
                assert_eq!(r.process_instance_key.0, instance_key.to_string());
            }
            other => panic!(
                "node {} must serve the instance while a peer leads, got {other:?}",
                node.engine.topology().node_id
            ),
        }
    }

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rest_mutations_follow_leadership_across_a_failover() {
    // s3-query-follow: a by-key REST MUTATION (here completeJob) issued
    // against a node that is NOT the partition's leader must forward to the
    // CURRENT leader, not the dead static owner. After the owner is killed,
    // a REST completeJob sent to the surviving follower must reach the
    // re-elected leader and drive the instance to completion.
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;

    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("raft-routed create commits via quorum");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);

    // Kill the leader/owner: shut down all of node 0's Raft groups.
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    let new_leader = wait_new_leader(&node1, &node2, 0).await;
    let new_leader_id = new_leader.engine.topology().node_id;
    let other = if new_leader_id == node1.engine.topology().node_id {
        &node2
    } else {
        &node1
    };

    // `other` (the survivor we drive the REST mutation through) may momentarily
    // lag the election: its partition-0 view can still read leaderless right after
    // `wait_new_leader` observed the leader on the other survivor. Issuing the
    // by-key mutation in that window would route it nowhere useful (the owner is
    // dead). Wait until `other` agrees on the new leader so `route_by_leader`
    // forwards to it — the exact behaviour this test asserts.
    let mut other_converged = false;
    for _ in 0..400 {
        if other
            .raft_registry()
            .get(0)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
            == Some(new_leader_id as u64)
        {
            other_converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        other_converged,
        "the follower survivor converges on the new leader before the REST mutation"
    );

    // Activate the parked job on the new leader to obtain its key.
    let mut job_key = None;
    for _ in 0..400 {
        let jobs = new_leader
            .activate_for_stream("do-work", "w", 10, 60_000, None)
            .await;
        if let Some(j) = jobs.into_iter().next() {
            job_key = Some(j.job_key.0.parse::<u64>().expect("numeric job key"));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let job_key = job_key.expect("the parked job activates on the new leader");

    // Complete the job via the REST handler on the NON-leader survivor. Its
    // route_by_leader must forward to the new leader (not the dead owner),
    // so the call succeeds rather than 502-ing against node 0.
    let path = models::CompleteJobPathParams {
        job_key: job_key.to_string(),
    };
    let resp = other
        .complete_job_impl(&path, &None)
        .await
        .expect("complete_job_impl returns Ok");
    assert!(
        matches!(
            resp,
            apis::job::CompleteJobResponse::Status204_TheJobWasCompletedSuccessfully
        ),
        "a REST completeJob on a follower forwards to the new leader and succeeds after failover"
    );

    // The instance reaches completion on the new leader.
    let handle = new_leader
        .engine_handle_for(0)
        .expect("new leader materializes partition 0");
    let mut completed = false;
    for _ in 0..400 {
        if handle
            .with(move |journal| journal.engine().is_completed(instance_key))
            .await
        {
            completed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        completed,
        "the instance completes after a REST mutation routed through the new leader"
    );

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_deletion_follows_leadership_to_a_non_owning_replica() {
    // #1948 review: after the static owner's Raft groups go down, the new
    // partition leader is a replica that owns no read-model shard for the
    // partition. Deleting an ended instance there must resolve the
    // instance's history through the OWNING shard (the static owner's
    // read model), not 404 from the leader's own shard-less store.
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;

    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("raft-routed create commits via quorum");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);
    assert!(matches!(
        node0.cancel_instance_core(instance_key, None).await,
        CancelInstanceOutcome::Canceled
    ));
    let mut terminated = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if node0
            .store
            .process_instance(instance_key)
            .is_some_and(|r| r.state == ProcessInstanceState::Terminated)
        {
            terminated = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        terminated,
        "the owner's read model projects the termination"
    );

    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    let new_leader = wait_new_leader(&node1, &node2, 0).await;
    assert_eq!(
        new_leader.remote_owner_of(instance_key),
        Some(0),
        "the new leader is a non-owning replica"
    );
    assert!(
        new_leader.store.process_instance(instance_key).is_none(),
        "the non-owning leader has no read-model row for the instance"
    );

    let outcome = new_leader
        .delete_process_instance_history_core(instance_key, None)
        .await;
    let detail = match outcome {
        TransitionInstanceOutcome::Ok => None,
        TransitionInstanceOutcome::Conflict(d) => Some(format!("409 {d}")),
        TransitionInstanceOutcome::NotFound(d) => Some(format!("404 {d}")),
        TransitionInstanceOutcome::Unavailable(d) => Some(format!("503 {d}")),
        TransitionInstanceOutcome::Internal(d) => Some(format!("500 {d}")),
    };
    assert_eq!(
        detail, None,
        "deletion on a non-owning leader must resolve via the owning shard"
    );

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_create_on_a_node_that_leads_nothing_forwards_to_a_peer_leader() {
    // s3-create-forward: when a node leads NO partition (here because its Raft
    // groups were shut down while its gateway/peer links stay up), a stream
    // create must FORWARD to a peer that leads a partition and commit there,
    // instead of shedding a retryable 503. Exercises both the leads-nothing
    // forward and the Raft-aware peer-side create_forwarded path.
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;

    // Shut down node 0's Raft groups: node 0 now leads nothing, but its
    // ServerImpl and peer uplinks remain alive. Survivors re-elect.
    //
    // First wait until node 0 has observed a peer leader while its groups are
    // still up: once shut down it can no longer learn one, and the forward
    // relies on the view it already holds (see `wait_until_observes_peer_leader`).
    wait_until_observes_peer_leader(&node0).await;
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    // Every partition must have a survivor leader before node 0 forwards.
    for p in 0..3u64 {
        let _ = wait_new_leader(&node1, &node2, p).await;
    }

    // The create on node 0 (which leads nothing) must succeed by forwarding to
    // a peer leader rather than returning 503/500.
    let (instance_key, _sync) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("a create on a node that leads nothing forwards to a peer leader");

    // The instance is committed on a survivor that leads its partition.
    let p = nanobpmn_engine_core::partition_of(instance_key);
    let leader = wait_new_leader(&node1, &node2, p).await;
    let handle = leader
        .engine_handle_for(p)
        .expect("the leader materializes the instance's partition");
    let mut present = false;
    for _ in 0..200 {
        if handle
            .with(move |journal| journal.engine().instance(instance_key).is_some())
            .await
        {
            present = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        present,
        "the forwarded create is committed on the peer leader's partition"
    );

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rest_create_replicates_through_raft_and_awaits_completion() {
    // s3-rest-create: the REST createProcessInstance path must go through Raft
    // under RF>=2 (not the legacy stage-1 direct apply), so the instance is
    // quorum-replicated and survives a node failure. Also exercises the
    // awaitCompletion path through Raft for an auto-completing process: the
    // synchronous-completion wait observes the read model by key and must
    // report processCompleted=true with no lost wakeup.
    use apis::process_instance::CreateProcessInstanceResponse as Resp;
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;

    let mut instr = models::ProcessInstanceCreationInstructionById::new("auto".to_string());
    instr.await_completion = Some(true);
    instr.request_timeout = Some(5000);
    let body = models::ProcessInstanceCreationInstruction::from(instr);

    let resp = node0
        .create_process_instance_impl(&body)
        .await
        .expect("rest create returns a response");
    let result = match resp {
        Resp::Status200_TheProcessInstanceWasCreated(r) => r,
        other => panic!("rest create through raft should be 200, got {other:?}"),
    };
    assert!(
        result.process_completed,
        "the auto-completing process reports completion via awaitCompletion through Raft"
    );
    let instance_key: u64 = result
        .process_instance_key
        .0
        .parse()
        .expect("numeric instance key");

    // The instance's partition must APPLY on a FOLLOWER too — proof the REST
    // create replicated through Raft rather than applying only locally. We
    // check the follower's Raft applied index converges to the leader's
    // (lockstep apply) rather than engine residency: the process
    // auto-completes, and a follower has no exporter, so `apply` reclaims the
    // terminal shell the instant the complete applies (the RF>1 leak fix) —
    // it is correctly gone from the follower's hot state.
    let p = nanobpmn_engine_core::partition_of(instance_key);
    let leader_part = node0
        .raft_registry()
        .get(p)
        .expect("node 0 hosts partition p");
    let follower_part = if leader_part.raft.metrics().borrow().current_leader == Some(1) {
        node2.raft_registry().get(p)
    } else {
        node1.raft_registry().get(p)
    }
    .expect("a follower hosts the instance's partition");
    let target = leader_part
        .raft
        .metrics()
        .borrow()
        .last_applied
        .map(|l| l.index)
        .unwrap_or(0);
    let mut present = false;
    for _ in 0..200 {
        let applied = follower_part
            .raft
            .metrics()
            .borrow()
            .last_applied
            .map(|l| l.index)
            .unwrap_or(0);
        if applied >= target {
            present = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        present,
        "the REST-created instance's log replicated and applied on a follower's partition"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rest_create_on_a_node_that_leads_nothing_forwards_to_a_peer_leader() {
    // s3-rest-create: a REST create on a node that leads NO partition (its Raft
    // groups shut down while its gateway stays up) must FORWARD to a peer
    // leader and commit there, returning 200 — not shed a 503.
    use apis::process_instance::CreateProcessInstanceResponse as Resp;
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;

    // Wait until node 0 has observed a peer leader before its groups go down,
    // so the leads-nothing forward has a target it can no longer learn once
    // shut down (see `wait_until_observes_peer_leader`).
    wait_until_observes_peer_leader(&node0).await;
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    for p in 0..3u64 {
        let _ = wait_new_leader(&node1, &node2, p).await;
    }

    let body = models::ProcessInstanceCreationInstruction::from(
        models::ProcessInstanceCreationInstructionById::new("intake".to_string()),
    );
    let resp = node0
        .create_process_instance_impl(&body)
        .await
        .expect("rest create returns a response");
    let result = match resp {
        Resp::Status200_TheProcessInstanceWasCreated(r) => r,
        other => panic!("a leads-nothing rest create should forward and 200, got {other:?}"),
    };
    let instance_key: u64 = result
        .process_instance_key
        .0
        .parse()
        .expect("numeric instance key");

    let p = nanobpmn_engine_core::partition_of(instance_key);
    let leader = wait_new_leader(&node1, &node2, p).await;
    let handle = leader
        .engine_handle_for(p)
        .expect("the leader materializes the instance's partition");
    let mut present = false;
    for _ in 0..200 {
        if handle
            .with(move |journal| journal.engine().instance(instance_key).is_some())
            .await
        {
            present = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        present,
        "the forwarded REST create is committed on the peer leader's partition"
    );

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// Sum of the Raft applied indexes of every partition `node` hosts.
fn raft_applied_total(node: &ServerImpl) -> u64 {
    (0..node.engine.topology().num_partitions)
        .filter_map(|p| node.raft_registry().get(p))
        .map(|part| {
            part.raft
                .metrics()
                .borrow()
                .last_applied
                .map(|l| l.index)
                .unwrap_or(0)
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_decision_evaluate_and_delete_replicate_through_raft() {
    // #1305 review: a standalone evaluation (and its deletion) is a durable
    // write, so under Raft it must enter the replicated log — never a direct
    // local-journal apply that a failover would lose.
    use apis::decision_definition::EvaluateDecisionResponse as Resp;
    use apis::decision_instance::DeleteDecisionInstanceResponse as DelResp;
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert("greet-drg".to_string(), "greet.dmn".to_string());
    let (_r, events) = node0
        .deploy_resources_locally(
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![issue_1292_drg("hallo")],
            &drg_names,
            "<default>",
        )
        .await
        .expect("deploy the DRG on the owner");
    node1
        .install_replicated_deployment(events.to_vec(), None)
        .await
        .expect("deployment install");
    node2
        .install_replicated_deployment(events.to_vec(), None)
        .await
        .expect("deployment install");

    let before = raft_applied_total(&node0);
    let mut variables = std::collections::HashMap::new();
    variables.insert(
        "lang".to_string(),
        nanobpm_gateway_rest::types::Object(serde_json::json!("de")),
    );
    let mut by_id = models::DecisionEvaluationById::new("root".to_string());
    by_id.variables = Some(variables);
    let resp = node0
        .evaluate_decision_impl(
            &models::DecisionEvaluationInstruction::DecisionEvaluationById(by_id),
        )
        .await
        .expect("evaluate returns a response");
    let result = match resp {
        Resp::Status200_TheDecisionWasEvaluated(r) => r,
        other => panic!("evaluate through raft should be 200, got {other:?}"),
    };
    let after_eval = raft_applied_total(&node0);
    assert!(
        after_eval > before,
        "the evaluation entered the Raft log ({before} -> {after_eval})"
    );

    // The leader's read model projects the rows; delete them through Raft.
    let key: u64 = result
        .decision_evaluation_key
        .0
        .parse()
        .expect("numeric key");
    let mut projected = false;
    for _ in 0..250 {
        if !node0
            .store
            .decision_instances_by_evaluation_key(key)
            .is_empty()
        {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(projected, "the evaluation projects decision-instance rows");
    let deleted = node0
        .delete_decision_instance_impl(
            &models::DeleteDecisionInstancePathParams {
                decision_evaluation_key: result.decision_evaluation_key.0.clone(),
            },
            &None,
        )
        .await
        .expect("delete returns a response");
    assert!(
        matches!(
            deleted,
            DelResp::Status204_TheDecisionInstanceIsMarkedForDeletion
        ),
        "{deleted:?}"
    );
    let after_delete = raft_applied_total(&node0);
    assert!(
        after_delete > after_eval,
        "the deletion entered the Raft log ({after_eval} -> {after_delete})"
    );
}

/// #1307: the cross-partition routing pump (subscription opening routed to
/// the correlation-key partition, and the message publish on that partition)
/// must enter the target partition's Raft log, not apply on the owner's
/// engine around it. Proven under the failure it guards: after the routed
/// subscription opens, the partition's leader is KILLED; the newly elected
/// leader must still hold the subscription and correlate the publish, and
/// the parked instance must advance on every surviving replica. Before the
/// fix the open was applied directly on the owner, so no other replica ever
/// had the subscription and the failover silently lost it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_partition_message_routing_replicates_through_raft_and_survives_failover() {
    let waiter = ProcessBuilder::new("waiter")
        .start_event("start")
        .message_intermediate_catch_event("catch", "go", "orderId")
        .end_event("end")
        .connect("start", "catch")
        .connect("catch", "end")
        .build()
        .expect("valid waiter process");
    let (node0, node1, node2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, vec![waiter]).await;

    // A correlation key whose subscription lives on partition 1 (led by the
    // peer node 1), while the instance lives on partition 0 (node 0).
    let sub_partition = 1u64;
    let order_id = (0..)
        .map(|i| format!("order-{i}"))
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 3) == sub_partition)
        .expect("some key hashes to partition 1");

    let leader_applied = |nodes: &[&ServerImpl], p: u64| -> Option<u64> {
        nodes.iter().find_map(|n| {
            let part = n.raft_registry().get(p)?;
            let metrics = part.raft.metrics();
            let metrics = metrics.borrow();
            (metrics.current_leader == Some(n.engine.topology().node_id as u64))
                .then(|| metrics.last_applied.map(|l| l.index).unwrap_or(0))
        })
    };
    let all = [&node0, &node1, &node2];
    let p1_before = leader_applied(&all, sub_partition).expect("partition 1 has a leader at boot");

    let mut vars = std::collections::BTreeMap::new();
    vars.insert("orderId".to_string(), Value::Str(order_id.clone()));
    let (instance_key, _) = node0
        .create_for_stream(Some("waiter".into()), None, vars)
        .await
        .expect("raft-routed create commits");
    let instance_partition = partition_of(instance_key);
    assert_ne!(
        instance_partition, sub_partition,
        "routing is cross-partition"
    );

    // Every replica of partition 1 must hold the routed subscription — it
    // can only get there through partition 1's replicated log.
    let has_sub = |node: &ServerImpl| {
        let node = node.clone();
        async move {
            let Some(handle) = node.engine_handle_for(sub_partition) else {
                return false;
            };
            handle
                .with(move |j| {
                    j.state()
                        .message_subscriptions
                        .values()
                        .any(|s| s.instance_key == instance_key)
                })
                .await
        }
    };
    let mut replicated = false;
    for _ in 0..250 {
        if has_sub(&node0).await && has_sub(&node1).await && has_sub(&node2).await {
            replicated = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        replicated,
        "the routed subscription open must replicate to every partition-1 replica"
    );
    let p1_after_open = leader_applied(&all, sub_partition).expect("partition 1 leader");
    assert!(
        p1_after_open > p1_before,
        "the routed subscription open entered partition 1's Raft log ({p1_before} -> {p1_after_open})"
    );

    // Kill partition 1's leader (node 1): stop every Raft group it hosts and
    // its peer endpoint, so a surviving replica must take over partition 1.
    for p in 0..3u64 {
        if let Some(part) = node1.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    handles[1].abort();
    let survivors = [&node0, &node2];
    let mut new_leader = None;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        new_leader = leader_applied(&survivors, sub_partition);
        if new_leader.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let p1_failover = new_leader.expect("a survivor is elected partition-1 leader");

    // The election poll above fires on the NEW leader's own metrics, which
    // can precede node 0 learning of the leadership change — and the publish
    // below routes through NODE 0's leader view. Wait until node 0's
    // partition-1 view agrees on a surviving leader, or the publish can
    // still target dead node 1 and fail despite a replicated subscription.
    let mut node0_view = None;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        node0_view = node0
            .raft_registry()
            .get(sub_partition)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
            .and_then(|leader| u32::try_from(leader).ok());
        if node0_view.is_some_and(|l| l != 1) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        node0_view.is_some_and(|l| l != 1),
        "node 0 must observe the partition-1 leadership move off dead node 1 before publishing (view: {node0_view:?})"
    );

    // Observe the instance partition on both survivors (the leader's own
    // engine and the follower replica) so completion is asserted per replica.
    let taps = [
        tap_replica_events(&node0, instance_partition).await,
        tap_replica_events(&node2, instance_partition).await,
    ];

    // Publish through the surviving gateway: the correlation is proposed on
    // the NEW partition-1 leader, and the routed continuation advances the
    // instance through partition 0's log.
    let (message_key, _) = node0
        .correlate_message_cluster("go".into(), order_id, None, None, None)
        .await
        .expect("publish succeeds");
    assert!(message_key.is_some(), "the new leader minted a message key");
    let p1_after_publish = leader_applied(&survivors, sub_partition).expect("partition 1 leader");
    assert!(
        p1_after_publish > p1_failover,
        "the routed correlation entered partition 1's Raft log ({p1_failover} -> {p1_after_publish})"
    );

    let mut done = [false, false];
    for _ in 0..250 {
        for (seen, tap) in done.iter_mut().zip(&taps) {
            while let Ok(batch) = tap.try_recv() {
                *seen |= batch.events.iter().any(|e| {
                        matches!(e, Event::ProcessInstanceCompleted { instance_key: k } if *k == instance_key)
                    });
            }
        }
        if done.iter().all(|d| *d) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        done.iter().all(|d| *d),
        "the message correlated after failover must complete the instance on every surviving replica (node0, node2): {done:?}"
    );

    for node in survivors {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles {
        h.abort();
    }
}

/// #1582: bounded re-drive of a routed forward across an RF=3 leader change.
/// Deterministic fixture: the FIRST forward of the routed subscription open
/// is forced to fail with a test barrier — the source's peer view of the
/// subscription partition's owner (node 1) is fault-injected unreachable for
/// exactly the first attempt, then healed — so the re-drive path is
/// exercised by construction, not by racing an election. Node 1 is then
/// stopped (a real leader change), and the re-drive must re-resolve the new
/// leader and deliver, with exactly-once effects: one instance, exactly one
/// armed subscription on every surviving replica, one completion — and no
/// resurrection of the subscription after the correlation closes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routed_forward_is_redriven_across_a_leader_change() {
    let waiter = ProcessBuilder::new("waiter")
        .start_event("start")
        .message_intermediate_catch_event("catch", "go", "orderId")
        .end_event("end")
        .connect("start", "catch")
        .connect("catch", "end")
        .build()
        .expect("valid waiter process");
    let (node0, node1, node2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, vec![waiter]).await;
    let sub_partition = 1u64;
    let order_id = (0..)
        .map(|i| format!("redrive-{i}"))
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 3) == sub_partition)
        .expect("some key hashes to partition 1");

    // Force the FIRST forward to fail deterministically: from node 0's peer
    // view, node 1 (partition 1's current leader) is unreachable. `fail_node`
    // drops the cached link and fails the dial, so attempt 0 is a transient
    // transport failure regardless of election timing. `PeerSet` is `Clone`
    // over shared state, so healing through this handle lifts the barrier.
    let node0_peers = node0.peers.clone();
    node0_peers.fail_node(1).await;

    let create = {
        let node = node0.clone();
        let order = order_id.clone();
        tokio::spawn(async move {
            let mut vars = std::collections::BTreeMap::new();
            vars.insert("orderId".to_string(), Value::Str(order));
            node.create_for_stream(Some("waiter".into()), None, vars)
                .await
        })
    };
    // Wait until the re-drive has actually retried once — proof the first
    // forward failed — then heal the link so the NEXT attempt can deliver.
    let mut retried = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if node0.route_redrives.load(Ordering::Relaxed) > 0 {
            retried = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        retried,
        "the first forward must fail under the injected partition, forcing a re-drive"
    );
    // Now stop node 1 for real (the leader change) and heal the source's
    // peer view so the re-drive re-resolves and reaches the NEW leader.
    for p in 0..3u64 {
        if let Some(part) = node1.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    handles[1].abort();
    node0_peers.heal_node(1).await;

    let (instance_key, _) = create
        .await
        .expect("create task")
        .expect("create commits on partition 0 (quorum node0+node2)");
    assert_ne!(partition_of(instance_key), sub_partition);

    let sub_count = |node: &ServerImpl| {
        let node = node.clone();
        async move {
            let Some(handle) = node.engine_handle_for(sub_partition) else {
                return 0usize;
            };
            handle
                .with(move |j| {
                    j.state()
                        .message_subscriptions
                        .values()
                        .filter(|s| {
                            s.instance_key == instance_key
                                && s.state == nanobpmn_engine_core::MessageSubscriptionState::Open
                        })
                        .count()
                })
                .await
        }
    };
    let mut delivered = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if sub_count(&node0).await == 1 && sub_count(&node2).await == 1 {
            delivered = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        delivered,
        "the re-drive must deliver the routed open to the new partition-1 leader"
    );
    // The re-drive was already proven above (the test waited for the first
    // retry before healing the barrier), so no second timing-dependent
    // assertion on `route_redrives` is needed here.
    let instances = node0
        .engine_handle_for(partition_of(instance_key))
        .expect("instance partition")
        .with(|j| j.state().instances.len())
        .await;
    assert_eq!(instances, 1, "exactly one instance");

    let taps = [
        tap_replica_events(&node0, partition_of(instance_key)).await,
        tap_replica_events(&node2, partition_of(instance_key)).await,
    ];
    let (message_key, _) = node0
        .correlate_message_cluster("go".into(), order_id.clone(), None, None, None)
        .await
        .expect("publish succeeds");
    assert!(message_key.is_some());
    let mut completions = [0usize, 0usize];
    for _ in 0..250 {
        for (n, tap) in completions.iter_mut().zip(&taps) {
            while let Ok(batch) = tap.try_recv() {
                *n += batch
                        .events
                        .iter()
                        .filter(|e| matches!(e, Event::ProcessInstanceCompleted { instance_key: k } if *k == instance_key))
                        .count();
            }
        }
        if completions.iter().all(|n| *n >= 1) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        completions,
        [1, 1],
        "exactly one completion per surviving replica"
    );

    // No resurrection: the correlated subscription is no longer open and
    // stays so (a late re-delivery of the open is deduped), and a second
    // publish correlates nothing.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        sub_count(&node0).await,
        0,
        "no resurrected subscription (node0)"
    );
    assert_eq!(
        sub_count(&node2).await,
        0,
        "no resurrected subscription (node2)"
    );
    let (_, correlated) = node0
        .correlate_message_cluster("go".into(), order_id, None, None, None)
        .await
        .expect("second publish succeeds");
    assert_eq!(correlated, None, "nothing left to correlate");

    for node in [&node0, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_instance_replicates_through_raft() {
    // #1306: cancelling a running instance is a durable operator mutation, so
    // under Raft it must enter the replicated log — never a direct local
    // apply a failover would lose. Mirrors the #1305 decision test: assert the
    // Raft applied index advances when the REST/console cancel path runs.
    use apis::process_instance::CreateProcessInstanceResponse as Resp;
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;
    let nodes = [&node0, &node1, &node2];

    // The applied index of partition `p`'s group on the node that currently
    // leads it. A create response guarantees only that the LEADER applied the
    // entry; followers apply asynchronously, so a cluster-wide sum cannot
    // distinguish "the cancel replicated" from "a follower applied the
    // earlier create after the baseline was sampled". The leader's own index
    // for the owning partition can only advance past the create via a NEW
    // committed entry — exactly what this regression guards.
    let leader_applied = |p: u64| -> Option<u64> {
        nodes.iter().find_map(|n| {
            let part = n.raft_registry().get(p)?;
            let metrics = part.raft.metrics();
            let metrics = metrics.borrow();
            (metrics.current_leader == Some(n.engine.topology().node_id as u64))
                .then(|| metrics.last_applied.map(|l| l.index).unwrap_or(0))
        })
    };

    let body = models::ProcessInstanceCreationInstruction::from(
        models::ProcessInstanceCreationInstructionById::new("intake".to_string()),
    );
    let resp = node0
        .create_process_instance_impl(&body)
        .await
        .expect("rest create returns a response");
    let instance_key: u64 = match resp {
        Resp::Status200_TheProcessInstanceWasCreated(r) => r
            .process_instance_key
            .0
            .parse()
            .expect("numeric instance key"),
        other => panic!("rest create through raft should be 200, got {other:?}"),
    };
    let partition = partition_of(instance_key);

    // The create response guarantees the owning partition's leader applied
    // the create, so its index is a stable baseline for the cancellation.
    let before =
        leader_applied(partition).unwrap_or_else(|| panic!("partition {partition} has a leader"));
    let outcome = node0.cancel_instance_core(instance_key, None).await;
    assert!(
        matches!(outcome, CancelInstanceOutcome::Canceled),
        "cancel should succeed, got {outcome:?}"
    );

    // The cancel commits on the same leader; poll until its applied index
    // visibly advances past the create baseline.
    let mut advanced = false;
    for _ in 0..250 {
        if leader_applied(partition).is_some_and(|index| index > before) {
            advanced = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        advanced,
        "the cancellation entered the Raft log (partition {partition} leader applied index did not advance past {before})"
    );

    // And the committed entry converges to the followers: every replica of
    // the owning partition eventually applies at least the leader's index.
    let mut converged = false;
    for _ in 0..250 {
        let replicas_caught_up = nodes.iter().all(|n| {
            n.raft_registry()
                .get(partition)
                .and_then(|part| part.raft.metrics().borrow().last_applied)
                .is_some_and(|l| l.index > before)
        });
        if replicas_caught_up {
            converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        converged,
        "the cancellation replicated to every replica of partition {partition}"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rest_creates_under_raft_spread_across_the_whole_cluster() {
    // Regression for the RF>=2 create-imbalance bug: a producer connected to
    // ONE gateway must spread createProcessInstance across EVERY partition in
    // the cluster (forwarding peer-owned placements to their leaders), not
    // concentrate every instance on the partitions THIS node leads. Before the
    // fix the Raft REST create path placed only among `led_partitions()`, so
    // all creates from node 0 landed on partition 0, starving nodes 1 and 2.
    use apis::process_instance::CreateProcessInstanceResponse as Resp;
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;

    // 12 creates over 3 partitions round-robin -> 4 each, so every partition
    // (and thus every node's leader) must receive instances.
    let mut partitions = std::collections::BTreeSet::new();
    for _ in 0..12 {
        let body = models::ProcessInstanceCreationInstruction::from(
            models::ProcessInstanceCreationInstructionById::new("intake".to_string()),
        );
        let resp = node0
            .create_process_instance_impl(&body)
            .await
            .expect("rest create returns a response");
        let result = match resp {
            Resp::Status200_TheProcessInstanceWasCreated(r) => r,
            other => panic!("rest create through raft should be 200, got {other:?}"),
        };
        let instance_key: u64 = result
            .process_instance_key
            .0
            .parse()
            .expect("numeric instance key");
        partitions.insert(nanobpmn_engine_core::partition_of(instance_key));
    }

    assert_eq!(
        partitions,
        std::collections::BTreeSet::from([0u64, 1, 2]),
        "creates from one gateway must spread across all partitions/nodes, got {partitions:?}"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #1602 (PR #1851 review): under Raft (RF=3) a REST create's
/// `operationReference` must survive the Raft proposal — both for a create
/// placed on a partition this gateway leads AND for one forwarded to a peer
/// leader — and land on the persisted record envelopes the partition's
/// leader journals. (Follower replicas host in-memory replica engines —
/// `replica_engine_for` — and persist nothing but the Raft log entry, whose
/// `RaftRequest.operation_reference` is the same value the leader applied.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_rest_create_persists_operation_reference_on_the_leader() {
    use apis::process_instance::CreateProcessInstanceResponse as Resp;
    let root = std::env::temp_dir().join(format!(
        "nanobpmn-1602-raft-ref-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let (node0, node1, node2, _h) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        Vec::new(),
        Some(root.clone()),
        Node2Binary::Current,
    )
    .await;

    const REF: i64 = 0x1602_0003;
    // Creates round-robin over the 3 partitions: node 0 leads partition 0
    // (local Raft create) and forwards the rest to the peer leaders.
    let mut instances = std::collections::BTreeMap::new();
    for _ in 0..6 {
        let mut instruction =
            models::ProcessInstanceCreationInstructionById::new("intake".to_string());
        instruction.operation_reference = Some(REF);
        let body = models::ProcessInstanceCreationInstruction::from(instruction);
        let resp = node0
            .create_process_instance_impl(&body)
            .await
            .expect("rest create returns a response");
        let Resp::Status200_TheProcessInstanceWasCreated(result) = resp else {
            panic!("rest create through raft should be 200, got {resp:?}");
        };
        let key: u64 = result
            .process_instance_key
            .0
            .parse()
            .expect("numeric instance key");
        instances.insert(key, nanobpmn_engine_core::partition_of(key));
    }
    let partitions: std::collections::BTreeSet<u64> = instances.values().copied().collect();
    assert!(
        partitions.contains(&0) && partitions.len() > 1,
        "the creates must cover a local (partition 0) and a forwarded placement: {partitions:?}"
    );

    let read_records = |node: u32| -> Vec<nanobpmn_engine_core::Record> {
        std::fs::read_dir(root.join(format!("node{node}")))
            .expect("read journal dir")
            .map(|e| e.expect("dir entry").path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
            })
            .flat_map(|p| seglog::read_segment_records(&p).expect("read segment"))
            .collect()
    };
    // Each partition's leader (node `p` leads partition `p`) must journal
    // every create placed on it, each of its records carrying REF.
    for node in 0..3u32 {
        let led: std::collections::BTreeMap<u64, u64> = instances
            .iter()
            .filter(|(_, p)| **p == u64::from(node))
            .map(|(k, p)| (*k, *p))
            .collect();
        let mut records = read_records(node);
        for _ in 0..500 {
            let all_created = led.keys().all(|k| {
                records.iter().any(|r| {
                    r.event.instance_key() == Some(*k)
                        && matches!(r.event, Event::ProcessInstanceCreated { .. })
                })
            });
            if all_created {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            records = read_records(node);
        }
        for (key, partition) in &led {
            let create_records: Vec<_> = records
                .iter()
                .filter(|r| r.event.instance_key() == Some(*key))
                .collect();
            assert!(
                create_records
                    .iter()
                    .any(|r| matches!(r.event, Event::ProcessInstanceCreated { .. })),
                "node {node} journals instance {key} (partition {partition}): {create_records:?}"
            );
            for r in &create_records {
                assert_eq!(
                    r.operation_reference,
                    Some(REF),
                    "node {node}, partition {partition}: every create record carries the reference: {r:?}"
                );
            }
        }
    }

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// #2054: once its partitions are registered, a Raft node's real tick
/// body (dispatched by [`tick_path`]) proposes through the Raft log: an
/// expired lease on the leader is reclaimed via the replicated path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registered_raft_node_ticks_through_the_raft_propose_path() {
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;
    assert!(
        node0.raft_replicated(),
        "a registered Raft node is replicated"
    );
    let path = tick_path(node0.raft_replicated());
    assert_eq!(path, TickPath::Raft);
    node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("raft-routed create commits via quorum");
    // A DURABLE lease (`with_lease = true`), so the lock is replicated
    // state and its expiry can only reach followers through the Raft log —
    // a volatile leader-local lock could expire locally and pass vacuously.
    let mut job_key = None;
    for _ in 0..200 {
        let jobs = node0
            .activate_for_stream_with_lease("do-work", "w", 10, 500, None, true)
            .await;
        if let Some(j) = jobs.into_iter().next() {
            job_key = Some(j.job_key.0.parse::<u64>().expect("numeric job key"));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let job_key = job_key.expect("the job leases on the leader");
    assert!(
        node0.led_partitions().contains(&0),
        "node0 leads partition 0"
    );
    let follower_state = |node: &ServerImpl| {
        let handle = node
            .engine_handle_for(0)
            .expect("follower materializes partition 0");
        async move {
            handle
                .with(move |journal| journal.engine().job(job_key).map(|j| j.state))
                .await
        }
    };
    // The follower must observe the replicated activation before the tick.
    let mut activated = false;
    for _ in 0..200 {
        if follower_state(&node1).await == Some(nanobpmn_engine_core::JobState::Activated) {
            activated = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        activated,
        "the follower observes the durable lease (Activated)"
    );
    let far_future = now_millis() + 600_000;
    let mut produced = false;
    for _ in 0..50 {
        let outcomes = node0.clock_tick(path, far_future, true).await;
        if outcomes.iter().any(|(p, _)| *p) {
            produced = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        produced,
        "the Raft tick reclaims the expired lease via the log"
    );
    // The expiry replicated: the follower sees the job back in Created.
    let mut reclaimed = false;
    for _ in 0..200 {
        if follower_state(&node1).await == Some(nanobpmn_engine_core::JobState::Created) {
            reclaimed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        reclaimed,
        "the follower observes the lease expiry replicated through Raft (Created)"
    );
    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_leased_on_the_killed_leader_re_activates_on_the_new_leader() {
    // s3-test: at-least-once ACROSS failover. A job activated (leased) on the
    // old leader but NOT completed before it dies must NOT be lost: the new
    // leader expires the stale lease (logged ExpireJobs via the Raft tick) and
    // re-offers the job, then completes the instance. Because activation is a
    // LOGGED command, the lease state replicated to the survivors, so the new
    // leader knows the job was outstanding.
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;

    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("raft-routed create commits via quorum");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);

    // Lease the job on the OLD leader (short timeout) and DO NOT complete it.
    let mut leased = false;
    for _ in 0..200 {
        let jobs = node0
            .activate_for_stream("do-work", "w", 10, 500, None)
            .await;
        if !jobs.is_empty() {
            leased = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(leased, "the job leases on the original leader");

    // Kill the leader before the job is completed.
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    let new_leader = wait_new_leader(&node1, &node2, 0).await;

    // The new leader expires the stale lease via a LOGGED ExpireJobs tick (the
    // tick loop is not spawned in-test, so drive one partition tick directly
    // with a far-future `now`), which returns the job to the activatable index.
    let multi_partition = new_leader.engine.topology().num_partitions > 1;
    let far_future = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 600_000;
    for _ in 0..50 {
        new_leader
            .tick_partition_via_raft(0, far_future, multi_partition)
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // The re-offered job must now activate on the new leader and complete.
    let mut job_key = None;
    for _ in 0..200 {
        let jobs = new_leader
            .activate_for_stream("do-work", "w", 10, 60_000, None)
            .await;
        if let Some(j) = jobs.into_iter().next() {
            job_key = Some(j.job_key.0.parse::<u64>().expect("numeric job key"));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let job_key = job_key.expect("the leased-but-uncompleted job re-activates after failover");
    new_leader
        .complete_job_for_stream(job_key, Default::default(), None, None)
        .await
        .expect("complete commits via the new quorum")
        .wait()
        .await;

    let handle = new_leader
        .engine_handle_for(0)
        .expect("new leader materializes partition 0");
    let mut done = false;
    for _ in 0..400 {
        if handle
            .with(move |journal| journal.engine().is_completed(instance_key))
            .await
        {
            done = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        done,
        "the job survives the leader loss (at-least-once) and the instance completes"
    );

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lease_digest_holds_failover_redelivery_until_the_deadline() {
    // ADR 0002 Part B: with `NANOBPMN_REPLICATE_ACTIVATION=digest`, the
    // activation lock is leader-local (NOT replicated), so a follower's replica
    // engine holds an in-flight job as `Created`. The leader periodically
    // broadcasts its held leases; a follower recovers them on promotion so the
    // NEW leader honours the original deadline before redelivering — narrowing
    // the immediate-redelivery window plain leader-local activation opens.
    let (node0, node1, node2) = boot_rf3_intake_cluster_cfg(true).await;

    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("raft-routed create commits via quorum");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);

    // Lease the job on the leader with a LONG deadline (leader-local; not
    // replicated). The lease lives only in node 0's engine RAM.
    let mut leased = false;
    for _ in 0..200 {
        let jobs = node0
            .activate_for_stream("do-work", "w", 10, 600_000, None)
            .await;
        if !jobs.is_empty() {
            leased = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(leased, "the job leases on the original leader");
    assert_eq!(
        node0.led_partitions(),
        vec![0],
        "node 0 leads only partition 0"
    );

    // Broadcast the held lease to the followers (fire-and-forget over the
    // Falcon protocol), then give it a moment to be recorded on the peers.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    node0.run_lease_digest(now).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // Kill the leader while the job is still leased (and not completed).
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    let new_leader = wait_new_leader(&node1, &node2, 0).await;

    // Wait until the committed create has replicated to the new leader's
    // replica engine (so there is a `Created` job for the digest to recover).
    let handle = new_leader
        .engine_handle_for(0)
        .expect("new leader materializes partition 0");
    let mut present = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if handle
            .with(move |journal| {
                journal
                    .engine()
                    .state()
                    .instances
                    .contains_key(&instance_key)
            })
            .await
        {
            present = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(present, "the create replicates to the new leader");

    // Recover the digest on the new leader. The in-flight job transitions
    // Created -> Activated until the ORIGINAL deadline, so it is NOT
    // immediately redeliverable.
    let recover_now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    new_leader.run_lease_digest(recover_now).await;

    let jobs = new_leader
        .activate_for_stream("do-work", "w", 10, 60_000, None)
        .await;
    assert!(
        jobs.is_empty(),
        "the recovered lease holds redelivery until the deadline (digest narrowed the window)"
    );

    // Past the deadline, the normal expiry tick reclaims the recovered lease
    // and the job is re-offered (at-least-once still holds).
    let multi_partition = new_leader.engine.topology().num_partitions > 1;
    let far_future = recover_now + 1_200_000;
    for _ in 0..50 {
        new_leader
            .tick_partition_via_raft(0, far_future, multi_partition)
            .await;
        let jobs = new_leader
            .activate_for_stream("do-work", "w", 10, 60_000, None)
            .await;
        if !jobs.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let reoffered = new_leader
        .engine_handle_for(0)
        .expect("new leader materializes partition 0")
        .with(move |journal| {
            journal
                .engine()
                .state()
                .instances
                .contains_key(&instance_key)
        })
        .await;
    assert!(
        reoffered,
        "after the deadline the job is reclaimed and remains available (at-least-once)"
    );

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// Taps `node`'s replica engine for `partition`: every event it applies is
/// forwarded to the returned receiver (the in-memory journal's exporter
/// hook). Used to observe the events a FOLLOWER materializes from the
/// replicated log (#963).
async fn tap_replica_events(
    node: &ServerImpl,
    partition: u64,
) -> std::sync::mpsc::Receiver<nano_server_storage::journal::ExportBatch> {
    let (tx, rx) = std::sync::mpsc::channel();
    node.engine_handle_for(partition)
        .expect("node materializes the partition")
        .with(move |journal| {
            journal.set_exporter(tx, Arc::new(std::sync::atomic::AtomicU64::new(0)))
        })
        .await;
    rx
}

/// The worker of the first terminal job event (`JobCompleted` / `JobFailed`
/// / `JobErrorThrown`) for `job_key` in `events`.
fn terminal_job_worker(events: &[Event], job_key: u64) -> Option<Option<String>> {
    events.iter().find_map(|e| match e {
        Event::JobCompleted {
            job_key: k, worker, ..
        }
        | Event::JobFailed {
            job_key: k, worker, ..
        }
        | Event::JobErrorThrown {
            job_key: k, worker, ..
        } if *k == job_key => Some(worker.clone()),
        _ => None,
    })
}

/// Waits until the tapped replica has applied a terminal event for
/// `job_key` (replication is asynchronous) and returns its attribution.
async fn replica_terminal_worker(
    rx: &std::sync::mpsc::Receiver<nano_server_storage::journal::ExportBatch>,
    job_key: u64,
) -> Option<String> {
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        while let Ok(batch) = rx.try_recv() {
            if let Some(worker) = terminal_job_worker(&batch.events, job_key) {
                return worker;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the replica never applied a terminal event for job {job_key}");
}

async fn lease_on(node: &ServerImpl, worker: &str) -> u64 {
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        let jobs = node
            .activate_for_stream("do-work", worker, 1, 600_000, None)
            .await;
        if let Some(job) = jobs.first() {
            return job.job_key.0.parse().expect("numeric job key");
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("no job leased on the leader");
}

async fn shutdown_all(nodes: &[&ServerImpl]) {
    for node in nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_local_terminal_jobs_attribute_the_same_worker_on_every_replica() {
    // #963: under leader-local activation the lease (and its worker) lives
    // only in the leader's RAM. Each replica re-derives events from the
    // replicated COMMAND, so a follower used to persist `worker: None`
    // where the leader persisted the real worker — divergent durable
    // records for the same log entry. Every terminal kind must agree.
    for kind in ["complete", "fail", "throw"] {
        let (node0, node1, node2, _h) = boot_rf3_intake_cluster_with(
            false,
            false,
            Some(ActivationPolicy::LeaderLocal),
            None,
            Vec::new(),
        )
        .await;
        let followers = [
            tap_replica_events(&node1, 0).await,
            tap_replica_events(&node2, 0).await,
        ];
        let (instance_key, _c) = node0
            .create_for_stream(Some("intake".into()), None, Default::default())
            .await
            .expect("raft-routed create commits");
        assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);
        let job_key = lease_on(&node0, "alice").await;

        let outcome = match kind {
            "complete" => {
                node0
                    .complete_job_for_stream_with_lease(
                        job_key,
                        None,
                        Default::default(),
                        None,
                        None,
                        None,
                    )
                    .await
            }
            "fail" => {
                node0
                    .fail_job_for_stream_with_lease(
                        job_key,
                        None,
                        0,
                        "boom".into(),
                        0,
                        Default::default(),
                    )
                    .await
            }
            _ => {
                node0
                    .throw_error_for_stream_with_lease(
                        job_key,
                        None,
                        "E".into(),
                        "boom".into(),
                        Default::default(),
                    )
                    .await
            }
        };
        let (leader_events, _) = outcome.expect("the terminal command commits");
        let on_leader = terminal_job_worker(&leader_events, job_key)
            .expect("the leader emits a terminal job event");
        assert_eq!(on_leader.as_deref(), Some("alice"), "{kind}: leader");
        for rx in &followers {
            assert_eq!(
                replica_terminal_worker(rx, job_key).await,
                on_leader,
                "{kind}: a follower must persist the leader's attribution"
            );
        }
        shutdown_all(&[&node0, &node1, &node2]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lease_recovered_after_failover_attributes_the_real_worker_on_every_replica() {
    // #963 (digest facet): the promoted leader rebuilds the in-flight lease
    // from the previous leader's digest. The digest now carries the worker,
    // so a terminal settlement after failover is attributed to the real
    // worker — never the `__lease_digest__` sentinel, never NULL — and the
    // surviving follower agrees with the new leader.
    let (node0, node1, node2) = boot_rf3_intake_cluster_cfg(true).await;
    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("raft-routed create commits");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);
    let job_key = lease_on(&node0, "alice").await;

    // Broadcast the held lease, and wait until BOTH followers recorded it
    // (the digest is fire-and-forget).
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    node0.run_lease_digest(now).await;
    for node in [&node1, &node2] {
        let mut recorded = false;
        for _ in 0..LEADER_SHIP_POLL_ITERS {
            let workers = node
                .lease_digests
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&0)
                .map(|d| d.workers.clone());
            if let Some(workers) = workers {
                assert_eq!(workers.get(&job_key).map(String::as_str), Some("alice"));
                recorded = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            recorded,
            "the digest (with its worker) reaches every follower"
        );
    }

    shutdown_all(&[&node0]).await;
    let new_leader = wait_new_leader(&node1, &node2, 0).await;
    let survivor = if std::ptr::eq(new_leader, &node1) {
        &node2
    } else {
        &node1
    };
    let survivor_rx = tap_replica_events(survivor, 0).await;
    let handle = new_leader
        .engine_handle_for(0)
        .expect("new leader materializes partition 0");
    let mut present = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if handle
            .with(move |j| j.engine().state().jobs.contains_key(&job_key))
            .await
        {
            present = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(present, "the job replicated to the new leader");
    let recover_now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    new_leader.run_lease_digest(recover_now).await;

    let (leader_events, _) = new_leader
        .fail_job_for_stream_with_lease(job_key, None, 0, "boom".into(), 0, Default::default())
        .await
        .expect("the fail commits on the new leader");
    let on_leader =
        terminal_job_worker(&leader_events, job_key).expect("terminal event on the new leader");
    assert_eq!(
        on_leader.as_deref(),
        Some("alice"),
        "real worker, not the sentinel"
    );
    assert_eq!(
        replica_terminal_worker(&survivor_rx, job_key).await,
        on_leader,
        "the surviving follower agrees with the new leader"
    );
    shutdown_all(&[&node1, &node2]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_durable_acks_on_the_sole_voter_and_ships_to_learners() {
    // ADR 0003: with `NANOBPMN_REPLICATION=leader-durable`, the partition leader
    // forms its group as the SOLE voter and the other replicas as learners. A
    // write therefore acks on the leader's own durable append+apply (quorum = 1,
    // no follower round-trip) yet still ships to the learners asynchronously, so
    // their replica engines catch up in the background.
    let (node0, node1, node2) = boot_rf3_leader_durable_cluster().await;

    // Membership for partition 0 (led by node 0): exactly one voter (node 0) and
    // two learners (nodes 1 and 2). This is what takes follower quorum off the
    // critical path.
    //
    // Poll rather than read once: `raft_bootstrap` (ADR 0003) forms the group
    // with `initialize` — which self-elects the sole voter immediately (quorum
    // = 1, so the boot helper's leadership gate is satisfied at once) — and only
    // then issues the non-blocking `add_learner`s, which land in the membership
    // config asynchronously. On a CPU-starved runner (nextest oversubscribes the
    // per-test 4-worker runtimes) that async gap can outlast boot, so a single
    // synchronous read here observed `learners == [1]` (or `[]`) and flaked.
    let part0 = node0
        .raft_registry()
        .get(0)
        .expect("node 0 hosts partition 0");
    let (mut voters, mut learners) = (Vec::new(), Vec::new());
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        let membership = part0
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .clone();
        voters = membership.voter_ids().collect();
        learners = membership.learner_ids().collect();
        voters.sort_unstable();
        learners.sort_unstable();
        if voters == vec![0] && learners == vec![1, 2] {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        voters,
        vec![0],
        "only the leader is a voter in leader-durable"
    );
    assert_eq!(learners, vec![1, 2], "the other two replicas are learners");

    // A create acks on the leader alone (no follower quorum gates it).
    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("leader-durable create acks on the sole voter");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);

    // Despite acking without quorum, the entry is shipped to the learners in the
    // background: a learner's replica engine eventually materializes the
    // instance, proving async log shipping (durability/catch-up) still happens.
    let learner_handle = node1
        .engine_handle_for(0)
        .expect("node 1 materializes a replica engine for partition 0");
    let mut replicated = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if learner_handle
            .with(move |journal| {
                journal
                    .engine()
                    .state()
                    .instances
                    .contains_key(&instance_key)
            })
            .await
        {
            replicated = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        replicated,
        "the acked entry ships to the learner asynchronously (leader-durable still replicates)"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #1908 test control: terminate `key` on this replica's engine ONLY (it
/// stays resident), so a retirement frame reaping it proves the frame landed.
async fn terminate_on_replica(handle: &DeepthiHandle, key: nanobpmn_engine_core::Key) {
    handle
        .with(move |journal| {
            let _ = journal
                .apply_command(nanobpmn_engine_core::Command::cancel_instance(key))
                .expect("the replica terminates the control instance");
            assert!(
                journal.engine().state().instances.contains_key(&key),
                "the terminated control stays resident until retired"
            );
        })
        .await;
}

/// Create instances on `node` until one lands on partition 0 (led by node 0;
/// creates are spread across partitions).
async fn create_on_partition0(node: &ServerImpl) -> nanobpmn_engine_core::Key {
    for _ in 0..64 {
        let (key, _c) = node
            .create_for_stream(Some("intake".into()), None, Default::default())
            .await
            .expect("leader-durable create acks on the sole voter");
        if nanobpmn_engine_core::partition_of(key) == 0 {
            return key;
        }
    }
    panic!("no create landed on partition 0");
}

/// Poll until `key` is gone from the replica — the retirement frame's
/// positive, observable effect.
async fn await_reaped(handle: &DeepthiHandle, key: nanobpmn_engine_core::Key) {
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if !handle
            .with(move |journal| journal.engine().state().instances.contains_key(&key))
            .await
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the retirement frame never reaped the terminal control instance");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_retirement_digest_never_reaps_a_live_instance_from_a_lagging_follower() {
    // #1908: the leader broadcasts a retirement digest naming instances it
    // completed + evicted, but the digest is NOT ordered with the raft log, so it
    // reaches a follower that has not yet applied the completion — the instance
    // is still live there. Reaping it made the follower reject the completion
    // when it applied (`JobNotFound` vs the leader's `JobCompleted`): a chain
    // digest divergence and a fail-stop. A live replica instance must survive
    // the digest; it is reaped by apply-time eviction once its completion
    // applies.
    let (node0, node1, node2) = boot_rf3_leader_durable_cluster().await;

    // A control instance, made terminal on the follower only: its reaping is
    // the positive proof that the digest frame was processed.
    let control = create_on_partition0(&node0).await;

    // Create on partition 0 (led by node 0). It ships to the learners.
    let instance_key = create_on_partition0(&node0).await;

    // Wait until node 1's replica engine has materialized the instance (it is
    // Active here — the learner never sees the leader-local completion).
    let learner_handle = node1
        .engine_handle_for(0)
        .expect("node 1 materializes a replica engine for partition 0");
    let mut replicated = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if learner_handle
            .with(move |journal| {
                journal
                    .engine()
                    .state()
                    .instances
                    .contains_key(&instance_key)
                    && journal.engine().state().instances.contains_key(&control)
            })
            .await
        {
            replicated = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(replicated, "the create ships to the learner replica engine");
    terminate_on_replica(&learner_handle, control).await;

    // Simulate the leader completing + exporter-evicting the instance: the
    // exporter buffers its key for the retirement digest. Then run one digest
    // pass, which fire-and-forgets it to the partition's followers.
    node0
        .pending_retirements
        .lock()
        .unwrap()
        .entry(0)
        .or_default()
        .extend([control, instance_key]);
    node0.run_retirement_digest().await;

    // Await the frame's positive effect (the terminal control is reaped),
    // then prove the live instance (Active on the learner) is still resident.
    await_reaped(&learner_handle, control).await;
    assert!(
        learner_handle
            .with(move |journal| {
                journal
                    .engine()
                    .state()
                    .instances
                    .contains_key(&instance_key)
            })
            .await,
        "the retirement digest must never reap an instance live on the follower"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_retirement_watermark_never_reaps_a_live_instance_from_a_lagging_follower() {
    // #1908: the owner's low-water mark is out of band, so it advances past an
    // instance the follower still holds live (it has not applied the owner's
    // completion yet). The watermark must reap only instances terminal on the
    // follower — never a live one, or the follower diverges when the completion
    // applies.
    let (node0, node1, node2) = boot_rf3_leader_durable_cluster().await;

    // A lower-keyed control instance, terminated on the follower only: its
    // reaping proves the watermark frame was processed.
    let k0 = create_on_partition0(&node0).await;
    // A create on partition 0 (led by node 0); it ships to the learners.
    let k1 = create_on_partition0(&node0).await;

    let learner_handle = node1
        .engine_handle_for(0)
        .expect("node 1 materializes a replica engine for partition 0");
    let mut replicated = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if learner_handle
            .with(move |journal| {
                let instances = &journal.engine().state().instances;
                instances.contains_key(&k0) && instances.contains_key(&k1)
            })
            .await
        {
            replicated = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(replicated, "the create ships to the learner replica engine");
    assert!(k0 < k1);
    terminate_on_replica(&learner_handle, k0).await;

    // The owner runs ahead of the follower: it terminates + evicts `k1`
    // locally (an entry the follower has not applied), so its mark passes `k1`
    // while `k1` is still live on the follower.
    let owner = node0.engine_handle_for(0).expect("node 0 owns partition 0");
    owner
        .with(move |journal| {
            let _ = journal
                .apply_command(nanobpmn_engine_core::Command::cancel_instance(k1))
                .expect("the owner terminates k1");
            let _ = journal
                .apply_command(nanobpmn_engine_core::Command::cancel_instance(k0))
                .expect("the owner terminates k0");
            journal.evict_instances(&[k0, k1]);
            assert!(journal.retirement_low_water() > k1);
        })
        .await;

    // Drop any per-key retirements the exporter may have buffered: this scenario
    // proves the watermark converges the follower with ZERO per-key frames sent.
    node0.pending_retirements.lock().unwrap().clear();

    // One tick: the per-key phase is a no-op (empty buffer); the watermark phase
    // broadcasts the advanced low-water mark to the followers.
    node0.run_retirement_digest().await;

    await_reaped(&learner_handle, k0).await;
    assert!(
        learner_handle
            .with(move |journal| journal.engine().state().instances.contains_key(&k1))
            .await,
        "the retirement watermark must never reap an instance live on the follower"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_durable_recovery_tick_reconciles_a_dropped_learner() {
    // Leader-durable's contract is that every replica tails the leader's log as
    // a learner. The initial `raft_bootstrap` `add_learner` is best-effort (on a
    // CPU-starved boot the group's election can settle after the bootstrap
    // budget, so a learner may never get registered — and unlike the failover
    // self-promote, bootstrap has no re-announce of its own). The recovery tick
    // closes that gap: while node 0 leads partition 0 it re-adds any co-replica
    // missing from the membership. Here we simulate the dropped learner by
    // removing node 1 from the group, then prove one recovery pass restores it
    // AND that the group resumes shipping to it — no operator intervention.
    let (node0, node1, node2) = boot_rf3_leader_durable_cluster().await;

    let part0 = node0
        .raft_registry()
        .get(0)
        .expect("node 0 hosts partition 0");

    // Precondition: both peers are learners of partition 0.
    let learners_of = || -> Vec<u64> {
        let mut l: Vec<u64> = part0
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .learner_ids()
            .collect();
        l.sort_unstable();
        l
    };
    let mut ready = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if learners_of() == vec![1, 2] {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(ready, "boot registers nodes 1 and 2 as learners");

    // Simulate the dropped learner: remove node 1 from the membership.
    part0
        .raft
        .change_membership(
            openraft::ChangeMembers::RemoveNodes(std::collections::BTreeSet::from([1u64])),
            false,
        )
        .await
        .expect("remove node 1 as a learner");
    assert_eq!(learners_of(), vec![2], "node 1 is no longer a learner");

    // One recovery pass on node 0 (the partition-0 leader) must re-add node 1.
    // Poll: the reconciling `add_learner` is non-blocking, so the membership
    // change may settle a beat after the tick returns under load.
    let mut healed = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        let mut state = RecoveryState::default();
        node0.leader_durable_recovery_tick(1, &mut state).await;
        if learners_of() == vec![1, 2] {
            healed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        healed,
        "the recovery tick reconciles the dropped learner back into the group"
    );

    // The re-added learner resumes tailing the log: a fresh create on the sole
    // voter ships to node 1's replica engine.
    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("leader-durable create acks on the sole voter");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);
    let node1_p0 = node1
        .engine_handle_for(0)
        .expect("node 1 materializes a replica engine for partition 0");
    let mut shipped = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if node1_p0
            .with(move |journal| {
                journal
                    .engine()
                    .state()
                    .instances
                    .contains_key(&instance_key)
            })
            .await
        {
            shipped = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        shipped,
        "the create ships to the reconciled learner, proving it tails the log again"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_durable_auto_recovers_a_leaderless_partition_without_manual_intervention() {
    // ADR 0003 (option-2 follow-on): in leader-durable mode a partition group
    // has a single voter, so openraft cannot elect when that leader is lost.
    // The leader-durable recovery supervisor fills the gap: it detects the
    // leaderless partition and the deterministic surviving successor app-promotes
    // itself, seeded from the replica engine that already holds the shipped
    // state — restoring write availability with NO manual intervention.
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;

    // Create an instance on partition 0 (led by node 0, the sole voter). It acks
    // on node 0 and ships to the learners; wait until node 1's replica engine has
    // it, so the post-promotion state carry-over is observable.
    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("leader-durable create acks on the sole voter");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);

    let node1_p0 = node1
        .engine_handle_for(0)
        .expect("node 1 materializes a replica engine for partition 0");
    let mut shipped = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if node1_p0
            .with(move |journal| {
                journal
                    .engine()
                    .state()
                    .instances
                    .contains_key(&instance_key)
            })
            .await
        {
            shipped = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        shipped,
        "the create ships to node 1 (learner) before the leader dies"
    );

    // Kill node 0 entirely: stop its Raft groups AND mark it unreachable from
    // the survivors. Aborting node 0's serve task is not enough on its own —
    // `axum::serve` drives each accepted connection on a detached task that
    // outlives the aborted listener, so a survivor's already-established uplink
    // to node 0 keeps reporting `is_connected`. The fault-injection seam makes
    // node 0 unreachable from each survivor's `PeerSet`, faithfully simulating
    // the post-mortem state (links dropped, redials refused) the recovery
    // failure detector keys on.
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    handles[0].abort();
    node1.peers.fail_node(0).await;
    node2.peers.fail_node(0).await;

    // Drive the recovery supervisor on the survivors (the spawned loop is not
    // started in-test). node 1 is the deterministic successor for partition 0
    // (replicas_of(0) = [0,1,2]; node 0 is down), so it self-promotes; node 2
    // sees node 1 alive and stands down. Use grace_ticks = 1 for a prompt test.
    let mut state1 = RecoveryState::default();
    let mut state2 = RecoveryState::default();
    let mut promoted = false;
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        if node1
            .raft_registry()
            .get(0)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
            == Some(1)
        {
            promoted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        promoted,
        "node 1 auto-promotes itself leader of the leaderless partition 0"
    );
    assert!(
        node1.led_partitions().contains(&0),
        "serving follows the auto-promoted leadership"
    );
    // node 2 must NOT also promote (single promoter — deterministic successor).
    assert_ne!(
        node2
            .raft_registry()
            .get(0)
            .and_then(|part| part.raft.metrics().borrow().current_leader),
        Some(2),
        "only the deterministic successor promotes; node 2 stands down"
    );

    // Write availability is restored: the new leader serves writes for partition
    // 0. Activate and complete the in-flight job (carried over from the dead
    // leader's shipped state) and confirm the instance completes on node 1.
    let mut job_key = None;
    for _ in 0..200 {
        let jobs = node1
            .activate_for_stream("do-work", "w", 10, 60_000, None)
            .await;
        if let Some(j) = jobs.into_iter().next() {
            job_key = Some(j.job_key.0.parse::<u64>().expect("numeric job key"));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let job_key = job_key.expect("the auto-promoted leader serves activateJobs for partition 0");
    node1
        .complete_job_for_stream(job_key, Default::default(), None, None)
        .await
        .expect("the auto-promoted leader commits the completion")
        .wait()
        .await;

    let mut completed = false;
    for _ in 0..400 {
        if node1_p0
            .with(move |journal| journal.engine().is_completed(instance_key))
            .await
        {
            completed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        completed,
        "the instance completes on the auto-promoted leader (write availability recovered)"
    );

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejoined_owner_reclaims_a_partition_a_peer_leads() {
    // Reclaim on rejoin. Routing is static (`leader_of == owner_of`), so every
    // create/activation for a partition is sent to its OWNER regardless of which
    // node actually leads the Raft group. After an outage a survivor self-promotes
    // the owner's partition (failover); when the owner comes back, a race can let
    // that failover leader's replication reach the owner FIRST, so the owner
    // rebuilds as a mere learner reporting the peer as leader. Static routing then
    // funnels the partition's traffic to the owner, which `leader_reject`s it as a
    // learner: the partition takes zero creates and cannot drain (observed on a
    // rejoined node: a subset of its owned partitions stranded their backlog). The
    // recovery supervisor must treat "a peer leads a partition I OWN" as not-live
    // so the owner reclaims (self-promotes) it. This proves that reclaim fires.
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;

    // Seed partition-0 state and ship it to node 1 so the survivor can promote
    // from a warm replica engine.
    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("leader-durable create acks on the sole voter");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);
    let node1_p0 = node1
        .engine_handle_for(0)
        .expect("node 1 materializes a replica engine for partition 0");
    let mut shipped = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if node1_p0
            .with(move |journal| {
                journal
                    .engine()
                    .state()
                    .instances
                    .contains_key(&instance_key)
            })
            .await
        {
            shipped = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(shipped, "the create ships to node 1 before the outage");

    // Outage: node 0's Raft groups go down and it is fault-injected unreachable
    // from the survivors so node 1 becomes the deterministic successor. Unlike the
    // auto-recovery test we do NOT abort node 0's serve task: the owner must stay
    // dial-able so it can rejoin as a learner when it comes back (modelling the
    // rejoin race, not a permanent death).
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    node1.peers.fail_node(0).await;
    node2.peers.fail_node(0).await;

    // Survivors run recovery; node 1 self-promotes partition 0 (node 0 is owner but
    // unreachable, so node 1 is the successor). node 0's tick is NOT driven during
    // the outage.
    let mut state1 = RecoveryState::default();
    let mut state2 = RecoveryState::default();
    let mut promoted = false;
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        if node1
            .raft_registry()
            .get(0)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
            == Some(1)
        {
            promoted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(promoted, "node 1 fails over partition 0 during the outage");

    // Rejoin: node 0 comes back. Restore reachability, then reproduce the losing
    // side of the race — node 1's failover leadership reaches node 0 first, so
    // node 0 rebuilds as a LEARNER of node 1 (adopts epoch (1,1)) and its metrics
    // report node 1 as the leader of a partition node 0 OWNS.
    node1.peers.heal_node(0).await;
    node2.peers.heal_node(0).await;
    node0.handle_promotion(0, 1, 1).await;
    let node0_addr = node1
        .engine
        .topology()
        .peer_addr(0)
        .expect("node 0 address")
        .to_string();
    node1
        .raft_registry()
        .get(0)
        .expect("node 1 leads partition 0")
        .add_learner(0, openraft::BasicNode::new(node0_addr))
        .await
        .ok();
    let mut learner_ready = false;
    for _ in 0..600 {
        if node0
            .raft_registry()
            .get(0)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
            == Some(1)
        {
            learner_ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        learner_ready,
        "the rejoined owner ends up a learner reporting the peer as leader (the strand)"
    );

    // Drive the owner's recovery tick. WITHOUT the reclaim fix it would see a
    // reachable peer leader and reset the miss counter forever, leaving the
    // partition stranded. WITH the fix, a peer leading an OWNED partition counts as
    // not-live, so the owner self-promotes at the next epoch and reclaims it.
    let mut state0 = RecoveryState::default();
    // The recovery supervisor's `established` set persists for the whole process
    // life: node 0 formed partition 0 before its outage, so it is already marked
    // established when the reclaim ticks run. (Seeding it faithfully; otherwise a
    // reclaim tick that momentarily reads a leaderless learner would trip the
    // never-established cold-start guard.)
    state0.established.insert(0u64);
    let mut reclaimed = false;
    for _ in 0..600 {
        node0.leader_durable_recovery_tick(1, &mut state0).await;
        if node0
            .raft_registry()
            .get(0)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
            == Some(0)
        {
            reclaimed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        reclaimed,
        "the rejoined owner reclaims (self-promotes) the partition a peer was leading"
    );
    assert!(
        node0.led_partitions().contains(&0),
        "serving follows the reclaimed leadership on the owner"
    );
    // The reclaim used a strictly higher epoch than the failover leader's (1,1) ->
    // (2,0), so the fence resolves cleanly in the owner's favour.
    assert_eq!(
        node0.promotion_epoch.lock().unwrap().get(&0).copied(),
        Some((2, 0)),
        "the owner reclaims at incumbent_epoch + 1, naming itself"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejoined_owner_solicits_incumbent_epoch_for_single_round_reclaim() {
    // Option A wiring: the reclaim epoch fence only resolves in one round if the
    // rejoining owner knows the incumbent (failover) epoch before it promotes.
    // That epoch is in-memory and reset on restart, and the failover leader's
    // original Promote was broadcast while the owner was DOWN — so on rejoin the
    // owner's map is empty and, without help, it would promote at epoch 1, lose
    // the fence to the higher-epoch incumbent, and climb one epoch per tick (the
    // load-sensitive leader_reject storm). The owner therefore SOLICITS the
    // incumbent on rejoin; the incumbent re-announces the promotions it leads;
    // the owner adopts the epoch and its next promote lands at incumbent + 1.
    // This proves the solicit -> answer -> adopt round-trip over the real peer
    // links, isolated from the raft failover dance.
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;

    // The incumbent: node 1 becomes the REAL failover raft leader of partition 0
    // at epoch 1 (as a failover would when node 0 was down) — a fresh single-voter
    // group it actually leads, not just an app-map entry. The leadership gate on
    // `answer_promotion_solicit` requires genuine raft leadership: a node that only
    // has a stale `promotion_epoch` entry (e.g. one demoted by a later hand-off)
    // must NOT advertise itself as leader, so the incumbent here must truly lead.
    assert_eq!(node1.next_promotion_epoch(0), 1);
    assert_eq!(
        node1.promotion_epoch.lock().unwrap().get(&0).copied(),
        Some((1, 1)),
        "node 1 is the incumbent leader of partition 0 at epoch 1"
    );
    node1.promote_partition(0, 1).await;
    let mut leads = false;
    for _ in 0..300 {
        if node1.i_lead_raft(0) {
            leads = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(leads, "the incumbent genuinely raft-leads partition 0");

    // Model the rejoined owner: promote_partition broadcast a Promote to node 0,
    // which it may have adopted. Wait for that to drain, then RESET node 0's view
    // so it has NOT heard the incumbent epoch — exactly the post-restart state
    // (its in-memory map was wiped). The solicit round-trip below must re-deliver.
    for _ in 0..300 {
        if node0.promotion_epoch.lock().unwrap().get(&0).copied() == Some((1, 1)) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    node0.promotion_epoch.lock().unwrap().remove(&0);

    // Solicit the incumbent. node 1 STILL raft-leads, so the leadership gate lets
    // it answer with a Promote for partition 0; node 0's falcon handler adopts it
    // via handle_promotion.
    node0.solicit_promotions_from(1).await;

    let mut adopted = false;
    for _ in 0..300 {
        if node0.promotion_epoch.lock().unwrap().get(&0).copied() == Some((1, 1)) {
            adopted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        adopted,
        "the owner adopts the incumbent epoch (1,1) from the solicited re-announcement"
    );

    // With the incumbent epoch adopted, the owner's next promote lands at
    // incumbent + 1 (epoch 2, naming itself) — winning the fence in one round.
    assert_eq!(
        node0.next_promotion_epoch(0),
        2,
        "the owner reclaims at incumbent_epoch + 1 after soliciting, not epoch 1"
    );
    // Idempotent for the incumbent-self (deterministic, timing-free): re-entering
    // the reclaim path — which happens under load when a fresh group's election
    // has not yet surfaced and the post-promote hold-down lapses — must RE-ASSERT
    // the same epoch, never climb. Before the fix an unconditional `+1` returned
    // 3 here (then 4, 5, ...), the epoch storm that flaked
    // `rejoined_owner_reclaims_a_partition_a_peer_leads` on CI with `Some((3,0))`.
    assert_eq!(
        node0.next_promotion_epoch(0),
        2,
        "a repeated self-promote re-asserts the same epoch (2), it does not climb to 3"
    );
    assert_eq!(
        node0.next_promotion_epoch(0),
        2,
        "the epoch stays fenced at 2 no matter how many times the owner re-promotes"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn solicit_reply_is_gated_on_real_raft_leadership_not_a_stale_epoch_entry() {
    // Regression for the leadership hand-off: after leadership moves off a node
    // (e.g. it was demoted to a learner), its in-memory `promotion_epoch` map may
    // STILL name it as the leader of a partition. If it answered a solicit on that
    // stale entry it would make the returning owner adopt a dead epoch and could
    // re-demote the genuine leader — undoing the hand-off. `answer_promotion_solicit`
    // must therefore gate on ACTUAL raft leadership (`i_lead_raft`), not the map.
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;

    // Forge a stale entry on node 1 claiming it leads partition 0 at epoch 1,
    // WITHOUT it ever raft-leading partition 0 (node 0 is the real owner/leader).
    node1.promotion_epoch.lock().unwrap().insert(0, (1, 1));
    assert!(
        !node1.i_lead_raft(0),
        "node 1 does not actually raft-lead partition 0 despite the forged epoch entry"
    );
    node0.promotion_epoch.lock().unwrap().remove(&0);

    // Solicit node 1. The gate must suppress the reply, so node 0 learns nothing.
    node0.solicit_promotions_from(1).await;

    for _ in 0..25 {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(
            node0.promotion_epoch.lock().unwrap().get(&0).is_none(),
            "the owner must NOT adopt an epoch from a node that only has a stale map \
                 entry and does not actually raft-lead the partition"
        );
    }

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leadership_handoff_transfers_a_partition_back_to_the_returning_owner() {
    // The leadership hand-off (NANOBPMN_RECLAIM_HANDOFF): when a rejoining owner
    // reclaims a partition led by a reachable failover incumbent, the incumbent
    // hands leadership back via an openraft membership change — ONE raft lineage
    // throughout — instead of the owner forming a competing group. This proves
    // the end-to-end incumbent path: add the owner as a learner, catch it up,
    // change_membership the vote to it, step down, and advance the epoch fence.
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;

    // node 1 is the failover incumbent: it genuinely raft-leads partition 0 at
    // epoch 1 (node 0, the static owner, is treated as having been down). The
    // promote broadcast pulls node 0 in as a receiver of node 1's group.
    assert_eq!(node1.next_promotion_epoch(0), 1);
    node1.promote_partition(0, 1).await;
    let mut leads = false;
    for _ in 0..300 {
        if node1.i_lead_raft(0) {
            leads = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(leads, "the incumbent genuinely raft-leads partition 0");

    // The returning owner requests the hand-off (simulated: invoke the
    // incumbent's request handler directly with node 0 as the requester).
    let owner_addr = node0
        .engine
        .topology()
        .peer_addr(0)
        .expect("node 0 has an address")
        .to_string();
    node1.handle_handoff_request(0, 0, owner_addr).await;

    // The owner ends up the sole voter/leader of partition 0.
    let mut owner_leads = false;
    for _ in 0..400 {
        if node0.i_lead_raft(0) {
            owner_leads = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        owner_leads,
        "the returning owner leads partition 0 after the hand-off"
    );

    // The incumbent stepped down (no longer raft-leads) and both nodes fence at
    // (incumbent_epoch + 1, owner) so a stale promote can't undo the transfer.
    assert!(
        !node1.i_lead_raft(0),
        "the incumbent stepped down to a learner after handing off"
    );
    assert_eq!(
        node1.promotion_epoch.lock().unwrap().get(&0).copied(),
        Some((2, 0)),
        "the incumbent advanced its fence to (2, owner)"
    );
    let mut owner_fence = None;
    for _ in 0..200 {
        owner_fence = node0.promotion_epoch.lock().unwrap().get(&0).copied();
        if owner_fence == Some((2, 0)) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        owner_fence,
        Some((2, 0)),
        "the owner adopted the (2, owner) fence from the hand-off completion"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_tick_hands_off_a_boot_deferred_partition_from_the_epoch_map() {
    // Phase E (boot-as-receiver): a rejoining owner that deferred forming its own
    // group for an owned partition (a peer leads it) is a RECEIVER — its local
    // raft member has no `current_leader` yet, but the boot probe/solicit adopted
    // the incumbent epoch into the app map. The recovery tick must derive the
    // incumbent FROM THE MAP (not just local `current_leader`) and drive an
    // openraft leadership hand-off, NOT self-promote a competing group (the
    // two-lineage election war). This proves the recovery tick reclaims a
    // boot-deferred partition end-to-end via hand-off, with no fresh self-promote.
    let (mut node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;

    // Exercise the intended reclaim-via-handoff path this test documents (issue
    // #228): without this the tick silently ran the legacy self-promote (a
    // competing lineage), so the map-derived hand-off (Phase E) had no coverage
    // and the racy add_learner-after-broadcast intermittently panicked the
    // incumbent's rt-worker on the openraft `has_log_id` invariant in CI. The
    // flag is a plain per-clone bool but only the requester (this handle, which
    // drives the tick directly) reads it, and raft state is Arc-shared, so
    // setting it here suffices.
    node0.reclaim_via_handoff = true;

    // node 1 is the failover incumbent: it genuinely raft-leads partition 0 at
    // epoch 1 (node 0, the static owner, treated as having been down).
    assert_eq!(node1.next_promotion_epoch(0), 1);
    node1.promote_partition(0, 1).await;
    let mut leads = false;
    for _ in 0..300 {
        if node1.i_lead_raft(0) {
            leads = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(leads, "the incumbent genuinely raft-leads partition 0");

    // The promote broadcast makes node 0 adopt (1,1) and rebuild as a receiver —
    // exactly the Phase E boot-deferred state: node 0 does NOT lead partition 0,
    // its map names the incumbent, and it never formed a competing group.
    for _ in 0..300 {
        if node0.promotion_epoch.lock().unwrap().get(&0).copied() == Some((1, 1)) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        node0.promotion_epoch.lock().unwrap().get(&0).copied(),
        Some((1, 1)),
        "the returning owner adopted the incumbent epoch as a receiver"
    );
    assert!(
        !node0.i_lead_raft(0),
        "the returning owner is a receiver, not a competing leader, pre-reclaim"
    );

    // Drive node 0's recovery tick. With reclaim-via-handoff on, it derives the
    // incumbent (node 1) from the map, requests the hand-off, and node 1 transfers
    // leadership via an openraft membership change — no self-promote.
    let mut state0 = RecoveryState::default();
    let mut owner_leads = false;
    for _ in 0..400 {
        node0.leader_durable_recovery_tick(3, &mut state0).await;
        if node0.i_lead_raft(0) {
            owner_leads = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        owner_leads,
        "the recovery tick reclaims the boot-deferred partition via hand-off"
    );

    // ONE lineage: the incumbent stepped down, and the fence advanced to
    // (incumbent_epoch + 1, owner) — never a fresh self-promote at epoch 1.
    assert!(
        !node1.i_lead_raft(0),
        "the incumbent stepped down to a learner after handing off"
    );
    assert_eq!(
        node0
            .promotion_epoch
            .lock()
            .unwrap()
            .get(&0)
            .map(|&(_, l)| l),
        Some(0),
        "the fence names the owner (node 0) as leader after the hand-off"
    );
    assert!(
        node0
            .promotion_epoch
            .lock()
            .unwrap()
            .get(&0)
            .map(|&(e, _)| e >= 2)
            .unwrap_or(false),
        "the owner reclaimed at incumbent_epoch + 1 (>= 2), not a fresh epoch-1 self-promote"
    );
    // ONE raft lineage: the owner campaigned on the log it inherited from the
    // incumbent (term > the incumbent's term 1), rather than discarding it and
    // self-promoting a fresh single-voter group whose term-1 vote ties the
    // incumbent's — the split that, once a follower-log reversion no longer
    // panics the stale leader (#53's `loosen-follower-log-revert`), never heals.
    let owner_core = node0.raft_registry().get(0).expect("partition 0 hosted");
    let m = owner_core.raft.metrics().borrow().clone();
    assert!(
        m.current_term >= 2,
        "the owner inherited the incumbent's lineage (term {}), not a fresh group",
        m.current_term
    );
    assert!(
        m.last_log_index.unwrap_or(0) >= 6,
        "the owner kept the incumbent's log (last index {:?}), not a fresh log",
        m.last_log_index
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

/// A partition rebuilt as a receiver starts from a blank Raft slate — empty
/// log, default vote, nothing committed/applied — even when the core it
/// replaces led its own lineage with committed entries; and the hand-off onto
/// that receiver converges to one leader (issue #1454). A receiver carrying
/// the old committed prefix would present the new leader with a divergent
/// committed lineage, the Raft safety violation openraft asserts on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebuilt_receiver_starts_empty_and_the_handoff_converges() {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;

    // Node 0 boots as the owner of partition 0: its core carries a committed
    // lineage (at least the initializing membership entry).
    let old = node0
        .raft_registry()
        .get(0)
        .expect("partition 0 hosted at boot");
    let mut committed = None;
    for _ in 0..300 {
        committed = old
            .raft
            .with_raft_state(|s| s.committed)
            .await
            .ok()
            .flatten();
        if committed.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        committed.is_some(),
        "the owner's boot lineage has a committed entry"
    );

    // Rebuild it as a receiver of node 1: the successor must be provably empty.
    assert!(node0.rebuild_as_receiver(0, 1).await, "rebuild succeeds");
    let fresh = node0.raft_registry().get(0).expect("receiver registered");
    assert!(
        !Arc::ptr_eq(&old, &fresh),
        "a new core replaced the old one"
    );
    fresh
        .ensure_fresh_receiver_state()
        .await
        .expect("a rebuilt receiver starts with empty log/vote/committed state");
    assert_eq!(
        fresh
            .raft
            .with_raft_state(|s| s.committed)
            .await
            .expect("state"),
        None,
        "nothing committed on the rebuilt receiver"
    );

    // Node 1 takes the partition over, then hands it back to node 0: the
    // hand-off onto the (rebuilt) receiver converges with node 0 leading.
    node1.promote_partition(0, 1).await;
    let mut leads = false;
    for _ in 0..300 {
        if node1.i_lead_raft(0) {
            leads = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(leads, "node 1 leads partition 0 after promoting");
    let owner_addr = node0
        .engine
        .topology()
        .peer_addr(0)
        .expect("node 0 has an address")
        .to_string();
    node1.handle_handoff_request(0, 0, owner_addr).await;
    let mut owner_leads = false;
    for _ in 0..400 {
        if node0.i_lead_raft(0) {
            owner_leads = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        owner_leads,
        "the hand-off converges: node 0 leads partition 0"
    );
    assert!(
        !node1.i_lead_raft(0),
        "node 1 stepped down after handing off"
    );

    for node in [&node0, &node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

/// #53 x #1455: the Shutdown auto-recovery path takes the same per-partition
/// rebuild lock as promote / rebuild-as-receiver, so it can never run
/// concurrently with them (two live cores for one partition), and it
/// re-checks under the lock that the core is STILL shutdown — a recovery
/// that queued behind a concurrent rebuild must not tear down the live core
/// that rebuild just installed.
///
/// Deterministic, independent of worker scheduling: with the lock held, BOTH
/// futures are polled in-line and must be `Pending` with no critical section
/// entered (removing the lock from either path lets its first poll enter the
/// section → depth > 0 → fail). Then the lock is released and both complete;
/// the depth must peak at 1 (no overlap), and the queued recovery must not
/// tear down the live core the rebuild installed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_recovery_is_serialized_with_rebuilds_and_skips_a_live_core() {
    use std::future::Future;
    use std::sync::atomic::Ordering::SeqCst;
    use std::task::Poll;

    let (node0, _node1, _node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let probe = node0.rebuild_depth_probe.clone();

    // Kill partition 0's core so it is Shutdown (the #53 trigger).
    let dead = node0.raft_registry().get(0).expect("partition 0 hosted");
    dead.raft.shutdown().await.ok();
    assert!(dead.is_shutdown());

    // Hold the rebuild lock, then poll a hand-off rebuild AND the shutdown
    // recovery in-line. Both must block on the held lock WITHOUT entering
    // the critical section — this is what actually proves the lock (not the
    // scheduler) serializes them: if either path dropped the lock, its first
    // poll would enter the section and drive the depth probe above 0 here.
    let guard = node0.partition_rebuild_lock(0).lock_owned().await;
    let mut rebuild = Box::pin(node0.rebuild_as_receiver(0, 1));
    let mut recover = Box::pin(node0.recover_shutdown_partition(0));
    let polled = std::future::poll_fn(|cx| {
        Poll::Ready((
            rebuild.as_mut().poll(cx).is_pending(),
            recover.as_mut().poll(cx).is_pending(),
        ))
    })
    .await;
    assert_eq!(
        polled,
        (true, true),
        "both rebuild + recovery block on the held lock"
    );
    assert_eq!(
        probe.depth.load(SeqCst),
        0,
        "neither future entered the critical section while the lock is held"
    );

    drop(guard);
    let (rebuilt, _recovered) = tokio::join!(rebuild, recover);
    assert!(rebuilt, "the receiver rebuild succeeded");
    assert_eq!(
        probe.peak.load(SeqCst),
        1,
        "shutdown recovery overlapped a concurrent rebuild of the same partition"
    );
    let live = node0.raft_registry().get(0).expect("partition 0 hosted");
    assert!(
        !live.is_shutdown(),
        "exactly one live core serves partition 0"
    );

    // A recovery whose target was already replaced by a live core is a no-op:
    // it must neither shut the live core down nor swap it out.
    assert!(
        !node0.recover_shutdown_partition(0).await,
        "recovery of a partition whose core is live must be a no-op"
    );
    let after = node0.raft_registry().get(0).expect("partition 0 hosted");
    assert!(Arc::ptr_eq(&live, &after), "the live core was swapped out");
    assert!(!after.is_shutdown(), "the live core was torn down");

    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

/// One core per partition, asserted: a concurrent promote and
/// rebuild-as-receiver of the SAME partition (the recovery-tick and hand-off
/// paths) are serialized by the per-partition rebuild lock; each fully shuts
/// down its predecessor before constructing a successor (issue #1455).
///
/// Deterministic, independent of worker scheduling: with the lock held, BOTH
/// rebuild futures are polled in-line and must be `Pending` with no critical
/// section entered (removing the lock from either path makes its first poll
/// enter the section → depth > 0 → fail). Then the lock is released and both
/// complete; the depth must peak at 1, and every predecessor must be shut down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_rebuilds_of_one_partition_are_serialized_one_core() {
    use std::future::Future;
    use std::sync::atomic::Ordering::SeqCst;
    use std::task::Poll;

    let (node0, _node1, _node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let probe = node0.rebuild_depth_probe.clone();
    let original = node0
        .raft_registry()
        .get(0)
        .expect("partition 0 is hosted at boot");

    let guard = node0.partition_rebuild_lock(0).lock_owned().await;

    let mut receiver = Box::pin(node0.rebuild_as_receiver(0, 1));
    let mut promote = Box::pin(node0.promote_partition(0, 1_000));
    let polled = std::future::poll_fn(|cx| {
        Poll::Ready((
            receiver.as_mut().poll(cx).is_pending(),
            promote.as_mut().poll(cx).is_pending(),
        ))
    })
    .await;
    assert_eq!(polled, (true, true), "both rebuilds block on the held lock");
    assert_eq!(
        probe.peak.load(SeqCst),
        0,
        "no rebuild entered its critical section while the lock is held"
    );
    assert!(
        !original.is_shutdown(),
        "the predecessor is untouched while the rebuilds are queued"
    );

    drop(guard);
    let (ok, ()) = tokio::join!(receiver, promote);
    assert!(ok, "the receiver rebuild succeeded");

    assert_eq!(
        probe.peak.load(SeqCst),
        1,
        "the rebuild critical section was never entered by two rebuilds at once"
    );
    assert_eq!(
        probe.live_predecessors.load(SeqCst),
        0,
        "every rebuild shut down its predecessor before constructing a successor"
    );
    assert!(
        original.is_shutdown(),
        "the original core was retired, not orphaned live"
    );
    let part = node0
        .raft_registry()
        .get(0)
        .expect("partition 0 is hosted after the rebuilds");
    assert!(
        !Arc::ptr_eq(&part, &original),
        "a successor core replaced the original"
    );
    assert!(!part.is_shutdown(), "the single surviving core is live");

    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

#[test]
fn handoff_write_pause_parses_env_with_a_default_and_a_disable() {
    use std::time::Duration;
    // Absent / blank / non-numeric -> the on-by-default ceiling.
    assert_eq!(
        parse_handoff_write_pause(None),
        Duration::from_millis(HANDOFF_WRITE_PAUSE_DEFAULT_MS),
        "absent -> default (on by default)"
    );
    assert_eq!(
        parse_handoff_write_pause(Some("   ")),
        Duration::from_millis(HANDOFF_WRITE_PAUSE_DEFAULT_MS),
        "blank -> default"
    );
    assert_eq!(
        parse_handoff_write_pause(Some("nope")),
        Duration::from_millis(HANDOFF_WRITE_PAUSE_DEFAULT_MS),
        "non-numeric -> default"
    );
    // Explicit values, including 0 which disables the completion pause.
    assert_eq!(
        parse_handoff_write_pause(Some("500")),
        Duration::from_millis(500)
    );
    assert_eq!(
        parse_handoff_write_pause(Some(" 1500 ")),
        Duration::from_millis(1500),
        "surrounding whitespace is trimmed"
    );
    assert_eq!(
        parse_handoff_write_pause(Some("0")),
        Duration::ZERO,
        "0 disables the completion pause (Zeebe-style best-effort)"
    );
}

#[test]
fn evaluate_catchup_succeeds_extends_on_progress_and_aborts_on_stall_or_ceiling() {
    use std::time::{Duration, Instant};
    let threshold = HANDOFF_LAG_THRESHOLD;
    let stall = Duration::from_millis(8000);
    let t0 = Instant::now();
    let soft = t0 + Duration::from_millis(30000);
    let hard = t0 + Duration::from_millis(180000);

    // Caught up (lag within threshold) -> Done, regardless of matched.
    {
        let mut best = None;
        let mut bytes = 0u64;
        let mut adv = t0;
        assert_eq!(
            evaluate_catchup(
                Some(threshold),
                Some(100),
                None,
                &mut best,
                &mut bytes,
                &mut adv,
                t0,
                soft,
                hard,
                threshold,
                stall,
            ),
            CatchupStep::Done
        );
    }

    // Snapshot install in flight (matched None, no bytes yet, big lag): NOT
    // stalled even far past the stall grace, because progress has not begun —
    // bounded only by the deadlines. The old-10s-cutoff bug the change fixes.
    {
        let mut best = None;
        let mut bytes = 0u64;
        let mut adv = t0;
        assert_eq!(
            evaluate_catchup(
                Some(1_000_000),
                None,
                None,
                &mut best,
                &mut bytes,
                &mut adv,
                t0 + Duration::from_millis(20000),
                soft,
                hard,
                threshold,
                stall,
            ),
            CatchupStep::Continue,
            "a long-but-still-installing learner (no progress yet) is not killed early"
        );
    }

    // Snapshot bytes streaming: cumulative bytes advance -> Continue, and the
    // stall clock resets on the byte advance even though matched is still None.
    {
        let mut best = None;
        let mut bytes = 50_000_000u64;
        let mut adv = t0;
        let now = t0 + Duration::from_millis(7000);
        assert_eq!(
            evaluate_catchup(
                Some(1_000_000),
                None,
                Some(90_000_000),
                &mut best,
                &mut bytes,
                &mut adv,
                now,
                soft,
                hard,
                threshold,
                stall,
            ),
            CatchupStep::Continue
        );
        assert_eq!(bytes, 90_000_000, "best bytes advanced");
        assert_eq!(adv, now, "the stall clock reset on the byte advance");
    }

    // Snapshot-transfer-aware EXTENSION: past the soft ceiling but bytes are
    // still advancing (within the stall grace) -> Continue, not Abort. This is
    // the enhancement: a large install that outlasts the soft ceiling keeps
    // going toward the hard cap instead of being guillotined.
    {
        let mut best = None;
        let mut bytes = 100_000_000u64;
        let now = soft + Duration::from_millis(5000);
        let mut adv = now; // bytes just advanced -> actively streaming
        assert_eq!(
            evaluate_catchup(
                Some(1_000_000),
                None,
                Some(120_000_000),
                &mut best,
                &mut bytes,
                &mut adv,
                now,
                soft,
                hard,
                threshold,
                stall,
            ),
            CatchupStep::Continue,
            "an actively-streaming install extends past the soft ceiling"
        );
    }

    // Past the soft ceiling with NO install bytes (plain log-tail catch-up)
    // -> abort at the soft ceiling (only snapshot installs get the extension).
    {
        let mut best = Some(1200u64);
        let mut bytes = 0u64;
        let now = soft + Duration::from_millis(1);
        let mut adv = now; // matched just advanced (not a stall) yet no bytes
        assert_eq!(
            evaluate_catchup(
                Some(200),
                Some(1201),
                None,
                &mut best,
                &mut bytes,
                &mut adv,
                now,
                soft,
                hard,
                threshold,
                stall,
            ),
            CatchupStep::Abort("learner catch-up ceiling exceeded"),
            "a non-install catch-up is not extended past the soft ceiling"
        );
    }

    // Tail streaming: matched advances -> Continue, and last_advance resets so
    // the stall clock restarts from each advance.
    {
        let mut best = Some(500u64);
        let mut bytes = 0u64;
        let mut adv = t0;
        let now = t0 + Duration::from_millis(7000);
        assert_eq!(
            evaluate_catchup(
                Some(200),
                Some(1200),
                None,
                &mut best,
                &mut bytes,
                &mut adv,
                now,
                soft,
                hard,
                threshold,
                stall,
            ),
            CatchupStep::Continue
        );
        assert_eq!(best, Some(1200), "best matched advanced");
        assert_eq!(adv, now, "the stall clock reset on the advance");
    }

    // Post-install stall: progress began (matched Some) but has not advanced
    // for >= stall_grace -> abort EARLY (free the write-pause), before the soft
    // ceiling. Also fires for a wedged snapshot transfer (bytes stop flowing).
    {
        let mut best = Some(1200u64);
        let mut bytes = 0u64;
        let mut adv = t0;
        assert_eq!(
            evaluate_catchup(
                Some(200),
                Some(1200),
                None,
                &mut best,
                &mut bytes,
                &mut adv,
                t0 + stall,
                soft,
                hard,
                threshold,
                stall,
            ),
            CatchupStep::Abort("learner catch-up stalled")
        );
    }

    // Wedged snapshot transfer: bytes began then went quiet for >= stall_grace
    // (matched still None) -> abort (a stuck install must not extend forever).
    {
        let mut best = None;
        let mut bytes = 100_000_000u64;
        let mut adv = t0;
        assert_eq!(
            evaluate_catchup(
                Some(1_000_000),
                None,
                Some(100_000_000), // no advance since best_bytes
                &mut best,
                &mut bytes,
                &mut adv,
                t0 + stall,
                soft,
                hard,
                threshold,
                stall,
            ),
            CatchupStep::Abort("learner catch-up stalled"),
            "a wedged install (bytes flatlined) aborts on the stall grace"
        );
    }

    // Absolute HARD cap wins even while actively streaming (safety cap).
    {
        let mut best = None;
        let mut bytes = 100_000_000u64;
        let mut adv = hard; // "just advanced" — not a stall
        assert_eq!(
            evaluate_catchup(
                Some(1_000_000),
                None,
                Some(200_000_000),
                &mut best,
                &mut bytes,
                &mut adv,
                hard,
                soft,
                hard,
                threshold,
                stall,
            ),
            CatchupStep::Abort("learner catch-up ceiling exceeded"),
            "the hard cap bounds even an actively-streaming install"
        );
    }
}

#[test]
fn catchup_hold_engages_while_a_lagging_peer_advances_and_releases_when_caught_up_or_stalled() {
    use std::collections::HashMap;
    use std::time::{Duration, Instant};
    let threshold = 60_000u64;
    let grace = Duration::from_secs(5);
    let t0 = Instant::now();

    // A peer lagging above the threshold, first sighting -> engaged (a fresh
    // observation counts as advancing for the first grace window).
    {
        let mut prog: HashMap<(u64, u64), (u128, Instant)> = HashMap::new();
        let obs = vec![((0u64, 18u64), 800_000u64, 1_000u128)];
        let (active, max_lag) = catchup_hold_active(&obs, &mut prog, threshold, grace, t0);
        assert!(
            active,
            "a freshly-seen bulk-lagging peer holds the throttle"
        );
        assert_eq!(max_lag, 800_000);
    }

    // A peer within the threshold -> NOT engaged (steady-state learner jitter).
    {
        let mut prog: HashMap<(u64, u64), (u128, Instant)> = HashMap::new();
        let obs = vec![((0u64, 18u64), 64u64, 1_000u128)];
        let (active, _) = catchup_hold_active(&obs, &mut prog, threshold, grace, t0);
        assert!(
            !active,
            "a nearly-caught-up peer does not hold the throttle"
        );
    }

    // Still lagging but ADVANCING across ticks (progress grows) -> stays engaged,
    // and the stall clock resets on each advance.
    {
        let mut prog: HashMap<(u64, u64), (u128, Instant)> = HashMap::new();
        let _ = catchup_hold_active(
            &[((0u64, 18u64), 800_000u64, 1_000u128)],
            &mut prog,
            threshold,
            grace,
            t0,
        );
        let later = t0 + Duration::from_secs(4);
        let (active, _) = catchup_hold_active(
            &[((0u64, 18u64), 600_000u64, 200_000u128)],
            &mut prog,
            threshold,
            grace,
            later,
        );
        assert!(
            active,
            "an advancing bulk catch-up keeps the throttle engaged"
        );
        assert_eq!(
            prog[&(0, 18)].1,
            later,
            "the stall clock reset on the advance"
        );
    }

    // Lagging but STALLED: progress frozen past the grace -> released (a wedged
    // or dead async learner must not pin the throttle in the leader-durable model).
    {
        let mut prog: HashMap<(u64, u64), (u128, Instant)> = HashMap::new();
        let _ = catchup_hold_active(
            &[((0u64, 18u64), 800_000u64, 1_000u128)],
            &mut prog,
            threshold,
            grace,
            t0,
        );
        let much_later = t0 + Duration::from_secs(6);
        let (active, _) = catchup_hold_active(
            &[((0u64, 18u64), 800_000u64, 1_000u128)], // progress unchanged
            &mut prog,
            threshold,
            grace,
            much_later,
        );
        assert!(
            !active,
            "a stalled peer past the grace releases the throttle"
        );
    }

    // A snapshot install (progress carried by cumulative bytes) above threshold,
    // advancing -> engaged, exercising the bytes-driven progress path.
    {
        let mut prog: HashMap<(u64, u64), (u128, Instant)> = HashMap::new();
        let _ = catchup_hold_active(
            &[((1u64, 18u64), 1_000_000u64, 50_000_000u128)],
            &mut prog,
            threshold,
            grace,
            t0,
        );
        let later = t0 + Duration::from_secs(3);
        let (active, max_lag) = catchup_hold_active(
            &[((1u64, 18u64), 1_000_000u64, 90_000_000u128)],
            &mut prog,
            threshold,
            grace,
            later,
        );
        assert!(active, "a streaming snapshot install holds the throttle");
        assert_eq!(max_lag, 1_000_000);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handoff_lease_engages_create_gate_and_a_bounded_completion_pause() {
    // The incumbent hand-off lease must engage BOTH the create write-gate and a
    // bounded completion write-pause (ADR 0019). The create-gate holds for the
    // whole lease (creates steer off the partition); the completion-pause is
    // time-bounded by the pause ceiling and lifts on its own so job-mutation
    // writes resume even if the lease lingers. Release clears both.
    let (node0, _n1, _n2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;

    // Deterministic short pause so the test is fast and non-flaky. The pause is
    // clamped up to the catch-up ceiling (so completions stay paused for the
    // whole catch-up), so shrink the ceiling too or the 120ms pause would be
    // raised to the 30s production ceiling and never lift inside the test.
    let short = std::time::Duration::from_millis(120);
    node0.set_handoff_catchup_ceiling_for_test(short);
    node0.set_handoff_write_pause_for_test(short);

    assert!(
        !node0.handoff_write_gated(7),
        "no gate before acquiring the lease"
    );
    assert!(
        !node0.handoff_completion_paused(7),
        "no pause before acquiring the lease"
    );

    assert!(
        node0.acquire_handoff_lease(7),
        "first acquire wins the lease"
    );
    assert!(
        !node0.acquire_handoff_lease(7),
        "a second concurrent hand-off for the same partition is declined"
    );
    assert!(
        node0.handoff_write_gated(7),
        "create-gate engaged while the lease is held"
    );
    assert!(
        node0.handoff_completion_paused(7),
        "completion-pause engaged inside the bounded window"
    );

    // After the bounded window the completion-pause lifts, but the create-gate
    // (the lease) still holds until release.
    tokio::time::sleep(short + std::time::Duration::from_millis(60)).await;
    assert!(
        !node0.handoff_completion_paused(7),
        "completion-pause lifts once the bounded window elapses"
    );
    assert!(
        node0.handoff_write_gated(7),
        "the create-gate still holds until the lease is released"
    );

    node0.release_handoff_lease(7);
    assert!(
        !node0.handoff_write_gated(7),
        "release lifts the create-gate"
    );
    assert!(
        !node0.handoff_completion_paused(7),
        "release lifts the completion-pause"
    );

    for h in handles.drain(..) {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_durable_split_brain_reconverges_to_one_leader_via_epoch_tiebreak() {
    // A symmetric multi-way split can make TWO survivors each self-promote the
    // same leaderless partition at the SAME epoch (each isolated from the other,
    // so each is its own deterministic successor). The epoch fence must still
    // collapse this back to a single leader: same-epoch ties break by lowest
    // node id, and the tie-loser steps down to a learner of the winner. Without
    // the tiebreak both would keep leading at equal epochs forever (permanent
    // split-brain). This proves reconvergence.
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;

    // Seed partition-0 state and let it ship to BOTH survivors' replica engines
    // so each has something to promote from.
    let (instance_key, _c) = node0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("leader-durable create acks on the sole voter");
    assert_eq!(nanobpmn_engine_core::partition_of(instance_key), 0);
    for node in [&node1, &node2] {
        let h = node
            .engine_handle_for(0)
            .expect("survivor materializes a replica engine for partition 0");
        let mut shipped = false;
        for _ in 0..LEADER_SHIP_POLL_ITERS {
            if h.with(move |journal| {
                journal
                    .engine()
                    .state()
                    .instances
                    .contains_key(&instance_key)
            })
            .await
            {
                shipped = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            shipped,
            "the create ships to both survivors before the split"
        );
    }

    // Symmetric split: node 0 is gone, AND node 1 / node 2 cannot see each other.
    // Each survivor is therefore its own deterministic successor for partition 0.
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    handles[0].abort();
    node1.peers.fail_node(0).await;
    node1.peers.fail_node(2).await;
    node2.peers.fail_node(0).await;
    node2.peers.fail_node(1).await;

    // Drive recovery on both: each promotes partition 0 at epoch 1. (Broadcasts
    // can't cross the split — the peers are fault-injected down — so no
    // cross-delivery happens yet; both end up leaders. That is the split-brain.)
    let mut state1 = RecoveryState::default();
    let mut state2 = RecoveryState::default();
    let leads = |node: &ServerImpl, who: u64| -> bool {
        node.raft_registry()
            .get(0)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
            == Some(who)
    };
    let mut both = false;
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        if leads(&node1, 1) && leads(&node2, 2) {
            both = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        both,
        "the symmetric split produces two equal-epoch leaders (split-brain to be resolved)"
    );
    // Both promoted at epoch 1, each naming itself.
    assert_eq!(
        node1.promotion_epoch.lock().unwrap().get(&0).copied(),
        Some((1, 1))
    );
    assert_eq!(
        node2.promotion_epoch.lock().unwrap().get(&0).copied(),
        Some((1, 2))
    );

    // Heal: each side now learns of the other's promotion (same epoch). Deliver
    // both announcements. The lowest-id winner (node 1) keeps leadership; node 2
    // adopts (1, 1) and steps down to a learner.
    node1.handle_promotion(0, 1, 2).await; // tie-loser announcement: node 1 keeps lead
    node2.handle_promotion(0, 1, 1).await; // winning announcement: node 2 yields

    // Convergence: both agree the leader is node 1 at epoch 1; node 2 no longer
    // leads partition 0 (it rebuilt as a receiver/learner). One history, one
    // leader — split-brain resolved.
    assert_eq!(
        node1.promotion_epoch.lock().unwrap().get(&0).copied(),
        Some((1, 1)),
        "the lowest-id node keeps leadership"
    );
    assert_eq!(
        node2.promotion_epoch.lock().unwrap().get(&0).copied(),
        Some((1, 1)),
        "the tie-loser adopts the winner's fence (deterministic node-id tiebreak)"
    );
    assert!(leads(&node1, 1), "node 1 remains leader of partition 0");
    assert!(
        !leads(&node2, 2),
        "node 2 stands down — no longer a competing leader"
    );

    for node in [&node1, &node2] {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

/// Node 0 of an in-memory 3-node RF3 cluster over 3 partitions.
fn three_node_rf3_node0() -> ServerImpl {
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".into(),
            "http://127.0.0.1:2".into(),
            "http://127.0.0.1:3".into(),
        ],
        num_partitions: 3,
        replication_factor: 3,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    build_server_in_memory(journals, topology)
}

/// Regression (#2275): a replica engine built CONCURRENTLY with a
/// deployment fan-in must still end up holding the definition. Definitions
/// reach partitions other than 0 out of the Raft log (in-memory fan-in), so
/// a replica that read its deployment seed BEFORE the deploy landed but
/// registered itself AFTER `install_into_raft_replicas` snapshotted the
/// replica map got neither — and its first replicated `CreateInstance`
/// for that process was rejected locally while the leader applied it: a
/// replica divergence at the partition's first client entry.
#[tokio::test]
async fn replica_built_during_a_deploy_fan_in_still_gets_the_definition() {
    let node0 = three_node_rf3_node0();
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *node0
        .replica_seed_gate_for_test
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(gate.clone());

    // Build the replica of partition 1; it pauses after reading its seed
    // (no definitions yet) and before registering itself.
    let builder = {
        let node0 = node0.clone();
        tokio::spawn(async move { node0.replica_engine_for(1).await })
    };
    gate.0.notified().await;
    *node0
        .replica_seed_gate_for_test
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = None;

    // A deployment lands in exactly that window: applied on the deploy
    // partition, fanned into every REGISTERED replica (none yet).
    let demo = ProcessBuilder::new("race")
        .start_event("start")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid process");
    let (events, commit) = node0
        .engine
        .deploy_partition()
        .with(move |j: &mut Journal| j.apply_command(Command::DeployProcess(demo)))
        .await
        .expect("deploy");
    commit.wait().await;
    node0.replicate_deployment(&events).await;
    node0.install_into_raft_replicas(&events).await;

    gate.1.notify_one();
    let replica = builder
        .await
        .expect("builder task")
        .expect("replica engine");
    let seeded = replica
        .with(|j: &mut Journal| deployment_replication_events(j))
        .await;
    assert!(
        seeded.iter().any(|e| matches!(
            e,
            Event::ProcessDeployed { process, .. } if process.id == "race"
        )),
        "the replica must hold a definition deployed while it was being built"
    );
}

/// Regression (#2275 review): a replica registered but not yet re-seeded
/// must not be usable by a Raft consumer. Every Raft member, rebuild and
/// fan-in enters the engine's lifecycle lock, so the builder holds it
/// exclusive until the re-seed has landed.
#[tokio::test]
async fn registered_replica_gates_consumers_until_reseeded() {
    let node0 = three_node_rf3_node0();
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *node0
        .replica_reseed_gate_for_test
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(gate.clone());
    let builder = {
        let node0 = node0.clone();
        tokio::spawn(async move { node0.replica_engine_for(1).await })
    };
    gate.0.notified().await;
    let published = node0
        .engine_handle_for(1)
        .expect("the replica is visible to fan-in once registered");
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            published.lifecycle_shared()
        )
        .await
        .is_err(),
        "a consumer must not enter the replica's lifecycle before it is re-seeded"
    );
    let epoch = published.lifecycle_epoch();
    gate.1.notify_one();
    let built = builder.await.expect("builder").expect("replica");
    assert!(built.same_lifecycle(&published));
    assert!(
        published.lifecycle_enter(epoch).await.is_some(),
        "a member bound while gated may enter once initialization succeeded"
    );
}

/// Regression (#2275 review): a builder that LOSES the registration race
/// must not re-seed or unregister the winner's actor — even when its own
/// re-seed read would fail.
#[tokio::test]
async fn losing_replica_builder_never_unregisters_the_winner() {
    let node0 = three_node_rf3_node0();
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *node0
        .replica_seed_gate_for_test
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(gate.clone());
    let loser = {
        let node0 = node0.clone();
        tokio::spawn(async move { node0.replica_engine_for(1).await })
    };
    gate.0.notified().await;
    *node0
        .replica_seed_gate_for_test
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = None;
    let winner = node0.replica_engine_for(1).await.expect("winner");
    node0
        .fail_replica_reseed_for_test
        .store(true, std::sync::atomic::Ordering::SeqCst);
    gate.1.notify_one();
    let lost = loser
        .await
        .expect("loser task")
        .expect("the loser returns the registered actor");
    assert!(lost.same_lifecycle(&winner));
    let registered = node0.engine_handle_for(1).expect("winner still registered");
    assert!(registered.same_lifecycle(&winner));
}

/// Regression (#2275 review): when the inserting builder's re-seed fails,
/// it unregisters its actor AND retires the epoch any gated consumer bound
/// to, so no consumer ever applies against the un-seeded actor.
#[tokio::test]
async fn failed_replica_reseed_retires_gated_consumers() {
    let node0 = three_node_rf3_node0();
    let gate = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *node0
        .replica_reseed_gate_for_test
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(gate.clone());
    node0
        .fail_replica_reseed_for_test
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let builder = {
        let node0 = node0.clone();
        tokio::spawn(async move { node0.replica_engine_for(1).await })
    };
    gate.0.notified().await;
    let published = node0.engine_handle_for(1).expect("registered");
    let epoch = published.lifecycle_epoch();
    let consumer = {
        let published = published.clone();
        tokio::spawn(async move { published.lifecycle_enter(epoch).await.is_some() })
    };
    gate.1.notify_one();
    assert!(builder.await.expect("builder").is_none());
    assert!(
        !consumer.await.expect("consumer"),
        "a consumer bound while gated must be refused after a failed re-seed"
    );
    assert!(
        node0.engine_handle_for(1).is_none(),
        "the failed actor is unregistered"
    );
    // A consumer that resolved the handle while it was gated but binds its
    // epoch only AFTER the failure (e.g. bootstrap waiting on a rebuild's
    // partition lock) must be refused too — an epoch bump alone admits it.
    let late_epoch = published.lifecycle_epoch();
    assert!(
        published.lifecycle_enter(late_epoch).await.is_none(),
        "a consumer binding after a failed re-seed must be refused"
    );
    assert!(published.is_poisoned());
}

/// Regression: the recovery supervisor must NOT promote a partition that has
/// never been established (no leader ever), even when this node is the
/// first-reachable replica and its owner is unreachable — that is initial
/// formation, not failover. Promoting it would race the owner's `initialize`
/// into a term split-brain that trips openraft's `has_log_id` invariant and
/// permanently wedges the partition (the cold-start bug this fix targets).
#[tokio::test]
async fn leader_durable_recovery_ignores_a_never_established_partition() {
    use crate::raft::RaftPartition;

    // A lone node 0 in an RF=3, 3-partition cluster. It replicates every
    // partition but OWNS only partition 0; partition 1's owner is node 1.
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".into(),
            "http://127.0.0.1:2".into(),
            "http://127.0.0.1:3".into(),
        ],
        num_partitions: 3,
        replication_factor: 3,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let mut node0 = build_server_in_memory(journals, topology);
    node0.replication_mode = ReplicationMode::LeaderDurable;

    // Host a Raft member for partition 1 (node 0 is a mere replica/learner of
    // it) but NEVER form the group — its owner (node 1) is absent, exactly as
    // in a staggered cold start. Its `current_leader` therefore stays `None`.
    let engine = node0.replica_engine_for(1).await.expect("replica engine");
    let part = RaftPartition::bootstrap_member(0, 1, engine, node0.raft_transport(), None, false)
        .await
        .expect("host a replica member for partition 1");
    node0.raft_registry().insert(Arc::new(part));

    // The other replicas are unreachable, so node 0 IS the first-reachable
    // replica for partition 1 (replicas_of(1) = [1, 2, 0]) — without the
    // establishment gate it would self-promote here.
    node0.peers.fail_node(1).await;
    node0.peers.fail_node(2).await;

    let mut state = RecoveryState::default();
    for _ in 0..50 {
        node0.leader_durable_recovery_tick(1, &mut state).await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    assert!(
        !state.established.contains(&1),
        "a never-led partition is never marked established"
    );
    assert!(
        node0.promotion_epoch.lock().unwrap().get(&1).is_none(),
        "the never-established partition is NOT promoted (no epoch reserved)"
    );
    assert_eq!(
        node0
            .raft_registry()
            .get(1)
            .and_then(|p| p.raft.metrics().borrow().current_leader),
        None,
        "the partition stays leaderless — recovery leaves initial formation alone"
    );

    if let Some(part) = node0.raft_registry().get(1) {
        part.raft.shutdown().await.ok();
    }
}

/// A follower must reclaim hot RAM like its leader: the engine actor a node
/// builds for a partition it only REPLICATES has to inherit the same spill
/// tiers as an owned engine, otherwise it pins the entire replicated working
/// set resident (the RF>1 leader/follower memory imbalance). Regression for
/// the fix that threads `SpillConfig` into `replica_engine_for`.
#[tokio::test]
async fn a_replica_engine_inherits_the_configured_cold_spill() {
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".into(),
            "http://127.0.0.1:2".into(),
            "http://127.0.0.1:3".into(),
        ],
        num_partitions: 3,
        replication_factor: 3,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let mut node0 = build_server_in_memory(journals, topology);
    node0.replication_mode = ReplicationMode::LeaderDurable;

    // Without a configured spill tier, a replica engine has no cold store —
    // exactly the pre-fix behaviour that stranded the follower working set
    // in hot RAM.
    let bare = node0.replica_engine_for(1).await.expect("replica engine");
    assert!(
        !bare.with(|j| j.cold_spill_configured()).await,
        "no spill configured => replica has no cold store"
    );
    // #2054: even without spill, a replica is a replicated-apply journal, so
    // its capability envelopes can only be armed inside a Raft entry (the
    // journal-level refusal is pinned in nano-server-storage's tests).
    assert!(
        bare.with(|j| j.replicated_apply()).await,
        "a replica engine without spill must still be a replicated-apply journal"
    );

    // Configure spill (in-memory store) as startup would, then a freshly
    // built replica engine must carry the cold tier.
    let store = Arc::new(varspill::VarSpillStore::open(None).expect("in-memory var-spill store"));
    node0.spill_config = Some(SpillConfig {
        store,
        var: None,
        cold: Some((64 * 1024 * 1024, 32 * 1024 * 1024)),
    });
    let replica = node0.replica_engine_for(2).await.expect("replica engine");
    assert!(
        replica.with(|j| j.cold_spill_configured()).await,
        "configured spill => replica engine inherits the cold store"
    );
    // #2054: spill setup must not downgrade the replica's replicated-apply
    // mark (SpillConfig::apply runs after replica_engine_for marks it).
    assert!(
        replica.with(|j| j.replicated_apply()).await,
        "a replica engine with spill configured must still be a replicated-apply journal"
    );
}

/// On (re)boot, a followed (non-owned) replica partition must be hosted as a
/// FRESH receiver in leader-durable mode so the leader installs its
/// authoritative current snapshot — otherwise the returning follower resumes a
/// self-built durable snapshot frozen at its pre-outage peak (the RF>1
/// hot-state balloon: millions of orphaned Active instances / GBs of live heap,
/// with no raft-level purge-hole to trip the existing fallback). The
/// quorum-mode carve-out is safety-critical: a quorum follower is a VOTER whose
/// durable log backs the write quorum, so it must NEVER be hosted fresh (that
/// would discard committed, quorum-counted entries). An owned partition is also
/// never hosted fresh here. Regression for the leader-durable rejoin memory leak.
#[test]
fn followed_partition_hosts_fresh_only_in_leader_durable() {
    // Followed (non-owned) replica: fresh ONLY under leader-durable.
    assert!(
        followed_partition_hosts_fresh(true, true),
        "leader-durable follower must host fresh so the leader installs its snapshot"
    );
    assert!(
        !followed_partition_hosts_fresh(true, false),
        "quorum-mode follower is a voter — must resume its durable (quorum) log, never fresh"
    );
    // Owned partition (evict_terminal == false): never hosted fresh here,
    // regardless of mode (it has no other snapshot source in this loop).
    assert!(
        !followed_partition_hosts_fresh(false, true),
        "an owned partition must resume its durable lineage, not host fresh"
    );
    assert!(!followed_partition_hosts_fresh(false, false));
}

// --- issue #907: job batch-update priority & job-statistics -------------

#[tokio::test]
async fn rest_batch_update_jobs_validates_and_mints_a_batch_key() {
    use apis::job::UpdateJobsBatchOperationResponse as Resp;
    let server = ServerImpl::default();
    let request = |changeset| models::JobBatchUpdateRequest::new(work_job_filter(), changeset);
    let rejected = |resp| matches!(resp, Resp::Status400_TheJobBatchUpdateOperationFailed(_));

    // Each changeset field alone is a valid update and mints a trackable batch key.
    for field in ["priority", "retries", "timeout"] {
        let mut changeset = models::JobChangeset::new();
        match field {
            "priority" => changeset.priority = Some(types::Nullable::Present(50)),
            "retries" => changeset.retries = Some(types::Nullable::Present(3)),
            _ => changeset.timeout = Some(types::Nullable::Present(60_000)),
        }
        let resp = server
            .update_jobs_batch_operation_impl(&request(changeset))
            .await
            .expect("handler runs");
        let Resp::Status200_TheBatchOperationWasCreated(result) = resp else {
            panic!("expected 200 for a valid `{field}` batch update");
        };
        assert_eq!(
            result.batch_operation_type,
            models::BatchOperationTypeEnum::UpdateJob
        );
        assert!(
            result.batch_operation_key.parse::<u64>().is_ok(),
            "the minted batch-operation key is numeric"
        );
    }

    // An empty changeset is a 400.
    assert!(
        rejected(
            server
                .update_jobs_batch_operation_impl(&request(models::JobChangeset::new()))
                .await
                .unwrap()
        ),
        "an empty changeset must be rejected"
    );

    // Out-of-range values are 400s: priority outside 0..=100, and — since the
    // upstream schema types them as signed — negative retries/timeout.
    let mut bad_priority = models::JobChangeset::new();
    bad_priority.priority = Some(types::Nullable::Present(200));
    let mut bad_retries = models::JobChangeset::new();
    bad_retries.retries = Some(types::Nullable::Present(-1));
    let mut bad_timeout = models::JobChangeset::new();
    bad_timeout.timeout = Some(types::Nullable::Present(-1));
    for (what, changeset) in [
        ("priority", bad_priority),
        ("retries", bad_retries),
        ("timeout", bad_timeout),
    ] {
        assert!(
            rejected(
                server
                    .update_jobs_batch_operation_impl(&request(changeset))
                    .await
                    .unwrap()
            ),
            "an out-of-range {what} must be rejected"
        );
    }
}

/// A job filter selecting `type = "work"` — an explicit, evaluated dimension.
pub(crate) fn work_job_filter() -> models::JobFilter {
    serde_json::from_value(serde_json::json!({ "type": "work" })).expect("job filter")
}

/// #1863: a job batch MUTATES what its filter selects, so the filter fails
/// closed — an empty filter and every dimension the matcher does not
/// evaluate are 400s (never a silently widened selection), while every
/// evaluated dimension is accepted.
#[tokio::test]
async fn rest_batch_update_jobs_rejects_empty_and_unevaluated_filters() {
    use apis::job::UpdateJobsBatchOperationResponse as Resp;
    let server = ServerImpl::default();
    let mut changeset = models::JobChangeset::new();
    changeset.retries = Some(types::Nullable::Present(7));
    let run = |filter: serde_json::Value| {
        let server = &server;
        let changeset = changeset.clone();
        async move {
            let filter: models::JobFilter =
                serde_json::from_value(filter.clone()).expect("filter decodes");
            server
                .update_jobs_batch_operation_impl(&models::JobBatchUpdateRequest::new(
                    filter, changeset,
                ))
                .await
                .expect("handler runs")
        }
    };
    assert!(
        matches!(
            run(serde_json::json!({})).await,
            Resp::Status400_TheJobBatchUpdateOperationFailed(_)
        ),
        "an empty filter must be rejected"
    );
    // Every spec dimension the matcher ignores is rejected, alone or
    // alongside an evaluated one.
    for (field, value) in [
        ("retries", serde_json::json!(0)),
        ("worker", serde_json::json!("w")),
        ("processDefinitionId", serde_json::json!("p")),
        ("tenantId", serde_json::json!("<default>")),
        ("priority", serde_json::json!(0)),
        ("deniedReason", serde_json::json!("x")),
        ("isDenied", serde_json::json!(true)),
    ] {
        for filter in [
            serde_json::json!({ field: value.clone() }),
            serde_json::json!({ field: value.clone(), "type": "work" }),
        ] {
            assert!(
                matches!(
                    run(filter.clone()).await,
                    Resp::Status400_TheJobBatchUpdateOperationFailed(_)
                ),
                "unevaluated dimension must be rejected: {filter}"
            );
        }
    }
    assert!(
        matches!(
            run(serde_json::json!({ "type": "work" })).await,
            Resp::Status200_TheBatchOperationWasCreated(_)
        ),
        "an evaluated dimension is accepted"
    );
    // An explicit `deadline: null` is a real (evaluated) dimension.
    assert!(
        matches!(
            run(serde_json::json!({ "deadline": null })).await,
            Resp::Status200_TheBatchOperationWasCreated(_)
        ),
        "`deadline: null` is an evaluated dimension"
    );
}

/// Wait for a job of `job_type` to project into the read model, returning its
/// key. Panics if it never appears — the read model is eventually consistent,
/// so callers poll like the other read-model tests.
async fn await_job_key(server: &ServerImpl, job_type: &str) -> u64 {
    for _ in 0..200 {
        if let Some(j) = server
            .store
            .jobs()
            .into_iter()
            .find(|j| j.job_type == job_type)
        {
            return j.key;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the {job_type} job never projected into the read model");
}

/// #1181: a worker that lost the response to its settlement (network blip,
/// gateway restart, a hop to another gateway host) and replays the same
/// complete / fail with the SAME lease token gets an idempotent 204, not a
/// 409 "Job not activated" that would make it re-run the job elsewhere —
/// and the replay is not counted twice in job statistics.
#[tokio::test]
async fn rest_settlement_replay_under_the_same_lease_is_an_idempotent_204() {
    let server = ServerImpl::default();
    let from = chrono::Utc::now() - chrono::Duration::hours(1);
    for _ in 0..2 {
        server
            .create_for_stream(Some("demo".into()), None, Default::default())
            .await
            .expect("create the demo instance");
    }
    await_job_key(&server, "demo-work").await;
    let jobs = server
        .activate_for_stream_with_lease("demo-work", "worker-a", 10, 60_000, None, true)
        .await;
    assert_eq!(jobs.len(), 2, "both demo-work jobs are activatable");
    let token = |j: &models::ActivatedJobResult| -> String {
        serde_json::to_value(j).unwrap()["jobLeaseToken"]
            .as_str()
            .expect("a leased activation carries a token")
            .to_owned()
    };

    use apis::job::CompleteJobResponse as CResp;
    let path = models::CompleteJobPathParams {
        job_key: jobs[0].job_key.0.clone(),
    };
    let body = Some(
        serde_json::from_value(serde_json::json!({ "jobLeaseToken": token(&jobs[0]) })).unwrap(),
    );
    for attempt in ["first", "replayed"] {
        assert!(
            matches!(
                server.complete_job_impl(&path, &body).await.unwrap(),
                CResp::Status204_TheJobWasCompletedSuccessfully
            ),
            "the {attempt} completion under the recorded lease is a 204"
        );
    }
    let stale = Some(
        serde_json::from_value(serde_json::json!({ "jobLeaseToken": "nano-lease:stale" })).unwrap(),
    );
    assert!(
        !matches!(
            server.complete_job_impl(&path, &stale).await.unwrap(),
            CResp::Status204_TheJobWasCompletedSuccessfully
        ),
        "a token that never settled the job is never answered as a success"
    );

    use apis::job::FailJobResponse as FResp;
    let path = models::FailJobPathParams {
        job_key: jobs[1].job_key.0.clone(),
    };
    let body: Option<models::JobFailRequest> = Some(
        serde_json::from_value(
            serde_json::json!({ "retries": 0, "jobLeaseToken": token(&jobs[1]) }),
        )
        .unwrap(),
    );
    for attempt in ["first", "replayed"] {
        assert!(
            matches!(
                server.fail_job_impl(&path, &body).await.unwrap(),
                FResp::Status204_TheJobIsFailed
            ),
            "the {attempt} failure under the recorded lease is a 204"
        );
    }

    let to = chrono::Utc::now() + chrono::Duration::hours(1);
    use apis::job::GetGlobalJobStatisticsResponse as GResp;
    let GResp::Status200_GlobalJobMetrics(g) = server
        .get_global_job_statistics_impl(&models::GetGlobalJobStatisticsQueryParams {
            from,
            to,
            job_type: Some("demo-work".into()),
        })
        .await
        .expect("global stats run")
    else {
        panic!("expected 200 from global stats");
    };
    assert_eq!(
        g.completed.count, 1,
        "a replayed completion is not recounted"
    );
    assert_eq!(g.failed.count, 1, "a replayed failure is not recounted");
}

/// A leased REST throw-error replayed under its recorded token is a 204 that
/// records the error statistic only once (#1181).
#[tokio::test]
async fn rest_thrown_error_replay_under_the_same_lease_is_an_idempotent_204() {
    let server = ServerImpl::default();
    let proc = ProcessBuilder::new("erroring-replay")
        .start_event("s")
        .service_task("work", "err-replay")
        .error_boundary_event("catch", "work", "E_BOOM")
        .end_event("e")
        .end_event("caught")
        .connect("s", "work")
        .connect("work", "e")
        .connect("catch", "caught")
        .build()
        .expect("valid error-boundary process");
    let mut names = std::collections::HashMap::new();
    names.insert(
        "erroring-replay".to_string(),
        "erroring-replay.bpmn".to_string(),
    );
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    server
        .create_for_stream(Some("erroring-replay".into()), None, Default::default())
        .await
        .expect("create the instance");
    await_job_key(&server, "err-replay").await;
    let jobs = server
        .activate_for_stream_with_lease("err-replay", "worker-e", 10, 60_000, None, true)
        .await;
    assert_eq!(jobs.len(), 1, "the err-replay job is activatable");
    let token = serde_json::to_value(&jobs[0]).unwrap()["jobLeaseToken"]
        .as_str()
        .expect("a leased activation carries a token")
        .to_owned();

    use apis::job::ThrowJobErrorResponse as ThResp;
    let path = models::ThrowJobErrorPathParams {
        job_key: jobs[0].job_key.0.clone(),
    };
    let req: models::JobErrorRequest = serde_json::from_value(serde_json::json!({
        "errorCode": "E_BOOM",
        "errorMessage": "kaboom",
        "jobLeaseToken": token,
    }))
    .unwrap();
    let before = server.job_statistics.lock_errors().len();
    for attempt in ["first", "replayed"] {
        assert!(
            matches!(
                server.throw_job_error_impl(&path, &req).await.unwrap(),
                ThResp::Status204_AnErrorIsThrownForTheJob
            ),
            "the {attempt} throw under the recorded lease is a 204"
        );
    }
    assert_eq!(
        server.job_statistics.lock_errors().len() - before,
        1,
        "a replayed throw-error is not recounted in error statistics"
    );
}

/// #934: forcing eviction past the ring capacity must surface
/// `isIncomplete == true` for any window reaching back into the evicted
/// range, while a window strictly after the eviction high-water mark (and
/// after the recording start) stays complete.
#[tokio::test]
async fn rest_job_statistics_is_incomplete_after_eviction() {
    let server = ServerImpl {
        job_statistics: JobStatisticsState::with_limits(1_000_000_000_000, 2),
        ..Default::default()
    };
    let base: u64 = 1_000_000_000_000;
    let global = |from_ms: u64| models::GetGlobalJobStatisticsQueryParams {
        from: ms_to_dt(from_ms).unwrap(),
        to: ms_to_dt(base + 10_000).unwrap(),
        job_type: None,
    };
    use apis::job::GetGlobalJobStatisticsResponse as GResp;
    let incomplete = |r: GResp| match r {
        GResp::Status200_GlobalJobMetrics(g) => g.is_incomplete,
        _ => panic!("expected 200 from global stats"),
    };

    server
        .job_statistics
        .record_completed("t".into(), None, base + 1_000);
    server
        .job_statistics
        .record_failed("t".into(), None, base + 2_000);
    let r = server
        .get_global_job_statistics_impl(&global(base))
        .await
        .unwrap();
    assert!(!incomplete(r), "nothing evicted yet: complete");

    // Third entry overflows capacity 2 → evicts the entry at base+1000.
    server
        .job_statistics
        .record_completed("t".into(), None, base + 3_000);
    let r = server
        .get_global_job_statistics_impl(&global(base))
        .await
        .unwrap();
    assert!(
        incomplete(r),
        "window covering an evicted entry is incomplete"
    );
    let r = server
        .get_global_job_statistics_impl(&global(base + 1_000))
        .await
        .unwrap();
    assert!(incomplete(r), "eviction high-water mark is inclusive");
    let r = server
        .get_global_job_statistics_impl(&global(base + 1_001))
        .await
        .unwrap();
    assert!(
        !incomplete(r),
        "window after every evicted entry is complete"
    );
}

/// #934: a window that starts before this process began recording reaches
/// across the restart boundary (the ephemeral log lost that history).
#[tokio::test]
async fn rest_job_statistics_is_incomplete_across_restart_boundary() {
    let since: u64 = 1_000_000_000_000;
    let server = ServerImpl {
        job_statistics: JobStatisticsState::with_limits(since, 10),
        ..Default::default()
    };
    use apis::job::GetGlobalJobStatisticsResponse as GResp;
    for (from_ms, want) in [(since - 1, true), (since, false)] {
        let r = server
            .get_global_job_statistics_impl(&models::GetGlobalJobStatisticsQueryParams {
                from: ms_to_dt(from_ms).unwrap(),
                to: ms_to_dt(since + 1).unwrap(),
                job_type: None,
            })
            .await
            .unwrap();
        let GResp::Status200_GlobalJobMetrics(g) = r else {
            panic!("expected 200");
        };
        assert_eq!(g.is_incomplete, want, "from={from_ms}");
    }
}

/// #934: the error log tracks its own eviction high-water mark.
#[test]
fn job_error_log_eviction_marks_incomplete() {
    let s = JobStatisticsState::with_limits(0, 1);
    s.record_error("t".into(), None, "E".into(), "m".into(), 5);
    assert!(!s.errors_incomplete(0));
    s.record_error("t".into(), None, "E".into(), "m".into(), 9);
    assert!(s.errors_incomplete(5));
    assert!(!s.errors_incomplete(6));
    assert!(!s.metrics_incomplete(0), "metrics log is independent");
}

#[tokio::test]
async fn rest_job_statistics_count_a_completed_job() {
    let server = ServerImpl::default();
    let from = chrono::Utc::now() - chrono::Duration::hours(1);

    // The seeded `demo` process parks a `demo-work` service-task job.
    server
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("create the demo instance");
    let job_key = await_job_key(&server, "demo-work").await;

    // Activate (which records the worker) then complete via the REST handler.
    let activated = server
        .activate_for_stream("demo-work", "worker-a", 10, 60_000, None)
        .await;
    assert_eq!(activated.len(), 1, "one demo-work job is activatable");
    use apis::job::CompleteJobResponse as CResp;
    let complete = server
        .complete_job_impl(
            &models::CompleteJobPathParams {
                job_key: job_key.to_string(),
            },
            &None,
        )
        .await
        .expect("completion runs");
    assert!(matches!(
        complete,
        CResp::Status204_TheJobWasCompletedSuccessfully
    ));

    let to = chrono::Utc::now() + chrono::Duration::hours(1);

    // Global: one created and one completed demo-work job, none failed.
    use apis::job::GetGlobalJobStatisticsResponse as GResp;
    let global = server
        .get_global_job_statistics_impl(&models::GetGlobalJobStatisticsQueryParams {
            from,
            to,
            job_type: Some("demo-work".into()),
        })
        .await
        .expect("global stats run");
    let GResp::Status200_GlobalJobMetrics(g) = global else {
        panic!("expected 200 from global stats");
    };
    assert_eq!(g.completed.count, 1, "one completed job");
    assert_eq!(g.created.count, 1, "one created job");
    assert_eq!(g.failed.count, 0, "no failed jobs");

    // By-types: the demo-work row carries the completed count and its worker.
    use apis::job::GetJobTypeStatisticsResponse as TResp;
    let mut tq = models::JobTypeStatisticsQuery::new();
    tq.filter = Some(models::JobTypeStatisticsFilter::new(from, to));
    let TResp::Status200_TheJobTypeStatisticsResult(t) = server
        .get_job_type_statistics_impl(&tq)
        .await
        .expect("by-types runs")
    else {
        panic!("expected 200 from by-types");
    };
    let row = t
        .items
        .iter()
        .find(|i| i.job_type == "demo-work")
        .expect("demo-work row present");
    assert_eq!(row.completed.count, 1);
    assert_eq!(row.created.count, 1);
    assert_eq!(
        row.workers, 1,
        "one distinct worker handled a demo-work job"
    );

    // By-workers: worker-a carries the completed job.
    use apis::job::GetJobWorkerStatisticsResponse as WResp;
    let wq = models::JobWorkerStatisticsQuery::new(models::JobWorkerStatisticsFilter::new(
        from,
        to,
        "demo-work".into(),
    ));
    let WResp::Status200_TheJobWorkerStatisticsResult(w) = server
        .get_job_worker_statistics_impl(&wq)
        .await
        .expect("by-workers runs")
    else {
        panic!("expected 200 from by-workers");
    };
    let wr = w
        .items
        .iter()
        .find(|i| i.worker == "worker-a")
        .expect("worker-a row present");
    assert_eq!(wr.completed.count, 1);

    // Time-series: the completed job lands in exactly one 1-minute bucket.
    use apis::job::GetJobTimeSeriesStatisticsResponse as TSResp;
    let mut tsf = models::JobTimeSeriesStatisticsFilter::new(from, to, "demo-work".into());
    tsf.resolution = Some("PT1M".into());
    let TSResp::Status200_TheJobTime(ts) = server
        .get_job_time_series_statistics_impl(&models::JobTimeSeriesStatisticsQuery::new(tsf))
        .await
        .expect("time-series runs")
    else {
        panic!("expected 200 from time-series");
    };
    let completed_total: i64 = ts.items.iter().map(|i| i.completed.count).sum();
    assert_eq!(completed_total, 1, "one completed job across all buckets");

    // Errors: none thrown, so a well-formed but empty result.
    use apis::job::GetJobErrorStatisticsResponse as EResp;
    let eq = models::JobErrorStatisticsQuery::new(models::JobErrorStatisticsFilter::new(
        from,
        to,
        "demo-work".into(),
    ));
    let EResp::Status200_TheJobErrorStatisticsResult(e) = server
        .get_job_error_statistics_impl(&eq)
        .await
        .expect("error stats run")
    else {
        panic!("expected 200 from error stats");
    };
    assert!(e.items.is_empty(), "no thrown errors recorded");
}

#[tokio::test]
async fn rest_job_statistics_count_a_failed_job() {
    let server = ServerImpl::default();
    let from = chrono::Utc::now() - chrono::Duration::hours(1);

    server
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("create the demo instance");
    let job_key = await_job_key(&server, "demo-work").await;
    server
        .activate_for_stream("demo-work", "worker-f", 10, 60_000, None)
        .await;

    use apis::job::FailJobResponse as FResp;
    let mut fail = models::JobFailRequest::new();
    fail.retries = Some(3);
    let failed = server
        .fail_job_impl(
            &models::FailJobPathParams {
                job_key: job_key.to_string(),
            },
            &Some(fail),
        )
        .await
        .expect("failure runs");
    assert!(matches!(failed, FResp::Status204_TheJobIsFailed));

    let to = chrono::Utc::now() + chrono::Duration::hours(1);
    use apis::job::GetGlobalJobStatisticsResponse as GResp;
    let GResp::Status200_GlobalJobMetrics(g) = server
        .get_global_job_statistics_impl(&models::GetGlobalJobStatisticsQueryParams {
            from,
            to,
            job_type: Some("demo-work".into()),
        })
        .await
        .expect("global stats run")
    else {
        panic!("expected 200 from global stats");
    };
    assert_eq!(g.failed.count, 1, "one failed job recorded");
}

/// #933 — Camunda 8 v2 `retryBackOff`: a REST fail with retries left and
/// a backoff is NOT immediately re-activatable, and a long-poll parked on
/// the job type is woken and served once the backoff elapses (there is no
/// journaled "backoff elapsed" event to wake it otherwise).
#[tokio::test]
async fn rest_fail_job_retry_backoff_delays_reactivation_and_wakes_long_poll() {
    let server = ServerImpl::default();
    server
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("create the demo instance");
    let job_key = await_job_key(&server, "demo-work").await;
    server
        .activate_for_stream("demo-work", "worker-f", 10, 60_000, None)
        .await;

    use apis::job::FailJobResponse as FResp;
    let backoff_ms: u64 = 1_500;
    let mut fail = models::JobFailRequest::new();
    fail.retries = Some(2);
    fail.retry_back_off = Some(backoff_ms as i64);
    let failed_at = std::time::Instant::now();
    // Lower bound on the persisted deadline: the server stamps
    // `retry_backoff_until` no earlier than this wall-clock instant plus
    // the backoff, so a serve at/after the deadline is at/after this too.
    let backoff_until = now_millis() + backoff_ms;
    let failed = server
        .fail_job_impl(
            &models::FailJobPathParams {
                job_key: job_key.to_string(),
            },
            &Some(fail),
        )
        .await
        .expect("failure runs");
    assert!(matches!(failed, FResp::Status204_TheJobIsFailed));

    let immediate = server
        .activate_for_stream("demo-work", "worker-g", 10, 60_000, None)
        .await;
    assert!(
        immediate.is_empty(),
        "a backed-off job must not be re-served before retryBackOff elapses"
    );

    let mut req = models::JobActivationRequest::new("demo-work".into(), 60_000, 10);
    req.request_timeout = Some(10_000);
    use apis::job::ActivateJobsResponse as ActR;
    let jobs = match server.activate_jobs_impl(&req).await.expect("activate ok") {
        ActR::Status200_TheListOfActivatedJobs(r) => r.jobs,
        other => panic!("expected 200 list, got {other:?}"),
    };
    let waited = failed_at.elapsed();
    assert_eq!(jobs.len(), 1, "the job is re-served after its backoff");
    assert_eq!(jobs[0].job_key.0, job_key.to_string());
    let served_at = now_millis();
    assert!(
        served_at >= backoff_until,
        "re-served at {served_at}, before the backoff deadline lower bound {backoff_until}"
    );
    assert!(
        waited < std::time::Duration::from_millis(9_000),
        "the long-poll must be woken by the backoff expiry, not its timeout ({waited:?})"
    );
}

/// #933 — zero / negative / absent `retryBackOff` are retryable at once.
#[tokio::test]
async fn rest_fail_job_non_positive_retry_backoff_is_immediately_retryable() {
    for backoff in [None, Some(0_i64), Some(-1_000)] {
        let server = ServerImpl::default();
        server
            .create_for_stream(Some("demo".into()), None, Default::default())
            .await
            .expect("create the demo instance");
        let job_key = await_job_key(&server, "demo-work").await;
        server
            .activate_for_stream("demo-work", "worker-f", 10, 60_000, None)
            .await;
        let mut fail = models::JobFailRequest::new();
        fail.retries = Some(2);
        fail.retry_back_off = backoff;
        let failed = server
            .fail_job_impl(
                &models::FailJobPathParams {
                    job_key: job_key.to_string(),
                },
                &Some(fail),
            )
            .await
            .expect("failure runs");
        assert!(matches!(
            failed,
            apis::job::FailJobResponse::Status204_TheJobIsFailed
        ));
        let again = server
            .activate_for_stream("demo-work", "worker-g", 10, 60_000, None)
            .await;
        assert_eq!(again.len(), 1, "retryBackOff {backoff:?} is immediate");
    }
}

#[test]
fn backoff_wake_delay_only_for_positive_backoff_with_retries_left() {
    assert_eq!(backoff_wake_delay(1, 0), None);
    assert_eq!(backoff_wake_delay(1, -5), None);
    assert_eq!(backoff_wake_delay(0, 5_000), None);
    assert_eq!(
        backoff_wake_delay(2, 5_000),
        Some(std::time::Duration::from_millis(5_001))
    );
}

/// #933 (review) — a restart during a persisted backoff restores the
/// deadline but drops the process-local wake task. `reschedule_backoff_wakes`
/// re-arms it from the replayed engine state, so a long-poll parked across
/// the restart is still woken when the backoff elapses (not at its request
/// timeout). This drives the same recovery the boot path runs, without a
/// real process bounce: fail with a backoff, drop the implicit wake (no
/// `signal_jobs_available_after_backoff` on this path), then reschedule.
#[tokio::test]
async fn restart_during_backoff_rearms_the_wake_and_serves_the_long_poll() {
    let server = ServerImpl::default();
    server
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("create the demo instance");
    let job_key = await_job_key(&server, "demo-work").await;
    server
        .activate_for_stream("demo-work", "worker-f", 10, 60_000, None)
        .await;

    // Fail with a backoff applied DIRECTLY on the engine actor — the
    // restart analogue: the deadline is persisted on the event, but no
    // process-local wake task is scheduled (that is what a bounce drops).
    let backoff_ms: u64 = 1_500;
    let (events, _commit) = server
        .apply_job_command_direct(
            job_key,
            Command::fail_job_with_backoff(job_key, 2, "flaky upstream", backoff_ms as i64),
        )
        .await
        .expect("the fail applies");
    let backoff_until = events
        .iter()
        .find_map(|e| match e {
            Event::JobFailed {
                retry_backoff_until: Some(until),
                ..
            } => Some(*until),
            _ => None,
        })
        .expect("the fail persists a backoff deadline");

    let parked_at = std::time::Instant::now();
    // Boot recovery: re-arm the wake from the replayed deadline.
    server.reschedule_backoff_wakes().await;

    let mut req = models::JobActivationRequest::new("demo-work".into(), 60_000, 10);
    req.request_timeout = Some(10_000);
    use apis::job::ActivateJobsResponse as ActR;
    let jobs = match server.activate_jobs_impl(&req).await.expect("activate ok") {
        ActR::Status200_TheListOfActivatedJobs(r) => r.jobs,
        other => panic!("expected 200 list, got {other:?}"),
    };
    let waited = parked_at.elapsed();
    assert_eq!(jobs.len(), 1, "the job is re-served after its backoff");
    assert_eq!(jobs[0].job_key.0, job_key.to_string());
    // Compare the server clock against the PERSISTED deadline: the backoff
    // began inside `apply_job_command_direct`, before `parked_at`, so the
    // wait measured from `parked_at` may legitimately be shorter.
    let served_at = now_millis();
    assert!(
        served_at >= backoff_until,
        "re-served at {served_at}, before the persisted deadline {backoff_until}"
    );
    assert!(
        waited < std::time::Duration::from_millis(9_000),
        "the re-armed wake must serve the long-poll, not its timeout ({waited:?})"
    );
}

/// #1327 — Zeebe parity: a fail with retries LEFT records the worker's
/// `errorMessage` on the job (not only the retries-exhausted incident), and
/// job search returns it, sets `hasFailedWithRetriesLeft`, and filters on
/// both. Previously the search result hard-coded `null` / `false`.
#[tokio::test]
async fn job_search_returns_and_filters_the_failure_error_message() {
    let server = ServerImpl::default();
    server
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("create the demo instance");
    let job_key = await_job_key(&server, "demo-work").await;
    server
        .activate_for_stream("demo-work", "worker-f", 10, 60_000, None)
        .await;

    use apis::job::FailJobResponse as FResp;
    let mut fail = models::JobFailRequest::new();
    fail.retries = Some(2);
    fail.error_message = Some("upstream 503".into());
    let failed = server
        .fail_job_impl(
            &models::FailJobPathParams {
                job_key: job_key.to_string(),
            },
            &Some(fail),
        )
        .await
        .expect("failure runs");
    assert!(matches!(failed, FResp::Status204_TheJobIsFailed));

    use apis::job::SearchJobsResponse as SResp;
    let search = |filter: models::JobFilter| {
        let server = &server;
        async move {
            let mut q = models::JobSearchQuery::new();
            q.filter = Some(filter);
            let SResp::Status200_TheJobSearchResult(r) = server
                .search_jobs_impl(&Some(q))
                .await
                .expect("search runs")
            else {
                panic!("expected 200 from job search");
            };
            r.items
        }
    };
    let mut by_message = models::JobFilter::new();
    by_message.error_message = Some(models::StringFilterProperty::String("upstream 503".into()));
    by_message.has_failed_with_retries_left = Some(true);
    let mut items = Vec::new();
    for _ in 0..200 {
        items = search(by_message.clone()).await;
        if !items.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(items.len(), 1, "the failed job matches its errorMessage");
    let job = &items[0];
    assert_eq!(job.job_key.0, job_key.to_string());
    assert_eq!(
        job.error_message,
        types::Nullable::Present("upstream 503".to_string())
    );
    assert!(job.has_failed_with_retries_left);
    assert_eq!(job.retries, 2);

    let mut other = models::JobFilter::new();
    other.error_message = Some(models::StringFilterProperty::String("nope".into()));
    assert!(
        search(other).await.is_empty(),
        "a different message matches nothing"
    );
    let mut not_failed = models::JobFilter::new();
    not_failed.has_failed_with_retries_left = Some(false);
    not_failed.job_key = by_message.job_key.clone();
    assert!(
        search(not_failed)
            .await
            .iter()
            .all(|j| j.job_key.0 != job_key.to_string()),
        "hasFailedWithRetriesLeft=false excludes the failed job"
    );

    // A thrown (uncaught) business error lands its errorCode + message on
    // the job, and errorCode is filterable.
    server
        .activate_for_stream("demo-work", "worker-f", 10, 60_000, None)
        .await;
    let mut thrown = models::JobErrorRequest::new("E42".into());
    thrown.error_message = Some(types::Nullable::Present("card declined".into()));
    let threw = server
        .throw_job_error_impl(
            &models::ThrowJobErrorPathParams {
                job_key: job_key.to_string(),
            },
            &thrown,
        )
        .await
        .expect("throw runs");
    assert!(matches!(
        threw,
        apis::job::ThrowJobErrorResponse::Status204_AnErrorIsThrownForTheJob
    ));
    let mut by_code = models::JobFilter::new();
    by_code.error_code = Some(models::StringFilterProperty::String("E42".into()));
    let mut items = Vec::new();
    for _ in 0..200 {
        items = search(by_code.clone()).await;
        if !items.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(items.len(), 1, "the errored job matches its errorCode");
    assert_eq!(
        items[0].error_code,
        types::Nullable::Present("E42".to_string())
    );
    assert_eq!(
        items[0].error_message,
        types::Nullable::Present("card declined".to_string())
    );
    let mut other_code = models::JobFilter::new();
    other_code.error_code = Some(models::StringFilterProperty::String("E43".into()));
    assert!(
        search(other_code).await.is_empty(),
        "a different errorCode matches nothing"
    );
}

/// #1344 — the Camunda-parity timing filters (`creationTime`,
/// `lastUpdateTime`, `endTime`) must actually select on the projected
/// timestamps, including the nullable `endTime` ($exists semantics): an
/// active job has a creation/last-update time but a NULL `endTime`, and only
/// a completed/cancelled job matches `endTime: {$exists: true}`. The existing
/// e2e only searches with `{}`, so this guards the filter wiring directly.
#[tokio::test]
async fn job_search_filters_timing_fields() {
    let server = ServerImpl::default();
    server
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("create the demo instance");
    let job_key = await_job_key(&server, "demo-work").await;
    let job_key = job_key.to_string();

    use apis::job::SearchJobsResponse as SResp;
    let search = |filter: models::JobFilter| {
        let server = &server;
        async move {
            let mut q = models::JobSearchQuery::new();
            q.filter = Some(filter);
            let SResp::Status200_TheJobSearchResult(r) = server
                .search_jobs_impl(&Some(q))
                .await
                .expect("search runs")
            else {
                panic!("expected 200 from job search");
            };
            r.items
        }
    };
    let exists = |want: bool| {
        Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(
            models::AdvancedDateTimeFilter {
                dollar_exists: Some(want),
                ..models::AdvancedDateTimeFilter::new()
            },
        ))
    };

    // Active job: creationTime + lastUpdateTime exist, endTime is NULL.
    let mut creation_present = models::JobFilter::new();
    creation_present.creation_time = exists(true);
    assert!(
        search(creation_present)
            .await
            .iter()
            .any(|j| j.job_key.0 == job_key),
        "an active job matches creationTime: {{$exists: true}}"
    );
    let mut last_update_present = models::JobFilter::new();
    last_update_present.last_update_time = exists(true);
    assert!(
        search(last_update_present)
            .await
            .iter()
            .any(|j| j.job_key.0 == job_key),
        "an active job matches lastUpdateTime: {{$exists: true}}"
    );
    let mut end_absent = models::JobFilter::new();
    end_absent.end_time = exists(false);
    assert!(
        search(end_absent)
            .await
            .iter()
            .any(|j| j.job_key.0 == job_key),
        "an active job matches endTime: {{$exists: false}}"
    );
    let mut end_present = models::JobFilter::new();
    end_present.end_time = exists(true);
    assert!(
        search(end_present.clone())
            .await
            .iter()
            .all(|j| j.job_key.0 != job_key),
        "an active job must NOT match endTime: {{$exists: true}}"
    );

    // Complete the job; now endTime exists.
    server
        .activate_for_stream("demo-work", "worker-t", 10, 60_000, None)
        .await;
    use apis::job::CompleteJobResponse as CResp;
    let done = server
        .complete_job_impl(
            &models::CompleteJobPathParams {
                job_key: job_key.clone(),
            },
            &None,
        )
        .await
        .expect("completion runs");
    assert!(matches!(
        done,
        CResp::Status204_TheJobWasCompletedSuccessfully
    ));

    let mut matched = Vec::new();
    for _ in 0..200 {
        matched = search(end_present.clone()).await;
        if matched.iter().any(|j| j.job_key.0 == job_key) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        matched.iter().any(|j| j.job_key.0 == job_key),
        "a completed job matches endTime: {{$exists: true}}"
    );
    let mut end_absent_after = models::JobFilter::new();
    end_absent_after.end_time = exists(false);
    assert!(
        search(end_absent_after)
            .await
            .iter()
            .all(|j| j.job_key.0 != job_key),
        "a completed job must NOT match endTime: {{$exists: false}}"
    );
}

/// #1344 — regression for the numeric `processDefinitionKey` sort. The key
/// is a numeric id stored as its decimal string; sorting it lexicographically
/// put `"10"` before `"2"`. The full search harness can only mint same-length
/// definition keys (where lexicographic == numeric), so it cannot exercise
/// this bug — this drives the extracted [`job_sort_val`] ordering contract
/// directly with crafted keys. Guards the whole numeric-key sort class.
#[test]
fn job_sort_processdefinitionkey_is_numeric_not_lexicographic() {
    fn job_row_with_def_key(key: Key, def_key: &str) -> readstore::JobRow {
        readstore::JobRow {
            key,
            instance_key: 1,
            element_instance_key: 1,
            element_id: "t".to_string(),
            job_type: "worker".to_string(),
            state: nanobpmn_engine_core::JobState::Created,
            retries: 3,
            worker: None,
            deadline_ms: None,
            process_definition_id: "proc".to_string(),
            process_definition_key: def_key.to_string(),
            kind: nanobpmn_engine_core::JobKind::BpmnElement,
            created_at_ms: 0,
            last_update_ms: None,
            end_ms: None,
            read_set: Vec::new(),
            lease_token: None,
            business_id: None,
            error_message: None,
            error_code: None,
            has_failed_with_retries_left: false,
            last_event_identity_ms: 0,
            last_event_position: 0,
        }
    }

    // Worker sorts on the projected response value: `None` and a legacy
    // `Some("")` both return `""`, so they tie and the key tiebreak orders them.
    let mut no_worker = job_row_with_def_key(300, "1");
    no_worker.worker = None;
    let mut empty_worker = job_row_with_def_key(301, "1");
    empty_worker.worker = Some(String::new());
    for descending in [false, true] {
        let mut rows: Vec<&readstore::JobRow> = vec![&empty_worker, &no_worker];
        query::sort_items(
            &mut rows,
            &[query::SortKey {
                field: "worker".to_string(),
                descending,
            }],
            |job, field| job_sort_val(job, field),
            |job| job.key,
        );
        assert_eq!(
            rows.iter().map(|j| j.key).collect::<Vec<_>>(),
            vec![300, 301]
        );
    }

    let two = job_row_with_def_key(100, "2");
    let ten = job_row_with_def_key(200, "10");

    // Unit contract: the key projects as a number, so `2 < 10`.
    assert!(matches!(
        job_sort_val(&two, "processDefinitionKey"),
        query::SortVal::Num(2)
    ));
    assert!(matches!(
        job_sort_val(&ten, "processDefinitionKey"),
        query::SortVal::Num(10)
    ));

    // End-to-end through the shared sorter: ascending puts "2" before "10"
    // (a lexicographic sort would invert them); descending is the mirror.
    let sorted = |descending: bool| {
        let mut rows: Vec<&readstore::JobRow> = vec![&ten, &two];
        query::sort_items(
            &mut rows,
            &[query::SortKey {
                field: "processDefinitionKey".to_string(),
                descending,
            }],
            |job, field| job_sort_val(job, field),
            |job| job.key,
        );
        rows.iter().map(|j| j.key).collect::<Vec<_>>()
    };
    assert_eq!(
        sorted(false),
        vec![100, 200],
        "ascending numeric sort: processDefinitionKey 2 before 10"
    );
    assert_eq!(
        sorted(true),
        vec![200, 100],
        "descending numeric sort: processDefinitionKey 10 before 2"
    );
}

/// #1298 — `searchResources` sorts `deploymentKey` on the creating
/// deployment's key, not the per-resource key: resources of one deployment
/// tie, so a secondary sort orders them, and DESC reverses deployments
/// while keeping the ascending resource-key tiebreak within one.
#[test]
fn resource_sort_deployment_key_ties_within_a_deployment() {
    fn row(
        resource_key: u64,
        deployment_key: Option<u64>,
        name: &str,
    ) -> readstore::ResourceMetaRow {
        readstore::ResourceMetaRow {
            resource_key,
            resource_id: name.to_string(),
            resource_name: name.to_string(),
            version: 1,
            version_tag: None,
            tenant_id: "<default>".to_string(),
            deployment_key,
        }
    }
    // Deployment 10 owns resources 11 ("z") and 12 ("a"); deployment 20
    // owns 21 ("m"); 5 is a legacy row with no recorded deployment.
    let rows = [
        row(11, Some(10), "z"),
        row(12, Some(10), "a"),
        row(21, Some(20), "m"),
        row(5, None, "legacy"),
    ];
    let sorted = |keys: &[(&str, bool)]| {
        let mut refs: Vec<&readstore::ResourceMetaRow> = rows.iter().collect();
        let keys: Vec<query::SortKey> = keys
            .iter()
            .map(|(f, d)| query::SortKey {
                field: (*f).to_string(),
                descending: *d,
            })
            .collect();
        query::sort_items(
            &mut refs,
            &keys,
            |r, f| resource_sort_val(r, f),
            |r| r.resource_key,
        );
        refs.iter().map(|r| r.resource_key).collect::<Vec<_>>()
    };
    assert_eq!(sorted(&[("deploymentKey", false)]), vec![5, 11, 12, 21]);
    assert_eq!(sorted(&[("deploymentKey", true)]), vec![21, 11, 12, 5]);
    assert_eq!(
        sorted(&[("deploymentKey", false), ("resourceName", false)]),
        vec![5, 12, 11, 21]
    );
}

/// #1344 — `deadline` is the one NULLABLE job filter: an explicit
/// `{"deadline": null}` must select jobs with NO deadline, NOT be treated as
/// an omitted filter (which would return every job, including ones carrying a
/// deadline). A freshly created (not yet activated) job has no deadline; an
/// activated one does.
#[tokio::test]
async fn job_search_null_deadline_filter_selects_jobs_without_a_deadline() {
    let server = ServerImpl::default();
    server
        .create_for_stream(Some("demo".into()), None, Default::default())
        .await
        .expect("create the demo instance");
    let job_key = await_job_key(&server, "demo-work").await.to_string();

    use apis::job::SearchJobsResponse as SResp;
    let has_job = |filter: models::JobFilter| {
        let server = &server;
        let job_key = job_key.clone();
        async move {
            let mut q = models::JobSearchQuery::new();
            q.filter = Some(filter);
            let SResp::Status200_TheJobSearchResult(r) = server
                .search_jobs_impl(&Some(q))
                .await
                .expect("search runs")
            else {
                panic!("expected 200 from job search");
            };
            r.items.iter().any(|j| j.job_key.0 == job_key)
        }
    };

    // Before activation the job has no deadline: `deadline: null` matches it.
    let mut null_deadline = models::JobFilter::new();
    null_deadline.deadline = Some(types::Nullable::Null);
    assert!(
        has_job(null_deadline).await,
        "a job with no deadline must match an explicit deadline:null filter"
    );

    // Activate with a deadline; now `deadline: null` must NOT match it.
    // Activate WITH A LEASE so the activation is durable (`JobActivated` is
    // journaled + exported, stamping the deadline onto the read-model row);
    // the demo job otherwise takes the leader-local soft path, which never
    // exports `JobActivated` and leaves the read-model deadline NULL.
    server
        .activate_for_stream_with_lease("demo-work", "worker-d", 10, 60_000, None, true)
        .await;
    let mut null_deadline_after = models::JobFilter::new();
    null_deadline_after.deadline = Some(types::Nullable::Null);
    // Poll until the activation (and its deadline) is projected.
    let mut still_matches = true;
    for _ in 0..200 {
        still_matches = has_job(null_deadline_after.clone()).await;
        if !still_matches {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        !still_matches,
        "an activated job WITH a deadline must NOT match deadline:null"
    );

    // An omitted deadline filter still matches regardless.
    assert!(
        has_job(models::JobFilter::new()).await,
        "omitting the deadline filter must match a job regardless of its deadline"
    );
}

#[tokio::test]
async fn rest_job_error_statistics_count_a_thrown_error() {
    let server = ServerImpl::default();
    let from = chrono::Utc::now() - chrono::Duration::hours(1);

    // A service task with an error boundary catch, so a thrown BPMN error is
    // handled (204) rather than raising an incident.
    let proc = ProcessBuilder::new("erroring")
        .start_event("s")
        .service_task("work", "err-work")
        .error_boundary_event("catch", "work", "E_BOOM")
        .end_event("e")
        .end_event("caught")
        .connect("s", "work")
        .connect("work", "e")
        .connect("catch", "caught")
        .build()
        .expect("valid error-boundary process");
    let mut names = std::collections::HashMap::new();
    names.insert("erroring".to_string(), "erroring.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    server
        .create_for_stream(Some("erroring".into()), None, Default::default())
        .await
        .expect("create the erroring instance");
    let job_key = await_job_key(&server, "err-work").await;
    server
        .activate_for_stream("err-work", "worker-e", 10, 60_000, None)
        .await;

    use apis::job::ThrowJobErrorResponse as ThResp;
    let mut err_req = models::JobErrorRequest::new("E_BOOM".into());
    err_req.error_message = Some(types::Nullable::Present("kaboom".into()));
    let thrown = server
        .throw_job_error_impl(
            &models::ThrowJobErrorPathParams {
                job_key: job_key.to_string(),
            },
            &err_req,
        )
        .await
        .expect("throw runs");
    assert!(
        matches!(thrown, ThResp::Status204_AnErrorIsThrownForTheJob),
        "the boundary-caught error is accepted (204)"
    );

    let to = chrono::Utc::now() + chrono::Duration::hours(1);
    use apis::job::GetJobErrorStatisticsResponse as EResp;
    let eq = models::JobErrorStatisticsQuery::new(models::JobErrorStatisticsFilter::new(
        from,
        to,
        "err-work".into(),
    ));
    let EResp::Status200_TheJobErrorStatisticsResult(e) = server
        .get_job_error_statistics_impl(&eq)
        .await
        .expect("error stats run")
    else {
        panic!("expected 200 from error stats");
    };
    let row = e
        .items
        .iter()
        .find(|i| i.error_code == "E_BOOM")
        .expect("the E_BOOM error row is present");
    assert_eq!(row.error_message, "kaboom");
    assert_eq!(row.workers, 1, "one worker hit the error");
}

#[tokio::test]
async fn rest_job_time_series_rejects_a_bad_resolution() {
    use apis::job::GetJobTimeSeriesStatisticsResponse as R;
    let server = ServerImpl::default();
    let now = chrono::Utc::now();
    let mut filter = models::JobTimeSeriesStatisticsFilter::new(
        now - chrono::Duration::minutes(5),
        now,
        "x".into(),
    );
    filter.resolution = Some("nonsense".into());
    let resp = server
        .get_job_time_series_statistics_impl(&models::JobTimeSeriesStatisticsQuery::new(filter))
        .await
        .expect("handler runs");
    assert!(
        matches!(resp, R::Status400_TheProvidedDataIsNotValid(_)),
        "an unparseable ISO-8601 resolution must be rejected"
    );
}

/// Regression guard: when `to` falls exactly on a bucket boundary the query
/// window `[from, to]` must not spawn a spurious extra bucket, and an event
/// recorded at exactly `to` must be counted in the (inclusive) final bucket
/// rather than spilling into a new bucket starting at `to`.
///
/// Deterministic by construction (#2564): every instant is a fixed epoch
/// constant, never a clock read, and the handler's bucketing reads no clock
/// either, so there is no boundary computed at two different instants. Its
/// one full-suite failure was a nextest LEAK report on a pure in-memory test:
/// the victim of a sibling test process inheriting its stdout pipe (the
/// #2618 class), fixed for this binary by the pre-`main` inherited-pipe
/// sanitiser (`tests/common/inherited_pipes.rs`, guarded by
/// `inherited_pipe_fds_are_closed_before_tests_run`). Keep it clock-free.
#[tokio::test]
async fn rest_job_time_series_boundary_to_stays_in_last_bucket() {
    let server = ServerImpl::default();
    let from_ms: u64 = 1_000_000_000_000;
    let resolution_ms: u64 = 60_000;
    let to_ms = from_ms + resolution_ms; // `to` lands on a bucket boundary.

    // A completed job at exactly `to` and another squarely in the first bucket.
    server
        .job_statistics
        .record_completed("boundary".into(), Some("w".into()), to_ms);
    server
        .job_statistics
        .record_completed("boundary".into(), Some("w".into()), from_ms + 1_000);

    let from = ms_to_dt(from_ms).unwrap();
    let to = ms_to_dt(to_ms).unwrap();
    let mut filter = models::JobTimeSeriesStatisticsFilter::new(from, to, "boundary".into());
    filter.resolution = Some("PT1M".into());

    use apis::job::GetJobTimeSeriesStatisticsResponse as R;
    let R::Status200_TheJobTime(ts) = server
        .get_job_time_series_statistics_impl(&models::JobTimeSeriesStatisticsQuery::new(filter))
        .await
        .expect("handler runs")
    else {
        panic!("expected 200 from time-series");
    };

    assert_eq!(
        ts.items.len(),
        1,
        "a one-resolution window must produce exactly one bucket, not an extra empty one"
    );
    assert_eq!(
        ts.items[0].completed.count, 2,
        "both events, including the one at exactly `to`, land in the inclusive final bucket"
    );
}

/// Regression guard for the bucket-count off-by-one: the window is inclusive
/// (`[from, to]`), so a span that is not an exact multiple of the resolution
/// emits `ceil(span / resolution)` buckets. A span of `10_000 * res + 1`
/// therefore yields 10_001 buckets and must be rejected, while an exact
/// `10_000 * res` span (10_000 buckets) is allowed. A floor-division guard
/// wrongly admitted the former.
#[tokio::test]
async fn rest_job_time_series_bucket_guard_is_exact_at_the_boundary() {
    use apis::job::GetJobTimeSeriesStatisticsResponse as R;
    let server = ServerImpl::default();
    let from_ms: u64 = 1_000_000_000_000;
    let resolution_ms: u64 = 60_000; // PT1M

    let make_query = |to_ms: u64| {
        let from = ms_to_dt(from_ms).unwrap();
        let to = ms_to_dt(to_ms).unwrap();
        let mut filter = models::JobTimeSeriesStatisticsFilter::new(from, to, "guard".into());
        filter.resolution = Some("PT1M".into());
        models::JobTimeSeriesStatisticsQuery::new(filter)
    };

    // Exactly 10_000 buckets — accepted.
    let resp = server
        .get_job_time_series_statistics_impl(&make_query(from_ms + 10_000 * resolution_ms))
        .await
        .expect("handler runs");
    assert!(
        matches!(resp, R::Status200_TheJobTime(_)),
        "a span producing exactly 10000 buckets must be accepted"
    );

    // 10_001 buckets (one extra millisecond of span) — rejected.
    let resp = server
        .get_job_time_series_statistics_impl(&make_query(from_ms + 10_000 * resolution_ms + 1))
        .await
        .expect("handler runs");
    assert!(
        matches!(resp, R::Status400_TheProvidedDataIsNotValid(_)),
        "a span producing 10001 buckets must be rejected by the guard"
    );
}

/// Regression guard for the zero-span window (`from == to`). The emitter
/// always produces at least one bucket, so the bucket-count must be clamped
/// to a floor of 1; a naive `ceil(0 / res) == 0` would leave no buckets to
/// aggregate into and (with the single-pass indexer) underflow `num_buckets
/// - 1`. An event at that single instant must be counted in the lone bucket.
#[tokio::test]
async fn rest_job_time_series_zero_span_window_emits_one_bucket() {
    let server = ServerImpl::default();
    let at_ms: u64 = 1_000_000_000_000;

    server
        .job_statistics
        .record_completed("zero".into(), Some("w".into()), at_ms);

    let instant = ms_to_dt(at_ms).unwrap();
    let mut filter = models::JobTimeSeriesStatisticsFilter::new(instant, instant, "zero".into());
    filter.resolution = Some("PT1M".into());

    use apis::job::GetJobTimeSeriesStatisticsResponse as R;
    let R::Status200_TheJobTime(ts) = server
        .get_job_time_series_statistics_impl(&models::JobTimeSeriesStatisticsQuery::new(filter))
        .await
        .expect("handler runs")
    else {
        panic!("expected 200 from time-series");
    };

    assert_eq!(
        ts.items.len(),
        1,
        "a zero-span window must still emit exactly one bucket"
    );
    assert_eq!(
        ts.items[0].completed.count, 1,
        "the single instant's event lands in the lone bucket"
    );
}

/// Regression guard for the single-pass bucket aggregation (replacing the
/// former O(buckets × events) rescan): events spread across several buckets
/// must each land in the bucket whose half-open `[start, end)` range contains
/// them, with the final bucket inclusive of `to`. This pins the per-bucket
/// distribution, not just the grand total.
#[tokio::test]
async fn rest_job_time_series_distributes_events_across_buckets() {
    let server = ServerImpl::default();
    let from_ms: u64 = 1_000_000_000_000;
    let resolution_ms: u64 = 60_000;
    let to_ms = from_ms + 3 * resolution_ms; // inclusive [from, to] => 3 buckets

    // Bucket 0: two completed. Bucket 2 (the inclusive last bucket): one
    // completed + one failed mid-bucket, plus one completed at exactly
    // `to_ms` which folds into this final bucket. Bucket 1 stays empty.
    server
        .job_statistics
        .record_completed("dist".into(), Some("w".into()), from_ms + 1_000);
    server
        .job_statistics
        .record_completed("dist".into(), Some("w".into()), from_ms + 2_000);
    server.job_statistics.record_completed(
        "dist".into(),
        Some("w".into()),
        from_ms + 2 * resolution_ms + 500,
    );
    server.job_statistics.record_failed(
        "dist".into(),
        Some("w".into()),
        from_ms + 2 * resolution_ms + 600,
    );
    server
        .job_statistics
        .record_completed("dist".into(), Some("w".into()), to_ms);

    let from = ms_to_dt(from_ms).unwrap();
    let to = ms_to_dt(to_ms).unwrap();
    let mut filter = models::JobTimeSeriesStatisticsFilter::new(from, to, "dist".into());
    filter.resolution = Some("PT1M".into());

    use apis::job::GetJobTimeSeriesStatisticsResponse as R;
    let R::Status200_TheJobTime(ts) = server
        .get_job_time_series_statistics_impl(&models::JobTimeSeriesStatisticsQuery::new(filter))
        .await
        .expect("handler runs")
    else {
        panic!("expected 200 from time-series");
    };

    assert_eq!(
        ts.items.len(),
        3,
        "an inclusive 3-resolution span has 3 buckets"
    );
    let completed: Vec<i64> = ts.items.iter().map(|i| i.completed.count).collect();
    let failed: Vec<i64> = ts.items.iter().map(|i| i.failed.count).collect();
    assert_eq!(completed, vec![2, 0, 2], "completed per bucket");
    assert_eq!(failed, vec![0, 0, 1], "failed per bucket");
}

/// #2863: `getProcessDefinitionMessageSubscriptionStatistics` was a 501 stub,
/// which made the Camunda connectors inbound importer fail on every poll. It
/// aggregates the same rows `searchMessageSubscriptions` sees, per definition.
#[tokio::test]
async fn message_subscription_statistics_group_open_subscriptions_by_definition() {
    use apis::process_definition::GetProcessDefinitionMessageSubscriptionStatisticsResponse as Resp;
    let server = ServerImpl::default();

    let waiter = ProcessBuilder::new("waiter")
        .start_event("s")
        .message_intermediate_catch_event("await", "OrderPlaced", "orderId")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process");
    let mut names = std::collections::HashMap::new();
    names.insert("waiter".to_string(), "waiter.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![waiter],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    for order in ["A1", "A2"] {
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("orderId".to_string(), Value::Str(order.to_string()));
        server
            .create_for_stream(Some("waiter".into()), None, vars)
            .await
            .expect("create waiter");
    }

    let stats = |filter: Option<models::MessageSubscriptionFilter>| {
        let server = &server;
        async move {
            let resp = server
                .get_process_definition_message_subscription_statistics_impl(&Some(
                    models::ProcessDefinitionMessageSubscriptionStatisticsQuery {
                        page: None,
                        filter,
                    },
                ))
                .await
                .expect("statistics return");
            let Resp::Status200_TheProcessDefinitionMessageSubscriptionStatisticsResult(result) =
                resp
            else {
                panic!("expected a 200 result, got {resp:?}");
            };
            result
        }
    };

    let mut result = stats(None).await;
    for _ in 0..200 {
        if result.items.first().map(|i| i.active_subscriptions) == Some(2) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        result = stats(None).await;
    }
    assert_eq!(result.items.len(), 1, "one definition holds subscriptions");
    let item = &result.items[0];
    assert_eq!(item.process_definition_id, "waiter");
    assert_eq!(item.tenant_id, "<default>");
    assert_eq!(item.active_subscriptions, 2);
    assert_eq!(item.process_instances_with_active_subscriptions, 2);
    assert_eq!(result.page.total_items, 1);

    // The filter is the searchMessageSubscriptions filter.
    let miss = models::MessageSubscriptionFilter {
        message_name: Some(models::StringFilterProperty::String("Nope".to_string())),
        ..models::MessageSubscriptionFilter::new()
    };
    assert!(stats(Some(miss)).await.items.is_empty());

    // Bodyless request is accepted.
    let resp = server
        .get_process_definition_message_subscription_statistics_impl(&None)
        .await
        .expect("statistics return");
    assert!(matches!(
        resp,
        Resp::Status200_TheProcessDefinitionMessageSubscriptionStatisticsResult(_)
    ));
}

/// #2925 review: the statistics kernel counts every subscription row but only
/// DISTINCT non-null instance keys. Repeated instance keys (two catch events of
/// one instance) and definition-scoped START_EVENT rows without an instance
/// (the inbound-connector case) must not inflate the instance count.
#[test]
fn message_subscription_statistics_count_distinct_instances_and_instance_less_rows() {
    use crate::{MessageSubscriptionStatistics as S, message_subscription_statistics as stats};
    let rows = vec![
        (20, "b".to_string(), None),
        (10, "a".to_string(), Some(7)),
        (10, "a".to_string(), Some(7)),
        (10, "a".to_string(), Some(8)),
        (10, "a".to_string(), None),
        (20, "b".to_string(), None),
    ];
    assert_eq!(
        stats(rows),
        vec![
            S {
                process_definition_key: 10,
                process_definition_id: "a".into(),
                subscriptions: 4,
                instances: 2,
            },
            S {
                process_definition_key: 20,
                process_definition_id: "b".into(),
                subscriptions: 2,
                instances: 0,
            },
        ]
    );
    assert!(stats(Vec::new()).is_empty());
}

/// #2925 review: the default-physical-tenant aliases of the public routes are
/// mounted (not just exempted by the security gate) and answer like `/v2`.
#[tokio::test]
async fn default_tenant_public_aliases_are_mounted() {
    use tower::ServiceExt;
    let app = crate::default_tenant_public_alias_router(ServerImpl::default());
    let get = |path: &str| {
        axum::http::Request::builder()
            .uri(path)
            .body(axum::body::Body::empty())
            .expect("request")
    };
    let status = app
        .clone()
        .oneshot(get("/physical-tenants/default/v2/status"))
        .await
        .expect("status");
    assert_eq!(status.status(), axum::http::StatusCode::NO_CONTENT);
    let license = app
        .clone()
        .oneshot(get("/physical-tenants/default/v2/license"))
        .await
        .expect("license");
    assert_eq!(license.status(), axum::http::StatusCode::OK);
    let body = axum::body::to_bytes(license.into_body(), 1 << 16)
        .await
        .expect("body");
    let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(json["licenseType"], "unknown");
    let other = app
        .oneshot(get("/physical-tenants/other/v2/status"))
        .await
        .expect("other");
    assert_eq!(other.status(), axum::http::StatusCode::NOT_FOUND);
}

/// #2925 review: tenant status is "any partition has a healthy leader",
/// whichever gateway is asked. Two nodes, two partitions, RF=1: once node 0's
/// own partition stops, node 0 must still report UP because node 1's
/// partition (which node 0 does not host) has a quorum-backed leader.
#[tokio::test]
async fn status_probes_replicas_of_unhosted_partitions() {
    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for _ in 0..2 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind node");
        peers.push(crate::test_peer_url::peer_url(
            l.local_addr().expect("addr").port(),
        ));
        listeners.push(l);
    }
    let nodes: Vec<_> = (0..2u32)
        .map(|node_id| {
            let topology = cluster::Topology {
                node_id,
                peers: peers.clone(),
                num_partitions: 2,
                replication_factor: 1,
            };
            let journals: Vec<Journal> = topology
                .local_partitions()
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect();
            build_server_in_memory(journals, topology)
        })
        .collect();
    for (server, listener) in nodes.iter().cloned().zip(listeners) {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    futures_util::future::join_all(nodes.iter().map(|n| n.raft_bootstrap())).await;
    let up = Ok(apis::cluster::GetStatusResponse::Status204_TheDefaultPhysicalTenantIsUPAndHasAtLeastOnePartitionWithAHealthyLeader);
    for (i, node) in nodes.iter().enumerate() {
        let mut healthy = false;
        for _ in 0..200 {
            if node.get_status_impl().await == up {
                healthy = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(healthy, "node {i} is UP while both partitions lead");
    }
    // Stop node 0's only hosted group (partition 0).
    for p in 0..2u64 {
        if let Some(part) = nodes[0].raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    for (i, node) in nodes.iter().enumerate() {
        assert_eq!(
            node.get_status_impl().await,
            up,
            "node {i}: partition 1 still has a healthy leader, so the tenant is UP"
        );
    }
    for node in &nodes {
        for p in 0..2u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #2925 review: a gateway whose own Raft cores stopped (its hosted group is
/// leaderless locally) must still probe the partition's remote replicas. Three
/// nodes, three partitions, RF=3: after a follower's cores stop, the other two
/// keep a quorum-backed leader, so the stopped node's gateway reports UP.
#[tokio::test]
async fn status_probes_remote_replicas_when_local_group_is_leaderless() {
    const N: u32 = 3;
    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for _ in 0..N {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind node");
        peers.push(crate::test_peer_url::peer_url(
            l.local_addr().expect("addr").port(),
        ));
        listeners.push(l);
    }
    let nodes: Vec<_> = (0..N)
        .map(|node_id| {
            let topology = cluster::Topology {
                node_id,
                peers: peers.clone(),
                num_partitions: u64::from(N),
                replication_factor: N,
            };
            let journals: Vec<Journal> = topology
                .local_partitions()
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect();
            build_server_in_memory(journals, topology)
        })
        .collect();
    for (server, listener) in nodes.iter().cloned().zip(listeners) {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    futures_util::future::join_all(nodes.iter().map(|n| n.raft_bootstrap())).await;
    let leader_seen = |node: &ServerImpl| {
        node.raft_registry()
            .get(0u64)
            .and_then(|part| part.raft.metrics().borrow().current_leader)
    };
    let mut leader = None;
    for _ in 0..500 {
        let seen: Vec<_> = nodes.iter().map(leader_seen).collect();
        if let Some(Some(l)) = seen.first()
            && seen.iter().all(|s| *s == Some(*l))
        {
            leader = Some(*l);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let leader = leader.expect("one agreed leader") as usize;
    let stopped = (0..N as usize).find(|&i| i != leader).expect("a follower");
    for p in 0..u64::from(N) {
        if let Some(part) = nodes[stopped].raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    assert!(
        nodes[stopped].raft_registry().get(0u64).is_some(),
        "the stopped group stays registered (the case the unhosted fallback misses)"
    );
    let up = Ok(apis::cluster::GetStatusResponse::Status204_TheDefaultPhysicalTenantIsUPAndHasAtLeastOnePartitionWithAHealthyLeader);
    let mut healthy = false;
    for _ in 0..200 {
        if nodes[stopped].get_status_impl().await == up {
            healthy = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        healthy,
        "the other two replicas keep a quorum-backed leader, so the stopped node's gateway is UP"
    );
    for node in &nodes {
        for p in 0..u64::from(N) {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #2925 review: a known local leader must not stop `getStatus` probing the
/// partition's other replicas — an isolated former leader keeps a stale
/// `current_leader = Some(me)` while the others elect a healthy replacement.
#[test]
fn status_probe_targets_include_other_replicas_beside_known_leader() {
    use crate::status_probe_targets as t;
    assert_eq!(t(Some(0), &[0, 1, 2], 0), vec![0, 1, 2], "minority leader");
    assert_eq!(t(Some(1), &[0, 1, 2], 0), vec![1, 2], "follower");
    assert_eq!(t(None, &[0, 1, 2], 0), vec![1, 2], "leaderless local group");
    assert_eq!(t(None, &[0], 0), Vec::<u64>::new(), "RF=1, sole replica");
    assert_eq!(t(None, &[1], 0), vec![1], "unhosted partition");
}

/// #2925 review: `getStatus` reads live Raft leadership, not static topology,
/// and a leader without a quorum never counts as healthy.
#[test]
fn status_decision_fails_closed_on_leaderless_raft() {
    use crate::{PartitionLeaderHealth as H, cluster_status_up_decision as up};
    assert!(up(&[H::NotHosted], false));
    assert!(!up(&[], false));
    assert!(
        !up(&[H::Leaderless, H::Leaderless], true),
        "all leaderless is DOWN"
    );
    assert!(
        !up(&[H::NotHosted, H::NotHosted], true),
        "no hosted group is DOWN"
    );
    assert!(
        !up(&[H::LeaderUnconfirmed, H::Leaderless], true),
        "a known but unconfirmed leader may not commit: DOWN"
    );
    assert!(up(&[H::LeaderUnconfirmed, H::LeaderQuorumConfirmed], true));
}

/// #2925 review: losing quorum while the leader stays known must report the
/// tenant DOWN. RF=2 over two nodes; node 1's Raft groups shut down, so node
/// 0 still believes it leads its partitions (openraft keeps a quorum-less
/// leader in `Leader` state) but can no longer commit.
#[tokio::test]
async fn status_is_down_when_leader_loses_quorum() {
    use crate::raft::RaftPartition;
    let l0 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 0");
    let p0 = l0.local_addr().expect("addr0").port();
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node 1");
    let p1 = l1.local_addr().expect("addr1").port();
    let peers = vec![
        crate::test_peer_url::peer_url(p0),
        crate::test_peer_url::peer_url(p1),
    ];
    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 2,
            replication_factor: 2,
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let node0 = build_node(0);
    let node1 = build_node(1);
    for (server, listener) in [(node0.clone(), l0), (node1.clone(), l1)] {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    tokio::join!(node0.raft_bootstrap(), node1.raft_bootstrap());

    let metrics = |node: &ServerImpl, p: u64| {
        node.raft_registry()
            .get(p)
            .map(|part: Arc<RaftPartition>| part.raft.metrics().borrow().clone())
    };
    let mut led = false;
    for _ in 0..400 {
        if metrics(&node0, 0).and_then(|m| m.current_leader) == Some(0) {
            led = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(led, "node 0 must lead partition 0");
    assert_eq!(
        node0.get_status_impl().await,
        Ok(apis::cluster::GetStatusResponse::Status204_TheDefaultPhysicalTenantIsUPAndHasAtLeastOnePartitionWithAHealthyLeader),
        "a quorum-backed leader is UP"
    );

    // Lose quorum: node 1's groups stop.
    for p in 0..2u64 {
        if let Some(part) = node1.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    // Node 0's follower group(s) lose their leader on election timeout; its
    // own group keeps itself as leader.
    let mut settled = false;
    for _ in 0..400 {
        let followers_leaderless = (0..2u64).all(|p| match metrics(&node0, p) {
            Some(m) if m.state != openraft::ServerState::Leader => m.current_leader.is_none(),
            _ => true,
        });
        if followers_leaderless {
            settled = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        settled,
        "node 0's follower groups must drop the dead leader"
    );
    let m0 = metrics(&node0, 0).expect("partition 0 hosted");
    assert_eq!(
        m0.state,
        openraft::ServerState::Leader,
        "leader stays known"
    );
    assert_eq!(m0.current_leader, Some(0), "leader stays known");
    assert_eq!(
        node0.get_status_impl().await,
        Ok(apis::cluster::GetStatusResponse::Status503_TheDefaultPhysicalTenantIsDOWNAndDoesNotHaveAnyPartitionWithAHealthyLeader),
        "a leader without quorum cannot commit: DOWN"
    );

    for node in [&node0, &node1] {
        for p in 0..2u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #2925 review: a FOLLOWER still hearing its leader's heartbeats must not
/// report UP once that leader has lost its quorum. RF=4 over four nodes and
/// four partitions: every group on two of the nodes stops, leaving partition
/// 0's leader and one follower connected (2 of 4 voters, no majority, so no
/// partition can commit or re-elect). The surviving
/// follower is UP while the leader confirms its quorum over the peer probe,
/// and DOWN once it cannot.
#[tokio::test]
async fn follower_status_is_down_when_its_leader_loses_quorum() {
    use crate::raft::RaftPartition;
    const N: u32 = 4;
    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for _ in 0..N {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind node");
        peers.push(crate::test_peer_url::peer_url(
            l.local_addr().expect("addr").port(),
        ));
        listeners.push(l);
    }
    let nodes: Vec<_> = (0..N)
        .map(|node_id| {
            let topology = cluster::Topology {
                node_id,
                peers: peers.clone(),
                num_partitions: u64::from(N),
                replication_factor: N,
            };
            let journals: Vec<Journal> = topology
                .local_partitions()
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect();
            build_server_in_memory(journals, topology)
        })
        .collect();
    for (server, listener) in nodes.iter().cloned().zip(listeners) {
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    futures_util::future::join_all(nodes.iter().map(|n| n.raft_bootstrap())).await;

    let metrics = |node: &ServerImpl| {
        node.raft_registry()
            .get(0u64)
            .map(|part: Arc<RaftPartition>| part.raft.metrics().borrow().clone())
    };
    // Every node agrees on one leader.
    let mut leader = None;
    for _ in 0..500 {
        let seen: Vec<_> = nodes
            .iter()
            .map(|n| metrics(n).and_then(|m| m.current_leader))
            .collect();
        if let Some(Some(l)) = seen.first()
            && seen.iter().all(|s| *s == Some(*l))
        {
            leader = Some(*l);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let leader = leader.expect("one agreed leader") as usize;
    let others: Vec<usize> = (0..N as usize).filter(|&i| i != leader).collect();
    let follower = others[0];
    let up = Ok(apis::cluster::GetStatusResponse::Status204_TheDefaultPhysicalTenantIsUPAndHasAtLeastOnePartitionWithAHealthyLeader);
    let down = Ok(apis::cluster::GetStatusResponse::Status503_TheDefaultPhysicalTenantIsDOWNAndDoesNotHaveAnyPartitionWithAHealthyLeader);
    let mut healthy = false;
    for _ in 0..100 {
        if nodes[follower].get_status_impl().await == up {
            healthy = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(healthy, "a follower of a quorum-backed leader is UP");

    // Lose quorum while the leader and `follower` stay connected.
    for &i in &others[1..] {
        for p in 0..u64::from(N) {
            if let Some(part) = nodes[i].raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    assert_eq!(
        metrics(&nodes[follower]).and_then(|m| m.current_leader),
        Some(leader as u64),
        "the surviving follower still hears its leader"
    );
    assert_eq!(
        nodes[follower].get_status_impl().await,
        down,
        "a follower of a quorum-less leader cannot commit: DOWN"
    );
    assert_eq!(
        metrics(&nodes[follower]).and_then(|m| m.current_leader),
        Some(leader as u64),
        "the leader stayed known throughout the check"
    );

    for node in &nodes {
        for p in 0..u64::from(N) {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #2925 review: a shut-down (or failed) Raft core keeps its last
/// `current_leader`, so `getStatus` must not count it as led.
#[test]
fn live_current_leader_ignores_shut_down_and_failed_cores() {
    use openraft::{BasicNode, RaftMetrics, ServerState};
    let mut m = RaftMetrics::<u64, BasicNode>::new_initial(1);
    m.current_leader = Some(1);
    m.state = ServerState::Leader;
    assert_eq!(crate::live_current_leader(&m), Some(1));
    let mut shut = m.clone();
    shut.state = ServerState::Shutdown;
    assert_eq!(crate::live_current_leader(&shut), None);
    let mut failed = m.clone();
    failed.running_state = Err(openraft::error::Fatal::Stopped);
    assert_eq!(crate::live_current_leader(&failed), None);
}

/// #2925 review (Camunda `StatusController` parity): status is UP as soon
/// as one probe confirms; a probe that never answers (a partial outage) must
/// not hold the response until it times out.
#[tokio::test]
async fn status_probe_race_returns_at_first_confirmation() {
    use futures_util::FutureExt;
    let hang = std::future::pending::<(usize, bool)>().boxed();
    let unconfirmed = std::future::ready((0, false)).boxed();
    let confirmed = std::future::ready((2, true)).boxed();
    let got = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        crate::first_confirmed_probe([unconfirmed, hang, confirmed]),
    )
    .await;
    assert_eq!(got, Ok(Some(2)), "UP without waiting on the hung probe");
    let none = crate::first_confirmed_probe([
        std::future::ready((0, false)).boxed(),
        std::future::ready((1, false)).boxed(),
    ])
    .await;
    assert_eq!(none, None, "no confirmed probe: not UP");
}

/// #2863: `getStatus` and `getLicense` were 501 stubs, which kept the Camunda
/// connectors runtime's actuator health DOWN.
#[tokio::test]
async fn status_is_up_and_license_reports_unlicensed() {
    let server = ServerImpl::default();
    assert_eq!(
        server.get_status_impl().await,
        Ok(apis::cluster::GetStatusResponse::Status204_TheDefaultPhysicalTenantIsUPAndHasAtLeastOnePartitionWithAHealthyLeader)
    );
    let apis::license::GetLicenseResponse::Status200_ObtainsTheCurrentStatusOfTheCamundaLicense(
        license,
    ) = server.get_license_impl().await.expect("license returns")
    else {
        panic!("expected a 200 license");
    };
    assert!(!license.valid_license);
    assert_eq!(license.license_type, "unknown");
    assert!(!license.is_commercial);
    assert_eq!(license.expires_at, types::Nullable::Null);
}

/// #2619: a FALCON `awaitCompletion` create carrying REST-only fields waits on
/// THIS node's read store, so its REST-path create must never be forwarded.
/// `CreatePlacement::Local` keeps every create on a locally-owned partition,
/// while `Cluster` placement (non-vacuity) round-robins onto the peer.
#[tokio::test]
async fn local_placed_rest_create_never_forwards_to_a_peer() {
    use apis::process_instance::CreateProcessInstanceResponse as R;
    let node1 = clustered_node(1);
    node1
        .install_replicated_deployment(demo_deployment_events().await, None)
        .await
        .expect("deployment install");
    let node1_url = serve_node(&node1).await;
    let topology = cluster::Topology {
        node_id: 0,
        peers: vec!["http://unused".into(), node1_url],
        num_partitions: 4,
        replication_factor: 1,
    };
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let node0 = build_server_in_memory(journals, topology);
    node0
        .install_replicated_deployment(demo_deployment_events().await, None)
        .await
        .expect("deployment install");
    let body = models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
        models::ProcessInstanceCreationInstructionById::new("demo".to_string()),
    );
    for _ in 0..8 {
        let resp = node0
            .create_process_instance_impl_placed(&body, crate::CreatePlacement::Local, "rest")
            .await
            .expect("create returns a response");
        let R::Status200_TheProcessInstanceWasCreated(created) = resp else {
            panic!("a local-placed create must succeed locally: {resp:?}");
        };
        let key: u64 = created.process_instance_key.0.parse().expect("numeric key");
        let p = nanobpmn_engine_core::partition_of(key);
        assert!(
            p == 0 || p == 2,
            "local placement must stay on node 0's partitions (0 or 2), got {p}"
        );
    }
    // Non-vacuity: cluster placement does place creates on the peer.
    let mut forwarded = false;
    for _ in 0..8 {
        let resp = node0
            .create_process_instance_impl_placed(&body, crate::CreatePlacement::Cluster, "rest")
            .await
            .expect("create returns a response");
        let R::Status200_TheProcessInstanceWasCreated(created) = resp else {
            panic!("a cluster-placed create must succeed: {resp:?}");
        };
        let key: u64 = created.process_instance_key.0.parse().expect("numeric key");
        let p = nanobpmn_engine_core::partition_of(key);
        forwarded |= p == 1 || p == 3;
    }
    assert!(
        forwarded,
        "cluster placement must try to forward to the peer"
    );
}

/// #2804 review: on a non-Raft multi-partition server the log reconcile
/// never runs, so the bootstrap's no-op `Initialize` retry must itself
/// re-distribute partition 0's identity — a partition that missed the
/// original fan-out (an ambiguous 500) must not stay uninitialized.
#[tokio::test]
async fn identity_bootstrap_repair_redistributes_without_raft() {
    let j0 = Journal::in_memory_partition(0);
    let server = build_server_in_memory(
        vec![j0, Journal::in_memory_partition(1)],
        cluster::Topology::single(2),
    );
    assert!(!server.deploys_through_raft());
    // Partition 0 alone commits (the original fan-out was lost).
    server
        .engine_handle_for(0)
        .expect("hosted")
        .with(|j| {
            j.apply_synced(Command::Identity {
                command: nanobpmn_engine_core::identity::IdentityCommand::Initialize(
                    Default::default(),
                ),
                local_users_enabled: false,
                stamp_revisions: false,
            })
            .map(|_| ())
        })
        .await
        .expect("partition 0 initializes");
    let unused = |p: u64| {
        let handle = server.engine_handle_for(p).expect("hosted");
        async move {
            handle
                .with(|j| Ok::<_, ()>(j.engine().state().identity.is_unused()))
                .await
                .expect("read")
        }
    };
    assert!(!unused(0).await);
    assert!(unused(1).await, "partition 1 missed the distribution");
    // The no-op retry the bootstrap takes after an ambiguous refusal.
    let retry = server
        .apply_identity_command(nanobpmn_engine_core::identity::IdentityCommand::Initialize(
            Default::default(),
        ))
        .await
        .expect("no-op retry");
    assert_eq!(
        identity_init::bootstrap_step(Ok(retry.len())),
        identity_init::BootstrapStep::RepairThenDone
    );
    server
        .repair_identity_distribution()
        .await
        .expect("repair establishes distribution");
    assert!(!unused(1).await, "the repair reached partition 1");
}

/// #2804 adversarial review: the non-Raft repair must fail closed when a
/// local partition refuses the redistributed identity (a fenced journal),
/// rather than reporting success with that partition still uninitialized.
#[tokio::test]
async fn identity_bootstrap_repair_fails_closed_on_a_fenced_partition() {
    let server = build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        cluster::Topology::single(2),
    );
    assert!(!server.deploys_through_raft());
    server
        .engine_handle_for(0)
        .expect("hosted")
        .with(|j| {
            j.apply_synced(Command::Identity {
                command: nanobpmn_engine_core::identity::IdentityCommand::Initialize(
                    Default::default(),
                ),
                local_users_enabled: false,
                stamp_revisions: false,
            })
            .map(|_| ())
        })
        .await
        .expect("partition 0 initializes");
    server
        .engine_handle_for(1)
        .expect("hosted")
        .with(|j| {
            j.abort_raft_entry();
            Ok::<_, ()>(())
        })
        .await
        .expect("fence partition 1");
    let err = server
        .repair_identity_distribution()
        .await
        .expect_err("a fenced partition must fail the repair");
    assert!(err.contains("partition 1"), "{err}");
}

/// #2804 review: if partition 0's writer died, its identity state may be
/// non-durable; the repair must not distribute it (nor report success).
#[tokio::test]
async fn identity_bootstrap_repair_refuses_non_durable_seed() {
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-2804-repair-durable-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let topology = cluster::Topology::single(2);
    let owned = topology.local_partitions();
    let varstore = Arc::new(varstore::VarStore::open(None).unwrap());
    let (writer, recovery) =
        SharedWriter::open_segmented(&dir, &owned, 2, Some(&varstore)).unwrap();
    let mut engines: std::collections::HashMap<u64, nanobpmn_engine_core::Engine> =
        recovery.engines.into_iter().collect();
    let journals: Vec<Journal> = owned
        .iter()
        .map(|&p| {
            let engine = engines
                .remove(&p)
                .unwrap_or_else(|| nanobpmn_engine_core::Engine::with_partition(p));
            Journal::from_engine_shared(p, engine, true, &writer)
        })
        .collect();
    let server = build_server_in_memory(journals, topology);
    assert!(!server.deploys_through_raft());
    let p0 = server.engine_handle_for(0).expect("hosted");
    p0.with(|j| j.kill_writer()).await;
    let _ = p0
        .with(|j| {
            j.apply_synced(Command::Identity {
                command: nanobpmn_engine_core::identity::IdentityCommand::Initialize(
                    Default::default(),
                ),
                local_users_enabled: false,
                stamp_revisions: false,
            })
            .map(|_| ())
        })
        .await;
    let err = server
        .repair_identity_distribution()
        .await
        .expect_err("a non-durable seed must fail the repair");
    assert!(err.contains("not durable"), "{err}");
    let p1_unused = server
        .engine_handle_for(1)
        .expect("hosted")
        .with(|j| Ok::<_, ()>(j.engine().state().identity.is_unused()))
        .await
        .expect("read");
    assert!(p1_unused, "non-durable identity must not reach partition 1");
    let _ = std::fs::remove_dir_all(&dir);
}
