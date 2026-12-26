//! `Command::InstallDeployment` (#2284): deployments reach partitions other
//! than 0 through each partition's own replicated log. The command's outcome
//! must depend on the command alone (never on replica-local state), apply late
//! older records in log order without regressing newer ones, and never reject
//! (save a staged batch that would outgrow one atomic journal frame, #2387).
use super::*;

fn deployed_key(events: &[Event]) -> Key {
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
}

/// A second version of `linear_with_task`'s `order` process.
fn order_v2() -> ProcessDefinition {
    ProcessBuilder::new("order")
        .start_event("start")
        .service_task("charge", "payment-v2")
        .end_event("end")
        .connect("start", "charge")
        .connect("charge", "end")
        .build()
        .unwrap()
}

fn install(engine: &mut Engine, events: &[Event]) -> Vec<Event> {
    engine
        .apply_command(Command::InstallDeployment {
            stage: Default::default(),
            events: events.to_vec(),
            fragment: None,
        })
        .expect("an install is never rejected")
}

#[test]
fn install_emits_every_deployment_record_and_drops_the_rest() {
    let mut p0 = Engine::new();
    let deployed = p0
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    // A non-deployment record riding along is not installed.
    let mut carried = deployed.clone();
    carried.push(Event::ProcessInstanceCompleted {
        instance_key: crate::compose_key(0, 99),
    });
    let mut p1 = Engine::with_partition(1);
    let emitted = install(&mut p1, &carried);
    let expected: Vec<Event> = deployed
        .iter()
        .filter(|e| e.is_deployment())
        .cloned()
        .collect();
    assert_eq!(emitted, expected);
    // The definition is now creatable on partition 1, minting a partition-1 key.
    let created = p1.apply_command(Command::create_instance("order")).unwrap();
    let instance = created.iter().find_map(|e| e.instance_key()).unwrap();
    assert_eq!(crate::partition_of(instance), 1);
}

#[test]
fn install_outcome_does_not_depend_on_what_the_replica_already_holds() {
    let mut p0 = Engine::new();
    let deployed = p0
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    // One replica already holds the definition (e.g. an out-of-log copy from
    // before the upgrade boundary); the other does not. Both journal the same
    // records, so their chain digests agree.
    let mut holding = Engine::with_partition(1);
    holding.install_deployment(&deployed);
    let mut empty = Engine::with_partition(1);
    assert_eq!(
        install(&mut holding, &deployed),
        install(&mut empty, &deployed)
    );
    // Re-installing is idempotent for state and still emits the same records.
    let again = install(&mut empty, &deployed);
    assert_eq!(again, install(&mut holding, &deployed));
    assert_eq!(
        empty.state().process_versions.len(),
        holding.state().process_versions.len()
    );
}

#[test]
fn a_late_older_deployment_installs_without_regressing_the_latest() {
    let mut p0 = Engine::new();
    let v1 = p0
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let v2 = p0
        .apply_command(Command::DeployProcess(order_v2()))
        .unwrap();
    let (k1, k2) = (deployed_key(&v1), deployed_key(&v2));

    // The partition's log delivers v2 first, then the late v1.
    let mut p1 = Engine::with_partition(1);
    install(&mut p1, &v2);
    install(&mut p1, &v1);

    // The latest stays v2 …
    let latest = p1.apply_command(Command::create_instance("order")).unwrap();
    assert!(latest.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == k2
    )));
    // … and the late v1 is still creatable by its key.
    let mut by_key = Command::create_instance("order");
    if let Command::CreateInstance {
        process_definition_key,
        ..
    } = &mut by_key
    {
        *process_definition_key = Some(k1);
    }
    let older = p1.apply_command(by_key).unwrap();
    assert!(older.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCreated { process_definition_key, .. } if *process_definition_key == k1
    )));
}

#[test]
fn a_late_older_suspension_change_never_overrides_a_newer_one() {
    let mut p0 = Engine::new();
    let deployed = p0
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let key = deployed_key(&deployed);
    let suspend = p0
        .apply_command(Command::SetProcessDefinitionSuspension {
            process_definition_key: key,
            suspended: true,
        })
        .unwrap();
    let resume = p0
        .apply_command(Command::SetProcessDefinitionSuspension {
            process_definition_key: key,
            suspended: false,
        })
        .unwrap();

    // In order: suspended, then resumed.
    let mut ordered = Engine::with_partition(1);
    install(&mut ordered, &deployed);
    install(&mut ordered, &suspend);
    assert!(matches!(
        ordered.apply_command(Command::create_instance("order")),
        Err(EngineError::ProcessDefinitionSuspended { .. })
    ));
    install(&mut ordered, &resume);
    assert!(ordered
        .apply_command(Command::create_instance("order"))
        .is_ok());

    // Out of order: the late, older suspension does not re-suspend.
    let mut late = Engine::with_partition(1);
    install(&mut late, &deployed);
    install(&mut late, &resume);
    install(&mut late, &suspend);
    assert!(late
        .apply_command(Command::create_instance("order"))
        .is_ok());
}

#[test]
fn an_installed_decision_evaluates_on_the_receiving_partition() {
    let mut p0 = Engine::new();
    let deployed = p0
        .apply_command(Command::DeployDecisionRequirements(vec![greeting_dmn()]))
        .unwrap();
    let mut p1 = Engine::with_partition(1);
    install(&mut p1, &deployed);
    let mut vars = BTreeMap::new();
    vars.insert("lang".to_string(), Value::Str("de".into()));
    let evaluated = p1
        .apply_command(Command::EvaluateDecision {
            decision: crate::command::DecisionReference::Id("greeting".to_string()),
            variables: vars,
        })
        .unwrap();
    assert!(evaluated
        .iter()
        .any(|e| matches!(e, Event::DecisionEvaluated { failure: None, .. })));
}

#[test]
fn an_empty_or_foreign_install_is_accepted_and_emits_nothing() {
    let mut p1 = Engine::with_partition(1);
    assert!(install(&mut p1, &[]).is_empty());
    let foreign = [Event::ProcessInstanceCompleted {
        instance_key: crate::compose_key(0, 7),
    }];
    assert!(install(&mut p1, &foreign).is_empty());
}

// ---- Staged publication of an over-limit install unit (#2387) -------------

fn staged(engine: &mut Engine, events: &[Event], stage: crate::InstallStage) -> Vec<Event> {
    engine
        .apply_command(Command::InstallDeployment {
            events: events.to_vec(),
            stage,
            fragment: None,
        })
        .expect("an install is never rejected")
}

fn caller() -> ProcessDefinition {
    ProcessBuilder::new("caller")
        .start_event("start")
        .call_activity("call", "callee")
        .end_event("end")
        .connect("start", "call")
        .connect("call", "end")
        .build()
        .unwrap()
}

fn callee() -> ProcessDefinition {
    ProcessBuilder::new("callee")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .unwrap()
}

/// The interleaved unit of the #2364 review, cut between the caller and its
/// callee: the caller (deployed FIRST, so its key — and its seed position —
/// precedes the callee's) lands in batch 1, the callee in batch 2.
fn caller_then_callee() -> (Vec<Event>, Vec<Event>) {
    let mut p0 = Engine::new();
    let first: Vec<Event> = p0
        .apply_command(Command::DeployProcess(caller()))
        .unwrap()
        .into_iter()
        .filter(Event::is_deployment)
        .collect();
    let second: Vec<Event> = p0
        .apply_command(Command::DeployProcess(callee()))
        .unwrap()
        .into_iter()
        .filter(Event::is_deployment)
        .collect();
    (first, second)
}

/// Regression (#2387): a create landing BETWEEN two batches of a staged unit
/// sees none of it, and after the commit batch the caller resolves its callee.
/// Published batch by batch (the pre-#2387 cut), the same create would start
/// the caller and fail its call activity on the not-yet-installed callee.
#[test]
fn a_create_between_staged_batches_never_observes_a_partial_unit() {
    let (batch1, batch2) = caller_then_callee();

    // The hazard being removed: published per batch, the caller is creatable
    // while its callee is absent.
    let mut unstaged = Engine::with_partition(1);
    install(&mut unstaged, &batch1);
    let early = unstaged.apply_command(Command::create_instance("caller"));
    let clean = early.as_ref().is_ok_and(|events| {
        !events
            .iter()
            .any(|e| matches!(e, Event::IncidentRaised { .. }))
    });
    assert!(
        !clean,
        "pre-#2387 cut: the caller fails on its missing callee: {early:?}"
    );

    // Staged: the first batch is journaled but invisible.
    let mut p1 = Engine::with_partition(1);
    let begun = staged(&mut p1, &batch1, crate::InstallStage::Begin { unit: 1 });
    assert!(matches!(
        begun.as_slice(),
        [Event::DeploymentInstallStaged { .. }]
    ));
    assert!(
        p1.apply_command(Command::create_instance("caller"))
            .is_err(),
        "a create between batches must not see the staged caller"
    );
    assert!(p1.state().process_versions.is_empty());

    // The commit batch publishes the whole unit, in seed order.
    let committed = staged(
        &mut p1,
        &batch2,
        crate::InstallStage::Commit { unit: 1, seq: 1 },
    );
    let mut expected = vec![Event::DeploymentInstallStagingCleared {}];
    expected.extend(batch1.iter().cloned());
    expected.extend(batch2.iter().cloned());
    assert_eq!(committed, expected);
    assert!(p1.state().staged_deployment_install.is_empty());
    let created = p1
        .apply_command(Command::create_instance("caller"))
        .unwrap();
    assert!(
        !created
            .iter()
            .any(|e| matches!(e, Event::IncidentRaised { .. })),
        "after the commit the caller resolves its callee: {created:?}"
    );
}

/// A unit whose proposer stopped mid-way leaves staged records behind; the
/// next unit's `Begin` discards them, so they are never published as a
/// partial unit, and a plain `Publish` never touches the buffer.
#[test]
fn begin_discards_a_stale_partial_unit_and_publish_leaves_the_buffer_alone() {
    let (batch1, batch2) = caller_then_callee();
    let mut p1 = Engine::with_partition(1);
    staged(&mut p1, &batch1, crate::InstallStage::Begin { unit: 1 });
    // An unrelated single-batch install neither publishes nor clears it.
    let plain = install(&mut p1, &batch2);
    assert!(!plain
        .iter()
        .any(|e| matches!(e, Event::DeploymentInstallStagingCleared {})));
    assert_eq!(
        p1.state().staged_deployment_install,
        batch1.iter().cloned().collect()
    );
    // A new unit begins: the stale caller is discarded, never published.
    let begun = staged(&mut p1, &batch2, crate::InstallStage::Begin { unit: 2 });
    assert!(matches!(
        begun.as_slice(),
        [
            Event::DeploymentInstallStagingCleared {},
            Event::DeploymentInstallStaged { .. }
        ]
    ));
    assert_eq!(
        p1.state().staged_deployment_install,
        batch2.iter().cloned().collect()
    );
    assert!(p1
        .apply_command(Command::create_instance("caller"))
        .is_err());
}

/// The staging buffer is log-derived: replaying the journal rebuilds it, so
/// every replica (and a replay-migrated node) publishes the same unit.
#[test]
fn the_staging_buffer_is_rebuilt_by_replay() {
    let (batch1, batch2) = caller_then_callee();
    let mut p1 = Engine::with_partition(1);
    let mut journal = staged(&mut p1, &batch1, crate::InstallStage::Begin { unit: 1 });
    journal.extend(staged(
        &mut p1,
        &[],
        crate::InstallStage::Continue { unit: 1, seq: 1 },
    ));
    let replayed = Engine::replay_partition(1, journal.clone());
    assert_eq!(
        replayed.state().staged_deployment_install,
        p1.state().staged_deployment_install
    );
    journal.extend(staged(
        &mut p1,
        &batch2,
        crate::InstallStage::Commit { unit: 1, seq: 2 },
    ));
    let replayed = Engine::replay_partition(1, journal);
    assert!(replayed.state().staged_deployment_install.is_empty());
    assert_eq!(
        replayed.state().process_versions.len(),
        p1.state().process_versions.len()
    );
}

/// Two staged runs interleaved on one partition log (a stale reconciler pass
/// on an old partition-0 leader, or a timed-out proposal committing late):
/// Begin(A), Begin(B), Continue(A), Commit(B) publishes B whole and NONE of
/// A, and A's late Commit publishes nothing — a unit is published whole or
/// not at all (#2387).
#[test]
fn an_interleaved_foreign_unit_neither_stages_nor_publishes() {
    let (batch1, batch2) = caller_then_callee();
    let (a, b) = (11, 22);
    let mut p1 = Engine::with_partition(1);
    let mut journal = staged(&mut p1, &batch1, crate::InstallStage::Begin { unit: a });
    journal.extend(staged(
        &mut p1,
        &batch2,
        crate::InstallStage::Begin { unit: b },
    ));
    let stale = staged(
        &mut p1,
        &batch1,
        crate::InstallStage::Continue { unit: a, seq: 1 },
    );
    assert!(
        stale.is_empty(),
        "a foreign Continue stages nothing: {stale:?}"
    );
    assert_eq!(
        p1.state().staged_deployment_install,
        batch2.iter().cloned().collect()
    );
    journal.extend(staged(
        &mut p1,
        &[],
        crate::InstallStage::Commit { unit: b, seq: 1 },
    ));
    assert!(p1.state().staged_deployment_install.is_empty());
    assert!(
        p1.apply_command(Command::create_instance("caller"))
            .is_err(),
        "none of unit A is published"
    );
    // A's late Commit (carrying A's tail) publishes nothing at all.
    let late = staged(
        &mut p1,
        &batch1,
        crate::InstallStage::Commit { unit: a, seq: 1 },
    );
    assert!(
        late.is_empty(),
        "a foreign Commit publishes nothing: {late:?}"
    );
    assert!(p1
        .apply_command(Command::create_instance("caller"))
        .is_err());
    // The buffer's unit is log-derived too.
    let replayed = Engine::replay_partition(1, journal);
    assert_eq!(replayed.state().staged_deployment_install_unit, 0);
}

/// A timed-out `Begin` that commits after its retry and a `Continue`
/// (Begin(A, caller), Continue(A, callee), delayed Begin(A, caller),
/// Commit(A, tail)) must not clear the staged callee: the delayed `Begin`
/// is ignored and the `Commit` publishes the whole unit (#2387). A
/// duplicated `Continue` likewise stages nothing twice.
#[test]
fn a_delayed_duplicate_begin_or_continue_never_publishes_a_partial_unit() {
    let (batch1, batch2) = caller_then_callee();
    let mut p1 = Engine::with_partition(1);
    let mut journal = staged(&mut p1, &batch1, crate::InstallStage::Begin { unit: 9 });
    journal.extend(staged(
        &mut p1,
        &batch2,
        crate::InstallStage::Continue { unit: 9, seq: 1 },
    ));
    let delayed = staged(&mut p1, &batch1, crate::InstallStage::Begin { unit: 9 });
    assert!(
        delayed.is_empty(),
        "a delayed Begin is ignored: {delayed:?}"
    );
    let dup = staged(
        &mut p1,
        &batch2,
        crate::InstallStage::Continue { unit: 9, seq: 1 },
    );
    assert!(dup.is_empty(), "a duplicate Continue is ignored: {dup:?}");
    let committed = staged(
        &mut p1,
        &[],
        crate::InstallStage::Commit { unit: 9, seq: 2 },
    );
    let mut expected = vec![Event::DeploymentInstallStagingCleared {}];
    expected.extend(batch1.iter().cloned());
    expected.extend(batch2.iter().cloned());
    assert_eq!(committed, expected);
    journal.extend(committed);
    let created = p1
        .apply_command(Command::create_instance("caller"))
        .unwrap();
    assert!(
        !created
            .iter()
            .any(|e| matches!(e, Event::IncidentRaised { .. })),
        "the whole unit is published: {created:?}"
    );
    let replayed = Engine::replay_partition(1, journal);
    assert_eq!(replayed.state().staged_deployment_install_seq, 0);
}

/// Regression (#2387, review of https://github.com/nanobpm/nano-bpm/pull/2410):
/// a staged unit's `Commit` re-emits every staged record into ONE atomic
/// journal frame, so a `Continue` or `Commit` that would grow the unit past
/// `MAX_STAGED_INSTALL_BYTES` is refused with a 400 before emitting
/// anything, and the staged prefix is left untouched (never published).
#[test]
fn a_staged_batch_that_would_outgrow_one_journal_frame_is_refused() {
    use crate::engine::install_stage::MAX_STAGED_INSTALL_BYTES;
    let (batch1, batch2) = caller_then_callee();
    let mut p1 = Engine::with_partition(1);
    staged(&mut p1, &batch1, crate::InstallStage::Begin { unit: 1 });
    let tracked = p1.state().staged_deployment_install_bytes;
    let expected: u64 = batch1.iter().map(Event::install_record_frame_bytes).sum();
    assert!(tracked > 0);
    assert_eq!(
        tracked, expected,
        "the staged total is the summed footprint"
    );
    // Fill the unit to just under the bound (stands in for gigabytes of
    // previously staged records).
    p1.state.staged_deployment_install_bytes = MAX_STAGED_INSTALL_BYTES - 1;
    for stage in [
        crate::InstallStage::Continue { unit: 1, seq: 1 },
        crate::InstallStage::Commit { unit: 1, seq: 1 },
    ] {
        let err = p1
            .apply_command(Command::InstallDeployment {
                events: batch2.clone(),
                stage,
                fragment: None,
            })
            .unwrap_err();
        assert!(
            matches!(err, EngineError::StagedInstallTooLarge { staged_bytes, .. }
                if staged_bytes == MAX_STAGED_INSTALL_BYTES - 1),
            "{err:?}"
        );
        assert_eq!(err.problem().status, 400, "refused as a client error");
        assert_eq!(
            p1.state().staged_deployment_install,
            batch1.iter().cloned().collect()
        );
        assert!(p1.state().process_versions.is_empty(), "nothing published");
    }
    // A fresh `Begin` of another unit is measured from zero, so it fits.
    p1.state.staged_deployment_install_bytes = MAX_STAGED_INSTALL_BYTES - 1;
    staged(&mut p1, &batch2, crate::InstallStage::Begin { unit: 2 });
    let expected: u64 = batch2.iter().map(Event::install_record_frame_bytes).sum();
    assert_eq!(p1.state().staged_deployment_install_bytes, expected);
}

/// The tracked staged total (#2387) is log-derived: replay rebuilds it, and
/// the clear that precedes a commit resets it.
#[test]
fn the_staged_byte_total_is_rebuilt_by_replay_and_reset_by_commit() {
    let (batch1, batch2) = caller_then_callee();
    let mut p1 = Engine::with_partition(1);
    let mut journal = staged(&mut p1, &batch1, crate::InstallStage::Begin { unit: 1 });
    journal.extend(staged(
        &mut p1,
        &batch2,
        crate::InstallStage::Continue { unit: 1, seq: 1 },
    ));
    let replayed = Engine::replay_partition(1, journal.clone());
    assert!(p1.state().staged_deployment_install_bytes > 0);
    assert_eq!(
        replayed.state().staged_deployment_install_bytes,
        p1.state().staged_deployment_install_bytes
    );
    journal.extend(staged(
        &mut p1,
        &[],
        crate::InstallStage::Commit { unit: 1, seq: 2 },
    ));
    assert_eq!(p1.state().staged_deployment_install_bytes, 0);
    let replayed = Engine::replay_partition(1, journal);
    assert_eq!(replayed.state().staged_deployment_install_bytes, 0);
}

/// #2387 adversarial review: "ever staged" is sticky and snapshot-persisted,
/// so the `staged-deployment-install-v1` requirement survives a drained buffer
/// and a restart (snapshot -> serde round trip -> recovery).
#[cfg(feature = "serde")]
#[test]
fn staged_install_ever_used_survives_drain_and_snapshot() {
    let mut engine = Engine::new();
    assert!(!engine.deployment_install_staging_ever_used());
    engine.apply_replayed_events([
        Event::DeploymentInstallStaged {
            records: Vec::new(),
            unit: 7,
            seq: 0,
            marked: false,
        },
        Event::DeploymentInstallStagingCleared {},
    ]);
    assert!(!engine.deployment_install_staging_pending());
    assert!(engine.deployment_install_staging_ever_used());
    let json = serde_json::to_string(&engine.snapshot()).expect("serialize");
    let recovered = Engine::from_snapshot(serde_json::from_str(&json).expect("deserialize"));
    assert!(recovered.deployment_install_staging_ever_used());
}

/// #2387 human decision: the deployment partition latches staging through a
/// replicated, one-way `DeploymentInstallStagingActivated` record, so a
/// partition-0 replica that hosts no target partition (and so never applies
/// `DeploymentInstallStaged`) still recovers the requirement by replay.
#[test]
fn activate_deployment_install_staging_latches_once_and_replays() {
    let mut engine = Engine::new();
    assert!(!engine.deployment_install_staging_ever_used());
    let first = engine
        .apply_command(Command::ActivateDeploymentInstallStaging {})
        .expect("activate");
    assert_eq!(
        first,
        vec![Event::DeploymentInstallStagingActivated { partition: 0 }]
    );
    assert!(engine.deployment_install_staging_ever_used());
    let again = engine
        .apply_command(Command::ActivateDeploymentInstallStaging {})
        .expect("idempotent");
    assert!(again.is_empty(), "one-way latch: {again:?}");
    let replayed = Engine::replay_partition(0, first);
    assert!(replayed.deployment_install_staging_ever_used());
}

/// #2423: a marker-published unit's `Commit` journals ONE fixed-size
/// `DeploymentInstallCommitted` (not the whole unit), publishes exactly what
/// the legacy re-emitting `Commit` publishes, and replay rebuilds the same
/// state from the marker.
#[test]
fn a_marked_commit_publishes_the_staged_unit_through_a_small_marker() {
    let (batch1, batch2) = caller_then_callee();
    // Legacy baseline: the re-emitting commit.
    let mut legacy = Engine::with_partition(1);
    staged(&mut legacy, &batch1, crate::InstallStage::Begin { unit: 1 });
    staged(
        &mut legacy,
        &batch2,
        crate::InstallStage::Commit { unit: 1, seq: 1 },
    );

    let mut p1 = Engine::with_partition(1);
    let mut journal = staged(
        &mut p1,
        &batch1,
        crate::InstallStage::MarkedBegin { unit: 1 },
    );
    assert!(matches!(
        journal.as_slice(),
        [Event::DeploymentInstallStaged { marked: true, .. }]
    ));
    assert!(p1.state().staged_deployment_install_marked);
    assert!(p1
        .apply_command(Command::create_instance("caller"))
        .is_err());
    let committed = staged(
        &mut p1,
        &batch2,
        crate::InstallStage::MarkedCommit { unit: 1, seq: 1 },
    );
    let mut expected = vec![Event::DeploymentInstallCommitted { unit: 1, seq: 1 }];
    expected.extend(batch2.iter().cloned());
    assert_eq!(committed, expected, "no staged record is re-emitted");
    journal.extend(committed);
    assert!(p1.state().staged_deployment_install.is_empty());
    assert!(!p1.state().staged_deployment_install_marked);
    assert_eq!(p1.state().process_versions, legacy.state().process_versions);
    assert_eq!(p1.state().processes, legacy.state().processes);
    let created = p1
        .apply_command(Command::create_instance("caller"))
        .unwrap();
    assert!(
        !created
            .iter()
            .any(|e| matches!(e, Event::IncidentRaised { .. })),
        "after the marker the caller resolves its callee: {created:?}"
    );
    // Replay of the journal (staged frames + marker) rebuilds the same state.
    let replayed = Engine::replay_partition(1, journal);
    assert_eq!(
        replayed.state().process_versions,
        legacy.state().process_versions
    );
    assert!(replayed.state().staged_deployment_install.is_empty());
    assert_eq!(replayed.state().staged_deployment_install_bytes, 0);
}

/// #2423: the publication modes never mix inside one unit: a legacy
/// `Commit` cannot publish a marked unit, nor a marked one a legacy unit.
#[test]
fn a_commit_of_the_other_publication_mode_publishes_nothing() {
    let (batch1, batch2) = caller_then_callee();
    let mut p1 = Engine::with_partition(1);
    staged(
        &mut p1,
        &batch1,
        crate::InstallStage::MarkedBegin { unit: 1 },
    );
    let none = staged(
        &mut p1,
        &batch2,
        crate::InstallStage::Commit { unit: 1, seq: 1 },
    );
    assert!(none.is_empty(), "{none:?}");
    assert_eq!(
        p1.state().staged_deployment_install,
        batch1.iter().cloned().collect()
    );
    let mut p2 = Engine::with_partition(1);
    staged(&mut p2, &batch1, crate::InstallStage::Begin { unit: 1 });
    let none = staged(
        &mut p2,
        &batch2,
        crate::InstallStage::MarkedCommit { unit: 1, seq: 1 },
    );
    assert!(none.is_empty(), "{none:?}");
    assert!(p2.state().process_versions.is_empty());
}

/// #2423 (lifts the #2387 refusal): a marker-published unit is NOT bounded
/// by one atomic journal frame. A unit whose staged total is already past
/// `MAX_STAGED_INSTALL_BYTES` (standing in for gigabytes of staged records)
/// still accepts a `Continue` and commits, and the commit frame is a few
/// bytes whatever the unit's size.
#[cfg(feature = "serde")]
#[test]
fn a_marked_unit_past_the_legacy_frame_bound_installs() {
    use crate::engine::install_stage::MAX_STAGED_INSTALL_BYTES;
    let (batch1, batch2) = caller_then_callee();
    let mut p1 = Engine::with_partition(1);
    staged(
        &mut p1,
        &batch1,
        crate::InstallStage::MarkedBegin { unit: 1 },
    );
    p1.state.staged_deployment_install_bytes = MAX_STAGED_INSTALL_BYTES - 1;
    let continued = staged(
        &mut p1,
        &batch2,
        crate::InstallStage::MarkedContinue { unit: 1, seq: 1 },
    );
    assert!(matches!(
        continued.as_slice(),
        [Event::DeploymentInstallStaged { marked: true, .. }]
    ));
    assert!(p1.state().staged_deployment_install_bytes > MAX_STAGED_INSTALL_BYTES);
    let committed = staged(
        &mut p1,
        &[],
        crate::InstallStage::MarkedCommit { unit: 1, seq: 2 },
    );
    assert_eq!(
        committed,
        vec![Event::DeploymentInstallCommitted { unit: 1, seq: 2 }]
    );
    let frame: u64 = committed
        .iter()
        .map(|e| serde_json::to_vec(e).map_or(u64::MAX, |v| v.len() as u64))
        .sum();
    assert!(frame < 128, "the commit frame stays small: {frame} bytes");
    assert!(p1.apply_command(Command::create_instance("caller")).is_ok());
}

/// #2423 large-unit install: a marked unit of many batches, each carrying a
/// big definition, whose summed records far exceed any single batch,
/// publishes every record through one marker, and the marker frame does not
/// grow with the unit.
#[cfg(feature = "serde")]
#[test]
fn a_large_marked_unit_installs_with_a_constant_size_commit_frame() {
    let mut p0 = Engine::new();
    let mut records = Vec::new();
    for i in 0..40 {
        let mut b = ProcessBuilder::new(format!("big{i}")).start_event("start");
        let mut prev = "start".to_string();
        for t in 0..25 {
            let id = format!("task_{t}_{}", "x".repeat(200));
            b = b.service_task(&id, "work").connect(&prev, &id);
            prev = id;
        }
        let def = b.end_event("end").connect(&prev, "end").build().unwrap();
        let deployed = p0.apply_command(Command::DeployProcess(def)).unwrap();
        records.extend(deployed.into_iter().filter(Event::is_deployment));
    }
    let total: u64 = records.iter().map(Event::install_record_frame_bytes).sum();
    let mut p1 = Engine::with_partition(1);
    let mut journal = Vec::new();
    let n = records.len() as u64;
    for (i, record) in records.iter().enumerate() {
        let i = i as u64;
        let stage = if i == 0 {
            crate::InstallStage::MarkedBegin { unit: 9 }
        } else {
            crate::InstallStage::MarkedContinue { unit: 9, seq: i }
        };
        journal.extend(staged(&mut p1, std::slice::from_ref(record), stage));
        assert!(
            p1.state().process_versions.is_empty(),
            "invisible until commit"
        );
    }
    let committed = staged(
        &mut p1,
        &[],
        crate::InstallStage::MarkedCommit { unit: 9, seq: n },
    );
    let frame = serde_json::to_vec(&committed).unwrap().len() as u64;
    assert!(
        frame * 1000 < total,
        "commit frame {frame} B is independent of the {total} B unit"
    );
    journal.extend(committed);
    assert_eq!(p1.state().process_versions.len(), 40);
    let replayed = Engine::replay_partition(1, journal);
    assert_eq!(
        replayed.state().process_versions,
        p1.state().process_versions
    );
    for i in 0..40 {
        assert!(p1
            .apply_command(Command::create_instance(format!("big{i}")))
            .is_ok());
    }
}

/// #2423 review: a marked unit must surface as a host feature requirement
/// (a snapshot holding it needs a marker-capable peer) and the requirement is
/// STICKY: a retained Raft snapshot may still hold the unit mid-stage after
/// the live engine committed it, so the latch survives the commit and a
/// snapshot restart. A legacy unit never sets it.
#[cfg(feature = "serde")]
#[test]
fn commit_marker_latch_is_sticky_across_commit_and_restart() {
    let (records, _) = caller_then_callee();
    let mut legacy = Engine::with_partition(1);
    staged(
        &mut legacy,
        &records,
        crate::InstallStage::Begin { unit: 1 },
    );
    assert!(!legacy.deployment_install_commit_marker_ever_used());
    let mut e = Engine::with_partition(1);
    assert!(!e.deployment_install_commit_marker_ever_used());
    let mut journal = staged(
        &mut e,
        &records,
        crate::InstallStage::MarkedBegin { unit: 1 },
    );
    assert!(e.deployment_install_commit_marker_ever_used());
    journal.extend(staged(
        &mut e,
        &[],
        crate::InstallStage::MarkedCommit { unit: 1, seq: 1 },
    ));
    assert!(
        e.deployment_install_commit_marker_ever_used(),
        "sticky past the commit"
    );
    let json = serde_json::to_string(&e.snapshot()).expect("serialize");
    let recovered = Engine::from_snapshot(serde_json::from_str(&json).expect("deserialize"));
    assert!(recovered.deployment_install_commit_marker_ever_used());
    let replayed = Engine::replay_partition(1, journal);
    assert!(replayed.deployment_install_commit_marker_ever_used());
}

#[cfg(feature = "serde")]
fn fragmented(
    engine: &mut Engine,
    bytes: &str,
    last: bool,
    stage: crate::InstallStage,
) -> Vec<Event> {
    engine
        .apply_command(Command::InstallDeployment {
            events: Vec::new(),
            stage,
            fragment: Some(crate::InstallFragment {
                bytes: bytes.to_string(),
                last,
                identity: false,
                model_capabilities: Vec::new(),
                revision: false,
            }),
        })
        .expect("an install is never rejected")
}

/// Cut `record`'s serialized JSON into `parts` slices on char boundaries.
#[cfg(feature = "serde")]
fn slices(record: &Event, parts: usize) -> Vec<String> {
    let json = serde_json::to_string(record).unwrap();
    let chars: Vec<char> = json.chars().collect();
    let size = chars.len().div_ceil(parts);
    chars.chunks(size).map(|c| c.iter().collect()).collect()
}

/// #2420 near-limit regression: a record that fits a `Publish` batch but not
/// the wider staged envelope is staged as fragments across consecutive
/// marker-published batches. Nothing is visible until the unit commits; the
/// commit publishes exactly what an unfragmented unit publishes, and replay
/// of the journal (fragment frames + marker) rebuilds the same state.
#[cfg(feature = "serde")]
#[test]
fn a_fragmented_record_stages_and_publishes_whole_with_its_unit() {
    let (batch1, batch2) = caller_then_callee();
    let mut whole = Engine::with_partition(1);
    staged(
        &mut whole,
        &batch1,
        crate::InstallStage::MarkedBegin { unit: 1 },
    );
    staged(
        &mut whole,
        &batch2,
        crate::InstallStage::MarkedCommit { unit: 1, seq: 1 },
    );

    // The callee's records: each one cut into three fragments.
    let mut p1 = Engine::with_partition(1);
    let mut journal = staged(
        &mut p1,
        &batch1,
        crate::InstallStage::MarkedBegin { unit: 1 },
    );
    let mut seq = 0u64;
    for record in &batch2 {
        let parts = slices(record, 3);
        let count = parts.len();
        for (i, part) in parts.iter().enumerate() {
            seq += 1;
            let last = i + 1 == count;
            let out = fragmented(
                &mut p1,
                part,
                last,
                crate::InstallStage::MarkedContinue { unit: 1, seq },
            );
            if last {
                assert_eq!(
                    out,
                    vec![Event::DeploymentInstallStaged {
                        records: vec![record.clone()],
                        unit: 1,
                        seq,
                        marked: true,
                    }]
                );
                assert!(p1.state().staged_deployment_install_fragment.is_empty());
            } else {
                assert!(matches!(
                    out.as_slice(),
                    [Event::DeploymentInstallFragmentStaged { .. }]
                ));
                // A half-staged record is invisible, and blocks the commit.
                assert!(p1
                    .apply_command(Command::create_instance("callee"))
                    .is_err());
            }
            journal.extend(out);
        }
    }
    let committed = staged(
        &mut p1,
        &[],
        crate::InstallStage::MarkedCommit {
            unit: 1,
            seq: seq + 1,
        },
    );
    assert_eq!(
        committed,
        vec![Event::DeploymentInstallCommitted {
            unit: 1,
            seq: seq + 1
        }]
    );
    journal.extend(committed);
    assert_eq!(p1.state().process_versions, whole.state().process_versions);
    assert_eq!(p1.state().processes, whole.state().processes);
    assert!(p1.apply_command(Command::create_instance("caller")).is_ok());
    let replayed = Engine::replay_partition(1, journal);
    assert_eq!(
        replayed.state().process_versions,
        whole.state().process_versions
    );
    assert!(replayed.state().staged_deployment_install.is_empty());
    assert!(replayed
        .state()
        .staged_deployment_install_fragment
        .is_empty());
    // The fragment peer requirement is sticky past the commit (#2420).
    assert!(replayed.deployment_install_fragment_ever_used());
    assert!(!whole.deployment_install_fragment_ever_used());
}

/// #2420: a unit is never published with a partial record. While a record
/// is half-staged, a `Commit` (or a whole-record `Continue`) does nothing; a
/// last fragment that does not reassemble into a deployment record stages
/// nothing (so the commit cannot follow); a fragment outside a
/// marker-published `Begin`/`Continue` does nothing; and a `Begin` of a new
/// unit discards the pending fragment.
#[cfg(feature = "serde")]
#[test]
fn a_half_staged_record_never_publishes() {
    let (batch1, batch2) = caller_then_callee();
    let parts = slices(&batch2[batch2.len() - 1], 2);
    let mut p1 = Engine::with_partition(1);
    staged(
        &mut p1,
        &batch1,
        crate::InstallStage::MarkedBegin { unit: 1 },
    );
    fragmented(
        &mut p1,
        &parts[0],
        false,
        crate::InstallStage::MarkedContinue { unit: 1, seq: 1 },
    );
    let none = staged(
        &mut p1,
        &[],
        crate::InstallStage::MarkedCommit { unit: 1, seq: 2 },
    );
    assert!(none.is_empty(), "commit over a pending fragment: {none:?}");
    let none = staged(
        &mut p1,
        &batch2,
        crate::InstallStage::MarkedContinue { unit: 1, seq: 2 },
    );
    assert!(
        none.is_empty(),
        "whole records over a pending one: {none:?}"
    );
    // A last fragment that does not reassemble is refused.
    let none = fragmented(
        &mut p1,
        "garbage",
        true,
        crate::InstallStage::MarkedContinue { unit: 1, seq: 2 },
    );
    assert!(none.is_empty(), "{none:?}");
    assert_eq!(p1.state().staged_deployment_install_seq, 1);
    // Fragments only ride marker-published Begin/Continue batches.
    for stage in [
        crate::InstallStage::Publish,
        crate::InstallStage::Continue { unit: 1, seq: 2 },
        crate::InstallStage::MarkedCommit { unit: 1, seq: 2 },
    ] {
        let none = fragmented(&mut p1, &parts[1], true, stage);
        assert!(none.is_empty(), "{stage:?}: {none:?}");
    }
    assert!(p1.state().process_versions.is_empty());
    // A new unit's Begin discards the stale pending fragment.
    let began = staged(
        &mut p1,
        &batch1,
        crate::InstallStage::MarkedBegin { unit: 2 },
    );
    assert_eq!(began[0], Event::DeploymentInstallStagingCleared {});
    assert!(p1.state().staged_deployment_install_fragment.is_empty());
}

/// #2701: an `IdentityChanged` record staged in an uncommitted install unit
/// (whole or as a fragment) already sits in the buffer, so in every snapshot:
/// the `identity-v1` requirement must cover it before the unit commits and
/// across a restart (snapshot -> serde round trip -> recovery), even though
/// `identity` itself is still unused.
#[cfg(feature = "serde")]
#[test]
fn staged_identity_latches_identity_ever_used_across_snapshot() {
    use crate::identity::IdentityRecord;
    let whole = Event::DeploymentInstallStaged {
        records: vec![Event::IdentityChanged {
            record: IdentityRecord::Initialized,
            revision: 0,
        }],
        unit: 7,
        seq: 0,
        marked: true,
    };
    let fragment = Event::DeploymentInstallFragmentStaged {
        unit: 7,
        seq: 0,
        bytes: "{\"Ident".into(),
        identity: true,
        model_capabilities: Vec::new(),
        revision: false,
    };
    let other_fragment = Event::DeploymentInstallFragmentStaged {
        unit: 7,
        seq: 0,
        bytes: "{\"IdentityChanged\":".into(),
        identity: false,
        model_capabilities: Vec::new(),
        revision: false,
    };
    // A non-identity fragment never latches, whatever its bytes look like.
    let mut engine = Engine::new();
    engine.apply_replayed_events([other_fragment]);
    assert!(!engine.identity_ever_used());
    for staged in [whole, fragment] {
        let mut engine = Engine::new();
        assert!(!engine.identity_ever_used());
        engine.apply_replayed_events([staged]);
        assert!(engine.state().identity.is_unused(), "not committed yet");
        assert!(engine.identity_ever_used());
        let json = serde_json::to_string(&engine.snapshot()).expect("serialize");
        let recovered = Engine::from_snapshot(serde_json::from_str(&json).expect("deserialize"));
        assert!(recovered.identity_ever_used());
    }
}

/// #2701: a DIRECT `IdentityChanged` record latches too. Creating then
/// deleting the only user returns `identity` to unused, but a snapshot
/// retained from between those records holds identity data, so the
/// `identity-v1` requirement must survive the delete and a restart.
#[cfg(feature = "serde")]
#[test]
fn direct_identity_records_latch_identity_ever_used_across_snapshot() {
    use crate::identity::{IdentityRecord, User};
    let user = User {
        key: 1,
        username: "u".into(),
        name: String::new(),
        email: String::new(),
        password_hash: String::new(),
    };
    let mut engine = Engine::new();
    engine.apply_replayed_events([
        Event::IdentityChanged {
            record: IdentityRecord::UserCreated(user.clone()),
            revision: 0,
        },
        Event::IdentityChanged {
            record: IdentityRecord::UserDeleted(user),
            revision: 0,
        },
    ]);
    assert!(
        engine.state().identity.is_unused(),
        "create+delete nets out"
    );
    assert!(engine.identity_ever_used());
    let json = serde_json::to_string(&engine.snapshot()).expect("serialize");
    let recovered = Engine::from_snapshot(serde_json::from_str(&json).expect("deserialize"));
    assert!(recovered.identity_ever_used());
}

/// #2803: identity revisions applied or staged (whole, nested or as a
/// fragment) latch `identity_revision_required`, which survives a snapshot
/// round-trip, so the host re-derives the `identity-revision-v1` peer
/// requirement after the stamped entries are compacted. Unstamped identity
/// content never latches it.
#[cfg(feature = "serde")]
#[test]
fn identity_revisions_latch_revision_required_across_snapshot() {
    use crate::identity::IdentityRecord;
    let stamped = Event::IdentityChanged {
        record: IdentityRecord::Initialized,
        revision: 4,
    };
    let unstamped = Event::IdentityChanged {
        record: IdentityRecord::Initialized,
        revision: 0,
    };
    let staged = |records| Event::DeploymentInstallStaged {
        records,
        unit: 7,
        seq: 0,
        marked: true,
    };
    let fragment = |revision| Event::DeploymentInstallFragmentStaged {
        unit: 7,
        seq: 0,
        bytes: "{\"Ident".into(),
        identity: true,
        revision,
        model_capabilities: Vec::new(),
    };
    for quiet in [unstamped.clone(), staged(vec![unstamped]), fragment(false)] {
        let mut engine = Engine::new();
        engine.apply_replayed_events([quiet.clone()]);
        assert!(!engine.identity_revision_required(), "{quiet:?}");
    }
    for latching in [stamped.clone(), staged(vec![stamped]), fragment(true)] {
        let mut engine = Engine::new();
        engine.apply_replayed_events([latching.clone()]);
        assert!(engine.identity_revision_required(), "{latching:?}");
        let json = serde_json::to_string(&engine.snapshot()).expect("serialize");
        let recovered = Engine::from_snapshot(serde_json::from_str(&json).expect("deserialize"));
        assert!(recovered.identity_revision_required(), "{latching:?}");
    }
}

/// #2803: a fragmented stamped record's envelope has no `events`, so the
/// command classifier reads the fragment's typed revision flag; the staged
/// fragment event carries the same flag.
#[test]
fn fragmented_stamped_records_carry_identity_revision() {
    let install = |revision| Command::InstallDeployment {
        events: Vec::new(),
        stage: crate::InstallStage::MarkedContinue { unit: 1, seq: 1 },
        fragment: Some(crate::InstallFragment {
            bytes: "{".into(),
            last: false,
            identity: true,
            revision,
            model_capabilities: Vec::new(),
        }),
    };
    assert!(install(true).carries_identity_revision());
    assert!(!install(false).carries_identity_revision());
    let staged = |revision| Event::DeploymentInstallFragmentStaged {
        unit: 1,
        seq: 1,
        bytes: "{".into(),
        identity: true,
        revision,
        model_capabilities: Vec::new(),
    };
    assert!(staged(true).carries_identity_revision());
    assert!(!staged(false).carries_identity_revision());
    let nested = Event::DeploymentInstallStaged {
        records: vec![staged(true)],
        unit: 1,
        seq: 0,
        marked: true,
    };
    assert!(nested.carries_identity_revision());
}
