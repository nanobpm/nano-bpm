use std::collections::BTreeSet;

/// #4020, #4043: bounded admission of client commands to the propose batcher.
mod bounded_admission;
/// #4552: logs compacted between choosing a range to replicate and reading it.
mod compacted_while_sending;
/// #4891: a panic in a Raft core task fails the test run.
mod core_panic;
/// #4295: a leadership change between a batch's gate gather and its proposal.
mod gate_term_race;
/// #3133: identity replication across failover and snapshot recovery.
mod identity_replication;
/// #4531: power loss at each step of a snapshot install.
mod install_power_loss;
/// #4711: leadership survives a large command's own log append.
mod large_append;
#[cfg(not(target_env = "msvc"))]
mod large_events;
/// #4497: a gap in the durable log is never applied across.
mod log_gap;
/// #4156: a member that lost its log and vote, but not its engine journal.
mod lost_vote;
/// #4603: a voter's projection across a restart of the whole group.
mod voter_restart;

/// #4337: a membership change that arrives after a newer membership entry.
mod late_membership_change;
mod promotion_crash;
/// #4891: a leader that campaigns again while its membership changes.
mod reelect_membership;
/// #4925: the same in a group of three voters, whose votes arrive late.
mod reelect_three_voters;
/// #5052: elections triggered faster than a vote is saved.
mod repeated_elect;
#[path = "tests/replayed_sole_voter.rs"]
mod replayed_sole_voter;
/// #4156: a former leader restarts while another member leads.
mod restarted_leader;
/// #4797: writes still waiting when a snapshot covers them.
mod snapshot_over_pending_write;

/// #3406: an old term's entry sent with a later term's commit (openraft#2245).
mod stale_stream_commit;

/// #3675: the app-side snapshot sender across real Raft groups.
mod snapshot_transfer;

/// #3404: the P3 interim log-retention window on a real openraft group.
mod log_retention;

use nanobpmn_engine_core::ProcessBuilder;

use super::*;

/// #2387 review: every STAGED install batch (Begin/Continue/Commit) gets
/// its own Raft entry, so a `Commit`'s re-emitted unit never shares an
/// atomic frame with co-batched commands; `Publish` and other commands
/// still coalesce.
#[test]
fn staged_install_batches_are_proposed_alone() {
    use nanobpmn_engine_core::InstallStage as S;
    let install = |stage| {
        ReplicatedCommand::new(
            Command::InstallDeployment {
                events: Vec::new(),
                stage,
                fragment: None,
            },
            0,
        )
    };
    for stage in [
        S::Begin { unit: 1 },
        S::Continue { unit: 1, seq: 1 },
        S::Commit { unit: 1, seq: 2 },
    ] {
        assert!(needs_own_entry(&install(stage)), "{stage:?}");
    }
    assert!(!needs_own_entry(&install(S::Publish)));
    // #2584 review: byte-budgeted fan-out chunks never share a frame.
    assert!(needs_own_entry(&ReplicatedCommand::new(
        Command::BroadcastSignal {
            signal_name: "s".into(),
            variables: Default::default(),
            signal_key: None,
        },
        0,
    )));
    assert!(needs_own_entry(&ReplicatedCommand::new(
        Command::ContinueFanout { key: 1 },
        0,
    )));
    assert!(!needs_own_entry(&ReplicatedCommand::new(
        Command::CancelInstance {
            instance_key: 1,
            terminate_suspended: false,
        },
        0,
    )));
}

/// #3428: a pause coalesced with later commands would be exported as one
/// batch under the last phase only, so every `SetExportingPhase` is
/// proposed alone — for every phase.
#[test]
fn exporting_phase_changes_are_proposed_alone() {
    use nanobpmn_engine_core::ExportingPhase as P;
    for phase in [P::Exporting, P::Paused, P::SoftPaused] {
        assert!(
            needs_own_entry(&ReplicatedCommand::new(
                Command::SetExportingPhase { phase, revision: 0 },
                0,
            )),
            "{phase:?}"
        );
    }
}

/// #2302 review: a command over the cap-derived limit is rejected to its
/// caller instead of being appended into an entry no follower can decode;
/// one within the limit is admitted.
#[test]
fn admit_submission_rejects_commands_over_the_limit() {
    let cmd = ReplicatedCommand::new(
        Command::CancelInstance {
            instance_key: 1,
            terminate_suspended: false,
        },
        0,
    );
    let size = submission_bytes(&cmd);
    let mut subs = Vec::new();
    let (tx, mut rx) = tokio::sync::oneshot::channel();
    let added = admit_submission(Submission::new(cmd.clone(), tx), size - 1, &mut subs);
    assert_eq!(added, 0);
    assert!(subs.is_empty());
    assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Other(_)))));
    let (tx, _rx) = tokio::sync::oneshot::channel();
    assert_eq!(
        admit_submission(Submission::new(cmd, tx), size, &mut subs),
        size
    );
    assert_eq!(subs.len(), 1);
}

/// #2815: the deploy preflight refuses exactly what admission would reject.
#[test]
fn oversized_replicated_command_matches_admission() {
    let command = Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle::default());
    let need = submission_bytes(&ReplicatedCommand::new(command.clone(), u64::MAX));
    assert_eq!(oversized_replicated_command(&command, None, need), None);
    assert_eq!(
        oversized_replicated_command(&command, None, need - 1),
        Some(need)
    );
    let (tx, mut rx) = tokio::sync::oneshot::channel();
    let mut subs = Vec::new();
    let item = ReplicatedCommand::new(command, u64::MAX);
    assert_eq!(
        admit_submission(Submission::new(item, tx), need - 1, &mut subs),
        0
    );
    assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Other(_)))));
}

/// #2815 review: the preflight sizes the AUTHENTICATED caller the propose
/// replicates, so an attributed command admission would reject (its caller
/// pushes it over the limit) is refused by the preflight too.
#[test]
fn oversized_replicated_command_counts_the_caller_like_admission() {
    let command = Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle::default());
    let caller = nanobpmn_engine_core::CallerClaims::user("alice");
    let bare = submission_bytes(&ReplicatedCommand::new(command.clone(), u64::MAX));
    let mut item = ReplicatedCommand::new(command.clone(), u64::MAX);
    item.caller = Some(caller.clone());
    let need = submission_bytes(&item);
    assert!(need > bare, "the caller is replicated, so it is sized");
    // A limit the unattributed command fits but the attributed one does not.
    let limit = need - 1;
    assert_eq!(oversized_replicated_command(&command, None, limit), None);
    assert_eq!(
        oversized_replicated_command(&command, Some(caller), limit),
        Some(need)
    );
    let (tx, mut rx) = tokio::sync::oneshot::channel();
    let mut subs = Vec::new();
    assert_eq!(
        admit_submission(Submission::new(item, tx), limit, &mut subs),
        0
    );
    assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Other(_)))));
}

/// #2302 adversarial review: admission measures the exact serialized size,
/// so commands whose `approx_bytes` undercounts the wire — a deploy (counted
/// as a flat base) and control-character strings (escaped 6x) — are
/// rejected under a limit their estimate would pass.
#[test]
fn admit_submission_uses_exact_serialized_size() {
    let big_deploy = ReplicatedCommand::new(
        Command::DeployProcess(
            ProcessBuilder::new("p".repeat(100_000))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        ),
        0,
    );
    let escaped = ReplicatedCommand::new(
        Command::DeployProcess(
            ProcessBuilder::new("\u{1}".repeat(10_000))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        ),
        0,
    );
    for cmd in [big_deploy, escaped] {
        let exact = serialized_len(&cmd);
        assert!(exact > cmd.approx_bytes() * 2, "estimate undercounts");
        assert_eq!(submission_bytes(&cmd), exact);
        let mut subs = Vec::new();
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let limit = exact - 1;
        assert_eq!(
            admit_submission(Submission::new(cmd, tx), limit, &mut subs),
            0
        );
        assert!(subs.is_empty());
        assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Other(_)))));
    }
}

fn deploy_command() -> Command {
    let proc = ProcessBuilder::new("p")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    Command::DeployProcess(proc)
}

/// #1556: a retained pre-#1556 Raft entry carried `operation_reference`
/// NESTED in the command body. Every such historical variant must promote
/// it to the envelope field on decode (else re-applying the entry after
/// upgrade silently loses the reference), the outer field wins when both
/// are present, and the round trip uses the current (outer) form.
#[test]
fn legacy_nested_operation_reference_is_promoted_on_decode() {
    let legacy = [
        r#"{"UpdateJobRetries":{"job_key":7,"retries":3,"operation_reference":11}}"#,
        r#"{"UpdateJobTimeout":{"job_key":7,"timeout":5,"operation_reference":11}}"#,
        r#"{"UpdateJob":{"job_key":7,"retries":2,"operation_reference":11}}"#,
        r#"{"ResolveIncident":{"incident_key":7,"operation_reference":11}}"#,
    ];
    for command in legacy {
        let line = format!(r#"{{"command":{command},"now":1}}"#);
        let decoded: ReplicatedCommand = serde_json::from_str(&line).expect(&line);
        assert_eq!(decoded.operation_reference, Some(11), "{line}");
        let reencoded = serde_json::to_string(&decoded).unwrap();
        let again: ReplicatedCommand = serde_json::from_str(&reencoded).unwrap();
        assert_eq!(again.operation_reference, Some(11), "{reencoded}");
        assert!(
            !serde_json::to_string(&again.command)
                .unwrap()
                .contains("operation_reference")
        );

        let line = format!(r#"{{"command":{command},"now":1,"operation_reference":22}}"#);
        let decoded: ReplicatedCommand = serde_json::from_str(&line).unwrap();
        assert_eq!(decoded.operation_reference, Some(22), "outer wins: {line}");
    }
    let plain: ReplicatedCommand =
        serde_json::from_str(r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1}"#)
            .unwrap();
    assert_eq!(plain.operation_reference, None);
    assert!(plain.terminal_deadlines.is_empty());
}

/// #2284: a reconciliation set larger than the replicated command limit
/// is split into ordered install batches that EACH pass admission, so a
/// deployment missed during fan-out can always be repaired.
fn flatten_batches(batches: &[InstallBatch]) -> Vec<nanobpmn_engine_core::Event> {
    batches
        .iter()
        .flat_map(|b| b.events.iter().cloned())
        .collect()
}

fn batch_bytes(batch: &InstallBatch) -> u64 {
    submission_bytes(&ReplicatedCommand::new(batch.command(), u64::MAX))
}

/// #2387: applies `batches` in order to a fresh partition and checks that
/// the definitions in `unit` become visible all at once — none of them
/// after any earlier batch, all of them after the batch that commits —
/// and that the staged run is `Begin`, `Continue`…, `Commit`.
fn assert_staged_unit_publishes_atomically(
    batches: &[InstallBatch],
    unit: &[nanobpmn_engine_core::Event],
) {
    use nanobpmn_engine_core::{Event as E, InstallStage as S};
    let keys: Vec<u64> = unit
        .iter()
        .filter_map(|e| match e {
            E::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .collect();
    assert!(!keys.is_empty());
    let stages: Vec<S> = batches.iter().map(|b| b.stage).collect();
    let begin = stages
        .iter()
        .position(|s| matches!(s, S::Begin { .. }))
        .expect("an over-limit unit is staged");
    let commit = stages
        .iter()
        .position(|s| matches!(s, S::Commit { .. }))
        .expect("a staged unit commits");
    assert!(begin < commit, "{stages:?}");
    assert!(
        stages[begin + 1..commit]
            .iter()
            .all(|s| matches!(s, S::Continue { .. }))
    );
    // Every batch of the unit carries one non-zero unit id (#2387).
    let unit_id = stages[begin].unit();
    assert_ne!(unit_id, 0);
    assert!(stages[begin..=commit].iter().all(|s| s.unit() == unit_id));
    // ...and its consecutive position, so the partition accepts only the
    // unit's next batch (a delayed or duplicated proposal is refused).
    for (pos, stage) in stages[begin..=commit].iter().enumerate() {
        assert_eq!(stage.seq(), pos as u64, "{stages:?}");
    }
    let mut engine = nanobpmn_engine_core::Engine::with_partition(1);
    for (i, batch) in batches.iter().enumerate() {
        engine
            .apply_command(batch.command())
            .expect("an install is never rejected");
        let visible = keys
            .iter()
            .filter(|k| engine.state().process_versions.contains_key(k))
            .count();
        if i < commit {
            assert_eq!(visible, 0, "batch {i} published part of the staged unit");
        } else {
            assert_eq!(visible, keys.len(), "the commit publishes the whole unit");
        }
    }
}

/// #2420 near-limit regression: a legacy (already committed) deployment
/// whose records each fit a `Publish` batch but not the wider staged
/// envelope could not be staged at all — the staged batch carrying the
/// record alone was over the limit, so admission refused it and the
/// reconciler could never install the deployment. With fragmentation
/// every batch is admitted, for every limit from the record's `Publish`
/// bound up past its staged bound (the defect class: any record in the
/// gap), and the unit still publishes whole, only on its marker.
#[test]
fn a_near_limit_record_is_fragmented_across_admitted_staged_batches() {
    use nanobpmn_engine_core::{Event as E, InstallStage as S};
    let process = |pdk: u64, id: &str| E::ProcessDeployed {
        deployment_key: 7,
        process_definition_key: pdk,
        version: 1,
        process: ProcessBuilder::new(format!("{id}\"\\{}", "x".repeat(4_000)))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap(),
    };
    let legacy = vec![process(71, "near-a"), process(72, "near-b")];
    let need = |stage: S| {
        submission_bytes(&ReplicatedCommand::new(
            Command::InstallDeployment {
                events: legacy[..1].to_vec(),
                stage,
                fragment: None,
            },
            u64::MAX,
        ))
    };
    let publish_need = need(S::Publish);
    let staged_need = need(S::MarkedContinue {
        unit: u64::MAX,
        seq: u64::MAX,
    });
    assert!(staged_need > publish_need);
    let admits = |batch: &InstallBatch, limit: u64| {
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let item = ReplicatedCommand::new(batch.command(), u64::MAX);
        admit_submission(Submission::new(item, tx), limit, &mut Vec::new()) > 0
    };
    // Without fragmentation the record cannot be staged in the gap: the
    // defect this fixes.
    let stuck = chunk_install_deployment_for(legacy.clone(), publish_need, true, true, false);
    assert!(stuck.iter().any(|b| !admits(b, publish_need)));
    for limit in [
        publish_need,
        publish_need + 1,
        staged_need - 1,
        staged_need + 40,
    ] {
        let batches = chunk_install_deployment_for(legacy.clone(), limit, true, true, true);
        assert!(
            batches.iter().all(|b| admits(b, limit)),
            "limit {limit}: every batch is admitted"
        );
        assert!(batches.iter().all(|b| b.stage.is_marked()));
        // Wherever the unfragmented cut would be refused, the record is
        // fragmented instead (the chunker sizes the staged envelope
        // conservatively, so it may also split just below the edge).
        let unfragmented = chunk_install_deployment_for(legacy.clone(), limit, true, true, false);
        if unfragmented.iter().any(|b| !admits(b, limit)) {
            assert!(
                batches.iter().any(|b| b.fragment.is_some()),
                "limit {limit}: the near-limit record is fragmented"
            );
        }
        for batch in &batches {
            let item = ReplicatedCommand::new(batch.command(), 1);
            let want = if batch.fragment.is_some() {
                ENTRY_VERSION_FRAGMENT_INSTALL
            } else {
                ENTRY_VERSION_MARKED_INSTALL
            };
            assert_eq!(item.entry_version, want);
            let wire = serde_json::to_string(&item).unwrap();
            let decoded: ReplicatedCommand = serde_json::from_str(&wire).unwrap();
            assert_eq!(decoded.command, batch.command());
        }
        // Applied in order, nothing is visible before the marker, and
        // the marker publishes exactly the legacy deployment.
        let mut engine = nanobpmn_engine_core::Engine::with_partition(1);
        let last = batches.len() - 1;
        for (i, batch) in batches.iter().enumerate() {
            let out = engine.apply_command(batch.command()).unwrap();
            assert!(!out.is_empty(), "limit {limit}: batch {i} was refused");
            let visible = [71u64, 72]
                .iter()
                .filter(|k| engine.state().process_versions.contains_key(k))
                .count();
            assert_eq!(visible, if i == last { 2 } else { 0 }, "batch {i}");
        }
        let mut whole = nanobpmn_engine_core::Engine::with_partition(1);
        whole
            .apply_command(Command::InstallDeployment {
                events: legacy.clone(),
                stage: S::Publish,
                fragment: None,
            })
            .unwrap();
        assert_eq!(engine.state().processes, whole.state().processes);
    }
    // Below the marker boundary fragments are never proposed.
    for (staging, marker) in [(false, true), (true, false)] {
        let batches =
            chunk_install_deployment_for(legacy.clone(), publish_need, staging, marker, true);
        assert!(batches.iter().all(|b| b.fragment.is_none()));
    }
}

#[test]
fn install_deployment_batches_each_fit_the_admission_limit() {
    let def = |id: &str, pad: usize| nanobpmn_engine_core::Event::ProcessDeployed {
        // One deployment per record, so the set CAN be split (#2284
        // round 8: a single deployment never is, unless it alone is
        // oversized).
        deployment_key: id.trim_start_matches('p').parse::<u64>().unwrap() + 1,
        process_definition_key: 2,
        version: 1,
        process: ProcessBuilder::new(format!("{id}{}", "x".repeat(pad)))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap(),
    };
    let events: Vec<_> = (0..6).map(|i| def(&format!("p{i}"), 4_000)).collect();
    let whole = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: events.clone(),
            stage: Default::default(),
            fragment: None,
        },
        0,
    );
    let limit = submission_bytes(&whole) / 3;
    let batches = chunk_install_deployment(events.clone(), limit);
    assert!(batches.len() >= 3, "{} batches", batches.len());
    for batch in &batches {
        let item = ReplicatedCommand::new(batch.command(), u64::MAX);
        let mut subs = Vec::new();
        let (tx, _rx) = tokio::sync::oneshot::channel();
        assert!(
            admit_submission(Submission::new(item, tx), limit, &mut subs) > 0,
            "every batch passes admission"
        );
    }
    // Order is preserved exactly.
    assert_eq!(flatten_batches(&batches), events);
    // Under a generous limit it stays one batch; empty input yields none.
    assert_eq!(chunk_install_deployment(events.clone(), u64::MAX).len(), 1);
    assert!(chunk_install_deployment(Vec::new(), limit).is_empty());
}

/// #2284 round 8 / 13: records of one deployment, interleaved with
/// another's in the seed, are never published AHEAD of what the seed
/// placed before them: a too-large interleaved unit is cut in seed order,
/// and since the seed emits every form / DRG before any process, a
/// process never lands before its own deployment's records.
#[test]
fn install_batches_never_publish_a_process_before_its_deployment() {
    use nanobpmn_engine_core::Event as E;
    let process = |dk: u64, id: &str| E::ProcessDeployed {
        deployment_key: dk,
        process_definition_key: dk * 10,
        version: 1,
        process: ProcessBuilder::new(format!("{id}{}", "x".repeat(3_000)))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap(),
    };
    let form = |dk: u64| E::FormDeployed {
        deployment_key: dk,
        form_key: dk * 10 + 1,
        version: 1,
        form_id: format!("f{dk}"),
        resource_name: "f.form".to_string(),
        schema: "y".repeat(3_000),
        version_tag: None,
    };
    let drg = |k: u64| E::DecisionRequirementsDeployed {
        deployment_key: 0,
        decision_requirements_key: k,
        version: 1,
        drg: nanobpmn_engine_core::dmn::DecisionRequirementsGraph {
            id: format!("drg{k}"),
            name: "z".repeat(3_000),
            namespace: String::new(),
            decisions: Vec::new(),
            xml: String::new(),
        },
    };
    let decision = |k: u64| E::DecisionDeployed {
        deployment_key: 0,
        decision_requirements_key: k,
        decision_key: k + 1,
        decision_id: format!("d{k}"),
        decision_name: "d".to_string(),
        version: 1,
    };
    // Reconciler shape: DRGs (+decisions) and forms, then every process.
    let events = vec![
        drg(100),
        decision(100),
        form(1),
        form(2),
        process(1, "a"),
        process(2, "b"),
    ];
    let one = |evs: Vec<E>| {
        submission_bytes(&ReplicatedCommand::new(
            Command::InstallDeployment {
                events: evs,
                stage: Default::default(),
                fragment: None,
            },
            u64::MAX,
        ))
    };
    // Room for roughly one deployment per batch.
    let limit = one(vec![process(1, "a"), form(1)]) + 2_000;
    let batches = chunk_install_deployment(events.clone(), limit);
    assert!(batches.len() >= 2, "{} batches", batches.len());
    let flat: Vec<E> = flatten_batches(&batches);
    assert_eq!(flat, events, "seed order must be preserved");
    let batch_of = |pred: &dyn Fn(&E) -> bool| {
        batches
            .iter()
            .position(|b| b.events.iter().any(pred))
            .unwrap()
    };
    for dk in [1u64, 2] {
        let p = batch_of(
            &|e| matches!(e, E::ProcessDeployed { deployment_key, .. } if *deployment_key == dk),
        );
        let f = batch_of(
            &|e| matches!(e, E::FormDeployed { deployment_key, .. } if *deployment_key == dk),
        );
        assert!(
            f <= p,
            "deployment {dk}'s process published before its form"
        );
    }
    let d = batch_of(&|e| matches!(e, E::DecisionRequirementsDeployed { .. }));
    let c = batch_of(&|e| matches!(e, E::DecisionDeployed { .. }));
    assert!(d <= c, "a DRG lands no later than its decisions");
    // Nothing lost or duplicated, and every batch passes admission.
    assert_eq!(
        batches.iter().map(|b| b.events.len()).sum::<usize>(),
        events.len()
    );
    for batch in &batches {
        assert!(batch_bytes(batch) <= limit);
    }
}

/// #2827 review: a reconcile batch holding the enforcement policy is
/// stamped with its cluster version, so chunk sizing must budget that
/// stamp. Swept across the boundary, every batch the chunker cuts from a
/// `Synced` + policy seed passes Raft admission at the same limit.
#[test]
fn chunk_install_deployment_budgets_the_enforcement_policy_stamp() {
    use nanobpmn_engine_core::identity::{
        IdentityRecord, IdentityState, authz::AuthorizationPolicy,
    };
    let policy = AuthorizationPolicy {
        authorizations_enabled: true,
        multi_tenancy_checks_enabled: true,
    };
    let state = IdentityState {
        enforcement: policy,
        ..Default::default()
    };
    let seed: Vec<Event> = state
        .sync_records()
        .into_iter()
        .map(|record| Event::IdentityChanged {
            record,
            revision: 0,
        })
        .collect();
    assert!(matches!(
        seed.last(),
        Some(Event::IdentityChanged {
            revision: 0,
            record: IdentityRecord::EnforcementPolicySet(_),
            ..
        })
    ));
    let admits = |batch: &InstallBatch, limit: u64| {
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let item = ReplicatedCommand::new(batch.command(), u64::MAX);
        admit_submission(Submission::new(item, tx), limit, &mut Vec::new()) > 0
    };
    let whole = submission_bytes(&ReplicatedCommand::new(
        Command::InstallDeployment {
            events: seed.clone(),
            stage: nanobpmn_engine_core::InstallStage::Publish,
            fragment: None,
        },
        u64::MAX,
    ));
    // The per-record charge covers everything the record adds to an
    // admitted entry, stamp included, in both measures (red without the
    // stamp reservation: the bare record undercounts by the stamp).
    for event in &seed {
        let (rec_exact, rec_approx) = install_record_bytes(event);
        for stage in [
            nanobpmn_engine_core::InstallStage::Publish,
            nanobpmn_engine_core::InstallStage::Begin { unit: u64::MAX },
        ] {
            let entry = |events: Vec<Event>| {
                ReplicatedCommand::new(
                    Command::InstallDeployment {
                        events,
                        stage,
                        fragment: None,
                    },
                    u64::MAX,
                )
            };
            let (empty, with) = (entry(Vec::new()), entry(vec![event.clone()]));
            assert!(
                serialized_len(&with) <= serialized_len(&empty) + rec_exact,
                "{event:?}: exact charge covers the record and its stamp"
            );
            assert!(
                with.approx_bytes() <= empty.approx_bytes() + rec_approx,
                "{event:?}: approx charge covers the record and its stamp"
            );
        }
    }
    for (staging, marker) in [(false, false), (true, false), (true, true)] {
        for limit in whole.saturating_sub(64)..whole + 64 {
            let batches = chunk_install_deployment_for(seed.clone(), limit, staging, marker, false);
            // Only limits that admit each record alone are meaningful.
            let single_ok = seed.iter().all(|e| {
                chunk_install_deployment_for(vec![e.clone()], limit, staging, marker, false)
                    .iter()
                    .all(|b| admits(b, limit))
            });
            if !single_ok {
                continue;
            }
            assert!(
                batches.iter().all(|b| admits(b, limit)),
                "staging={staging} marker={marker} limit {limit}: every batch is admitted"
            );
        }
    }
}

/// #2284 round 10: interleaved deployments must not be reordered — a
/// caller published before its callee would let a create between batches
/// raise a called-element incident.
#[test]
fn chunk_install_deployment_keeps_seed_order_across_interleaved_deployments() {
    use nanobpmn_engine_core::Event as E;
    let process = |dk: u64, id: &str| E::ProcessDeployed {
        deployment_key: dk,
        process_definition_key: dk * 10,
        version: 1,
        process: ProcessBuilder::new(format!("{id}{}", "x".repeat(3_000)))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap(),
    };
    let form = |dk: u64| E::FormDeployed {
        deployment_key: dk,
        form_key: dk * 10 + 1,
        version: 1,
        form_id: format!("f{dk}"),
        resource_name: "f.form".to_string(),
        schema: "y".repeat(3_000),
        version_tag: None,
    };
    let events = vec![
        form(2),
        process(1, "callee"),
        process(2, "caller"),
        process(3, "other"),
    ];
    let one = |evs: Vec<E>| {
        submission_bytes(&ReplicatedCommand::new(
            Command::InstallDeployment {
                events: evs,
                stage: Default::default(),
                fragment: None,
            },
            u64::MAX,
        ))
    };
    // Room for the interleaved unit but not for the extra deployment too.
    let limit = one(events[..3].to_vec()) + 1_000;
    let batches = chunk_install_deployment(events.clone(), limit);
    assert!(batches.len() >= 2, "{batches:?}");
    // Every batch boundary is a prefix cut of the seed.
    let flat: Vec<E> = flatten_batches(&batches);
    assert_eq!(flat, events, "seed order must be preserved");
    for batch in &batches {
        assert!(batch_bytes(batch) <= limit);
    }
    // #2284 round 13: an interleaved unit too large for ONE batch must
    // still be cut in seed order — falling back to whole groups would
    // publish the caller's deployment (form + caller) before its callee.
    let tight = one(events[..2].to_vec()) + 100;
    assert!(one(events[..3].to_vec()) > tight);
    let batches = chunk_install_deployment(events.clone(), tight);
    let flat: Vec<E> = flatten_batches(&batches);
    assert_eq!(flat, events, "over-limit unit must keep seed order");
    // #2387: the over-limit unit is STAGED, so no cut publishes part of
    // it: a create between any two of its batches sees none of it.
    assert_staged_unit_publishes_atomically(&batches, &events[..3]);
    for batch in &batches {
        assert!(batch_bytes(batch) <= tight);
    }
}

#[test]
fn two_attempts_at_an_identical_seed_get_distinct_unit_ids() {
    // #2387: overlapping reconciler runs of the same seed must be fenced
    // from each other, so their staged ids must differ.
    let records = vec![(Event::DeploymentInstallStagingCleared {}, 1, 1)];
    let a = install_unit_id(install_attempt_nonce(), &records);
    let b = install_unit_id(install_attempt_nonce(), &records);
    assert_ne!(a, b);
    assert_ne!(a, 0);
    assert_ne!(b, 0);
}

/// #2387 (the #2364 review shape): an interleaved seed
/// `[form(D2), caller(D1), callee(D1), other(D2)]` too large for one
/// batch used to be cut in seed order, publishing `[form, caller]`
/// before `[callee, other]`, so a create between the commits started a
/// caller whose callee was missing. It is now staged and published by
/// its last batch; so is a single legacy deployment that alone exceeds
/// the limit. Independent units still publish batch by batch.
#[test]
fn an_over_limit_install_unit_is_staged_and_published_by_its_last_batch() {
    use nanobpmn_engine_core::{Event as E, InstallStage as S};
    let process = |dk: u64, pdk: u64, id: &str| E::ProcessDeployed {
        deployment_key: dk,
        process_definition_key: pdk,
        version: 1,
        process: ProcessBuilder::new(format!("{id}{}", "x".repeat(3_000)))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap(),
    };
    let form = |dk: u64| E::FormDeployed {
        deployment_key: dk,
        form_key: dk * 10 + 1,
        version: 1,
        form_id: format!("f{dk}"),
        resource_name: "f.form".to_string(),
        schema: "y".repeat(3_000),
        version_tag: None,
    };
    let one = |evs: Vec<E>| {
        submission_bytes(&ReplicatedCommand::new(
            Command::InstallDeployment {
                events: evs,
                stage: S::Publish,
                fragment: None,
            },
            u64::MAX,
        ))
    };
    let seed = vec![
        form(2),
        process(1, 11, "caller"),
        process(1, 12, "callee"),
        process(2, 21, "other"),
        process(3, 31, "independent"),
    ];
    let limit = one(seed[..2].to_vec()) + 200;
    let batches = chunk_install_deployment(seed.clone(), limit);
    assert_eq!(flatten_batches(&batches), seed, "seed order is kept");
    for batch in &batches {
        assert!(batch_bytes(batch) <= limit, "{:?}", batch.stage);
    }
    assert_staged_unit_publishes_atomically(&batches, &seed[..4]);
    // The independent deployment after the unit publishes on its own.
    let last = batches.last().expect("batches");
    assert_eq!(last.stage, S::Publish);
    assert_eq!(last.events, seed[4..].to_vec());
    // Staged batches replicate under the staged entry version, which a
    // pre-#2387 replica rejects instead of publishing them at once.
    for batch in &batches {
        let item = ReplicatedCommand::new(batch.command(), 1);
        let want = if batch.stage == S::Publish {
            ENTRY_VERSION_DEPLOYMENT_INSTALL
        } else {
            ENTRY_VERSION_STAGED_INSTALL
        };
        assert_eq!(item.entry_version, want);
        let wire = serde_json::to_string(&item).unwrap();
        let decoded: ReplicatedCommand = serde_json::from_str(&wire).unwrap();
        assert_eq!(decoded.command, batch.command());
    }

    // One legacy deployment that alone exceeds the limit: staged too.
    let legacy = vec![form(4), process(4, 41, "big-a"), process(4, 42, "big-b")];
    let limit = one(legacy[..2].to_vec()) + 200;
    let batches = chunk_install_deployment(legacy.clone(), limit);
    assert_eq!(flatten_batches(&batches), legacy);
    for batch in &batches {
        assert!(batch_bytes(batch) <= limit);
    }
    assert_staged_unit_publishes_atomically(&batches, &legacy);

    // #2387 mixed-version: below the staging upgrade boundary (some
    // member does not advertise `FEATURE_STAGED_DEPLOYMENT_INSTALL`) the
    // SAME cut is proposed in the previous format — every batch a
    // `Publish` under the pre-#2387 entry version, none of which a
    // pre-staging replica would refuse or misread.
    for input in [seed.clone(), legacy.clone()] {
        let limit = one(input[..2].to_vec()) + 200;
        let staged = chunk_install_deployment_for(input.clone(), limit, true, false, false);
        let legacy_fmt = chunk_install_deployment_for(input.clone(), limit, false, true, true);
        assert!(staged.iter().any(|b| b.stage != S::Publish), "staged above");
        assert_eq!(staged.len(), legacy_fmt.len());
        for (a, b) in staged.iter().zip(&legacy_fmt) {
            assert_eq!(a.events, b.events, "the same cut on both sides");
            assert_eq!(b.stage, S::Publish, "no staged batch below the boundary");
            assert!(batch_bytes(b) <= limit, "a downgraded batch still fits");
            let item = ReplicatedCommand::new(b.command(), 1);
            assert_eq!(item.entry_version, ENTRY_VERSION_DEPLOYMENT_INSTALL);
        }
        assert_eq!(flatten_batches(&legacy_fmt), input);
        // #2423: above the commit-marker boundary the SAME cut is
        // proposed in the marker-published family, under its own entry
        // version, and every batch still fits the limit.
        let marked = chunk_install_deployment_for(input.clone(), limit, true, true, false);
        assert_eq!(marked.len(), staged.len());
        for (m, s) in marked.iter().zip(&staged) {
            assert_eq!(m.events, s.events, "the same cut in both families");
            // Same position; the unit id is a fresh per-attempt nonce.
            assert_eq!(m.stage.seq(), s.stage.seq());
            assert_eq!(
                m.stage.with_marker(false).is_publish(),
                s.stage.is_publish()
            );
            assert_eq!(
                std::mem::discriminant(&m.stage),
                std::mem::discriminant(&s.stage.with_marker(true))
            );
            assert_eq!(m.stage.is_marked(), !s.stage.is_publish());
            assert!(batch_bytes(m) <= limit, "a marked batch still fits");
            let item = ReplicatedCommand::new(m.command(), 1);
            let want = if m.stage.is_marked() {
                ENTRY_VERSION_MARKED_INSTALL
            } else {
                ENTRY_VERSION_DEPLOYMENT_INSTALL
            };
            assert_eq!(item.entry_version, want);
        }
    }
}

/// #2284 round 8: deploy admission sizes the WHOLE deployment as one
/// install envelope, so it refuses a bundle whose records each fit but
/// together could only be installed (and published) piecemeal.
#[test]
fn oversized_install_record_measures_the_whole_deployment() {
    let def = |id: &str| nanobpmn_engine_core::Event::ProcessDeployed {
        deployment_key: 1,
        process_definition_key: 2,
        version: 1,
        process: ProcessBuilder::new(format!("{id}{}", "x".repeat(4_000)))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap(),
    };
    let both = vec![def("a"), def("b")];
    let single = submission_bytes(&ReplicatedCommand::new(
        Command::InstallDeployment {
            events: vec![def("a")],
            stage: Default::default(),
            fragment: None,
        },
        u64::MAX,
    ));
    let limit = single + 100;
    assert!(oversized_install_record(&both[..1], limit, 0).is_none());
    assert!(oversized_install_record(&both, limit, 0).is_some());
}

/// #2387: a record that fits a `Publish` batch but not the wider staged
/// envelope could be cut alone into a staged batch that admission then
/// rejects, leaving its unit stuck staged forever. Deploy admission must
/// refuse it: the check's bound is the staged single-record batch, and
/// at that bound a staged batch carrying the record is admitted.
#[test]
fn oversized_install_record_refuses_a_record_that_fits_publish_but_not_staged() {
    use nanobpmn_engine_core::InstallStage;
    let ev = nanobpmn_engine_core::Event::ProcessDeployed {
        deployment_key: 1,
        process_definition_key: 2,
        version: 1,
        process: ProcessBuilder::new(format!("p{}", "x".repeat(4_000)))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap(),
    };
    let item = |stage: InstallStage| {
        ReplicatedCommand::new(
            Command::InstallDeployment {
                events: vec![ev.clone()],
                stage,
                fragment: None,
            },
            u64::MAX,
        )
    };
    let admits = |stage: InstallStage, limit: u64| {
        let (tx, _rx) = tokio::sync::oneshot::channel();
        admit_submission(Submission::new(item(stage), tx), limit, &mut Vec::new()) > 0
    };
    let widest = [
        InstallStage::Begin { unit: u64::MAX },
        InstallStage::Continue {
            unit: u64::MAX,
            seq: u64::MAX,
        },
        InstallStage::Commit {
            unit: u64::MAX,
            seq: u64::MAX,
        },
    ];
    let publish_need = submission_bytes(&item(InstallStage::Publish));
    let staged_need = widest
        .iter()
        .map(|s| submission_bytes(&item(*s)))
        .max()
        .unwrap();
    assert!(staged_need > publish_need, "the staged envelope is wider");
    // The gap: Publish admits it, a staged batch of it alone does not.
    let limit = staged_need - 1;
    assert!(admits(InstallStage::Publish, limit));
    assert!(widest.iter().any(|s| !admits(*s, limit)));
    let flagged = oversized_install_record(std::slice::from_ref(&ev), limit, 0);
    assert!(
        flagged.is_some(),
        "a record that fits Publish but not staged must be refused"
    );
    // Once it fits every staged envelope it is accepted, and every staged
    // batch carrying it alone is admitted.
    let bound = oversized_install_record(std::slice::from_ref(&ev), 0, 0).unwrap();
    assert!(oversized_install_record(std::slice::from_ref(&ev), bound, 0).is_none());
    assert!(widest.iter().all(|s| admits(*s, bound)));
}

/// #2284 (round 6): an indivisible deployment record whose install
/// envelope exceeds the limit is detected exactly at the admission
/// boundary, so deploy can refuse it before partition 0 commits.
#[test]
fn oversized_install_record_matches_admission_at_the_boundary() {
    let ev = nanobpmn_engine_core::Event::ProcessDeployed {
        deployment_key: 1,
        process_definition_key: 2,
        version: 1,
        process: ProcessBuilder::new(format!("p{}", "x".repeat(4_000)))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap(),
    };
    let item = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: vec![ev.clone()],
            stage: Default::default(),
            fragment: None,
        },
        u64::MAX,
    );
    let need = submission_bytes(&item);
    let admits = |limit: u64| {
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let item = ReplicatedCommand::new(
            Command::InstallDeployment {
                events: vec![ev.clone()],
                stage: Default::default(),
                fragment: None,
            },
            u64::MAX,
        );
        admit_submission(Submission::new(item, tx), limit, &mut Vec::new()) > 0
    };
    // Below the Publish bound the check agrees with admission; it is
    // never laxer than admission anywhere.
    for limit in [need.saturating_sub(64), need - 1, need, need + 64] {
        let flagged = oversized_install_record(std::slice::from_ref(&ev), limit, 0).is_some();
        if !admits(limit) {
            assert!(flagged, "limit {limit} (need {need})");
        }
    }
    assert!(oversized_install_record(std::slice::from_ref(&ev), need - 1, 0).is_some());
    // Headroom only makes the check stricter.
    assert!(oversized_install_record(std::slice::from_ref(&ev), need, 1).is_some());
    // Non-deployment records are ignored.
    let other = nanobpmn_engine_core::Event::ProcessInstanceCreated {
        instance_key: 1,
        process_id: "x".repeat(10_000),
        variables: Default::default(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    assert!(oversized_install_record(&[other], 16, 0).is_none());
}

/// #2284: the entry format version is derived from the command. A legacy
/// entry stays byte-identical (no version field); an install entry carries
/// version 2; and a decoded entry whose version is unknown or disagrees
/// with its command fails closed instead of being applied.
#[test]
fn entry_version_is_derived_from_the_command_and_validated_on_decode() {
    let legacy = ReplicatedCommand::new(Command::cancel_instance(42), 10);
    assert_eq!(legacy.entry_version, ENTRY_VERSION_LEGACY);
    let legacy_json = serde_json::to_string(&legacy).unwrap();
    assert!(!legacy_json.contains("entry_version"), "{legacy_json}");

    let install = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: Vec::new(),
            stage: Default::default(),
            fragment: None,
        },
        10,
    );
    assert_eq!(install.entry_version, ENTRY_VERSION_DEPLOYMENT_INSTALL);
    let install_json = serde_json::to_string(&install).unwrap();
    assert!(
        install_json.contains(r#""entry_version":2"#),
        "{install_json}"
    );
    let decoded: ReplicatedCommand = serde_json::from_str(&install_json).unwrap();
    assert_eq!(decoded.entry_version, ENTRY_VERSION_DEPLOYMENT_INSTALL);
    assert!(install.approx_bytes() > legacy.approx_bytes());

    // An install without its version, a legacy command claiming the
    // install version, and an unknown future version are all rejected.
    let rejected = [
        r#"{"command":{"InstallDeployment":{"events":[]}},"now":1}"#.to_string(),
        // #2387: a staged install claiming the unstaged version (what a
        // pre-#2387 proposer could never write, and a stripped stage
        // would silently publish).
        r#"{"command":{"InstallDeployment":{"events":[],"stage":{"Begin":{"unit":1}}}},"now":1,"entry_version":2}"#
            .to_string(),
        r#"{"command":{"InstallDeployment":{"events":[]}},"now":1,"entry_version":3}"#
            .to_string(),
        r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"entry_version":2}"#
            .to_string(),
        r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"entry_version":4}"#
            .to_string(),
    ];
    // The staged payload above is well-formed: under its own version it
    // decodes, so its rejection at version 2 is the version guard (and
    // not a payload decode error).
    let staged_ok = r#"{"command":{"InstallDeployment":{"events":[],"stage":{"Begin":{"unit":1}}}},"now":1,"entry_version":3}"#;
    let staged: ReplicatedCommand = serde_json::from_str(staged_ok).unwrap();
    assert_eq!(staged.entry_version, ENTRY_VERSION_STAGED_INSTALL);
    for line in rejected {
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&line).is_err(),
            "must fail closed: {line}"
        );
    }
}

/// #2404: an entry enabling the `start-dispatch-ack-v1` latch is stamped
/// with its committed cluster version; an entry stamped with a version
/// past this build (a cluster upgraded beyond it, then rolled back) fails
/// closed with the downgrade error instead of being applied with its
/// unknown latch flags ignored. Decoding happens when a node reloads its
/// log, so such a node refuses to start.
#[test]
fn committed_cluster_version_past_this_build_fails_closed() {
    let mut enabled = ReplicatedCommand::new(Command::cancel_instance(42), 10);
    enabled.start_dispatch_ack = true;
    let json = serde_json::to_string(&enabled).unwrap();
    assert!(json.contains(r#""cluster_version":1"#), "{json}");
    assert!(enabled.approx_bytes() >= json.len() as u64);
    let decoded: ReplicatedCommand = serde_json::from_str(&json).unwrap();
    assert!(decoded.start_dispatch_ack);

    let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
    assert!(
        !serde_json::to_string(&plain)
            .unwrap()
            .contains("cluster_version")
    );

    // Derived from `SUPPORTED_CLUSTER_VERSION`, so a later latch bump
    // keeps this probing "one past this build".
    let future_version = SUPPORTED_CLUSTER_VERSION + 1;
    let future = format!(
        r#"{{"command":{{"ResolveIncident":{{"incident_key":7}}}},"now":1,"start_dispatch_ack":true,"cluster_version":{future_version},"some_future_latch":true}}"#
    );
    let err = serde_json::from_str::<ReplicatedCommand>(&future)
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(
        err.contains(&format!("committed cluster version {future_version}"))
            && err.contains("downgrading is not supported"),
        "{err}"
    );

    for inconsistent in [
        r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"start_dispatch_ack":true}"#,
        r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"cluster_version":1}"#,
    ] {
        let err = serde_json::from_str::<ReplicatedCommand>(inconsistent)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("does not match its latch flags"), "{err}");
    }
}

/// #2370: every entry this build proposes carries its command under the
/// call-tree key; an entry under `command` (every pre-#2370 leader's wire
/// shape) decodes as per-instance semantics and re-encodes byte-identically;
/// an entry with neither or both keys fails closed.
#[test]
fn budget_semantics_is_stamped_and_validated_on_decode() {
    let current = ReplicatedCommand::new(Command::cancel_instance(42), 10);
    assert_eq!(current.budget_semantics, BUDGET_SEMANTICS_CALL_TREE);
    let json = serde_json::to_string(&current).unwrap();
    assert!(json.starts_with(r#"{"call_tree_command":"#), "{json}");
    assert!(!json.contains(r#""command":"#), "{json}");
    let decoded: ReplicatedCommand = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded.budget_semantics, BUDGET_SEMANTICS_CALL_TREE);
    assert!(current.approx_bytes() >= json.len() as u64);

    let legacy_line = r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1}"#;
    let legacy: ReplicatedCommand = serde_json::from_str(legacy_line).unwrap();
    assert_eq!(legacy.budget_semantics, BUDGET_SEMANTICS_PER_INSTANCE);
    assert_eq!(serde_json::to_string(&legacy).unwrap(), legacy_line);
    let mut stamped = legacy.clone();
    stamped.budget_semantics = BUDGET_SEMANTICS_CALL_TREE;
    assert!(stamped.approx_bytes() > legacy.approx_bytes());
    assert!(stamped.approx_bytes() >= serde_json::to_string(&stamped).unwrap().len() as u64);
    assert_eq!(
        budget_scope_for(legacy.budget_semantics),
        Some(nanobpmn_engine_core::BudgetScope::Instance)
    );
    assert_eq!(
        budget_scope_for(BUDGET_SEMANTICS_CURRENT),
        Some(nanobpmn_engine_core::BudgetScope::CallTree)
    );
    for bad in [
        r#"{"now":1}"#,
        r#"{"command":{"ResolveIncident":{"incident_key":7}},"call_tree_command":{"ResolveIncident":{"incident_key":7}},"now":1}"#,
    ] {
        assert!(
            serde_json::from_str::<ReplicatedCommand>(bad).is_err(),
            "must fail closed: {bad}"
        );
    }
    let mut unknown = legacy;
    unknown.budget_semantics = BUDGET_SEMANTICS_CURRENT + 1;
    assert!(
        serde_json::to_string(&unknown).is_err(),
        "never encodes a guessed shape"
    );
}

/// The previous release's (v0.15.0) replicated-entry decoder, verbatim
/// from `git show v0.15.0:server/crates/nano-server-raft/src/raft.rs`
/// (#2370 cross-release test). It ignores unknown fields and requires
/// `command`, which is exactly what the call-tree stamp relies on.
mod previous_release {
    use super::LegacyCommand;

    #[derive(serde::Deserialize)]
    #[allow(dead_code, reason = "verbatim previous-release wire shape")]
    pub(super) struct ReplicatedCommandWire {
        pub(super) command: LegacyCommand,
        pub(super) now: u64,
        #[serde(default)]
        pub(super) operation_reference: Option<i64>,
        #[serde(default)]
        pub(super) terminal_deadlines: std::collections::BTreeMap<nanobpmn_engine_core::Key, u64>,
        #[serde(default)]
        pub(super) remote_buffered_delivery: bool,
        #[serde(default)]
        pub(super) event_gateway_runtime: bool,
        #[serde(default)]
        pub(super) message_correlation_ack_v2: bool,
    }

    #[derive(serde::Deserialize)]
    pub(super) struct ReplicatedBatch {
        pub(super) items: Vec<ReplicatedCommandWire>,
    }
}

/// #2370 HEAD -> previous release: every entry a HEAD leader writes is
/// REJECTED by the previous release's decoder (fail closed), so an old
/// follower can never apply a call-tree entry with per-instance budgets.
/// Before the stamp moved into the command key this test was red: the old
/// decoder silently dropped an additive `budget_semantics` field.
#[test]
fn previous_release_decoder_rejects_every_head_entry() {
    for command in [
        Command::create_instance("chain-parent"),
        Command::cancel_instance(42),
        deploy_command(),
    ] {
        let batch = ReplicatedBatch::new(vec![ReplicatedCommand::new(command, 1)]);
        let bytes = serde_json::to_vec(&batch).unwrap();
        assert!(
            serde_json::from_slice::<previous_release::ReplicatedBatch>(&bytes).is_err(),
            "previous release must fail closed on {}",
            String::from_utf8_lossy(&bytes)
        );
    }
    // Previous release -> HEAD still works: a per-instance entry decodes on both.
    let mut legacy = ReplicatedCommand::new(Command::cancel_instance(42), 1);
    legacy.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
    let bytes = serde_json::to_vec(&ReplicatedBatch::new(vec![legacy])).unwrap();
    assert!(serde_json::from_slice::<previous_release::ReplicatedBatch>(&bytes).is_ok());
    assert!(serde_json::from_slice::<ReplicatedBatch>(&bytes).is_ok());
}

/// #1856 review: the batcher's size estimate counts the envelope deadline
/// map, and each entry's estimate is an upper bound on its real
/// serialized size, so a stamped batch cannot overshoot
/// `NANOBPMN_RAFT_MAX_ENTRY_BYTES` unnoticed.
#[test]
fn replicated_command_size_estimate_counts_terminal_deadlines() {
    let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
    assert_eq!(
        plain.approx_bytes(),
        plain.command.approx_bytes() + CALL_TREE_COMMAND_KEY_EXTRA_BYTES
    );
    let mut stamped = plain.clone();
    for k in 0..1_000u64 {
        stamped
            .terminal_deadlines
            .insert(u64::MAX - k, u64::MAX - k);
    }
    let wire = |c: &ReplicatedCommand| serde_json::to_string(c).unwrap().len() as u64;
    assert!(stamped.approx_bytes() - plain.approx_bytes() >= wire(&stamped) - wire(&plain));
    stamped.strip_terminal_deadlines();
    assert_eq!(stamped.approx_bytes(), plain.approx_bytes());
}

/// #1570: `ReplicatedCommand::terminal_deadlines` is additive on the wire:
/// omitted when empty (byte-identical to pre-#1570 entries), round-trips
/// when populated, and decodes as empty on legacy entries without the field.
#[test]
fn replicated_command_terminal_deadlines_is_additive_on_the_wire() {
    let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
    let plain_json = serde_json::to_string(&plain).unwrap();
    assert!(
        !plain_json.contains("terminal_deadlines"),
        "empty map omitted on wire: {plain_json}"
    );
    let decoded_plain: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
    assert!(decoded_plain.terminal_deadlines.is_empty());

    let mut stamped = plain;
    stamped.terminal_deadlines.insert(7, 12_345);
    stamped.terminal_deadlines.insert(9, 67_890);
    let stamped_json = serde_json::to_string(&stamped).unwrap();
    assert!(stamped_json.contains("terminal_deadlines"));
    let decoded: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
    assert_eq!(decoded.terminal_deadlines.get(&7), Some(&12_345));
    assert_eq!(decoded.terminal_deadlines.get(&9), Some(&67_890));
}

/// #1949: the remote-buffered-delivery stamp is additive on the wire — an
/// unstamped (or pre-#1949) entry carries no field and decodes as the
/// legacy local-only `false`; a stamped one round-trips, and the size
/// estimate never undercounts it.
#[test]
fn replicated_command_remote_buffered_delivery_is_additive_on_the_wire() {
    let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
    let plain_json = serde_json::to_string(&plain).unwrap();
    assert!(
        !plain_json.contains("remote_buffered_delivery"),
        "{plain_json}"
    );
    let decoded_plain: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
    assert!(!decoded_plain.remote_buffered_delivery);

    let mut stamped = plain.clone();
    stamped.enable_remote_buffered_delivery();
    let stamped_json = serde_json::to_string(&stamped).unwrap();
    let decoded: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
    assert!(decoded.remote_buffered_delivery);
    let extra = (stamped_json.len() - plain_json.len()) as u64;
    assert!(
        stamped.approx_bytes() - plain.approx_bytes() >= extra,
        "estimate undercounts the stamp ({extra} bytes)"
    );
}

/// #2004: the event-gateway-runtime stamp is additive on the wire — an
/// unstamped (or pre-#2004) entry carries no field and decodes as the
/// legacy `false`; a stamped one round-trips, and the size estimate never
/// undercounts it.
#[test]
fn replicated_command_event_gateway_runtime_is_additive_on_the_wire() {
    let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
    let plain_json = serde_json::to_string(&plain).unwrap();
    assert!(
        !plain_json.contains("event_gateway_runtime"),
        "{plain_json}"
    );
    let decoded_plain: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
    assert!(!decoded_plain.event_gateway_runtime);

    let mut stamped = plain.clone();
    stamped.enable_event_gateway_runtime();
    let stamped_json = serde_json::to_string(&stamped).unwrap();
    let decoded: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
    assert!(decoded.event_gateway_runtime);
    let extra = (stamped_json.len() - plain_json.len()) as u64;
    assert!(
        stamped.approx_bytes() - plain.approx_bytes() >= extra,
        "estimate undercounts the stamp ({extra} bytes)"
    );
}

/// #2037: the `message_correlation_ack_v2` envelope bit is additive on
/// the wire (omitted when off, absent decodes as off) and counted by the
/// batcher's size estimate.
#[test]
fn replicated_command_message_correlation_ack_v2_is_additive_on_the_wire() {
    let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
    let plain_json = serde_json::to_string(&plain).unwrap();
    assert!(
        !plain_json.contains("message_correlation_ack_v2"),
        "{plain_json}"
    );
    let decoded_plain: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
    assert!(!decoded_plain.message_correlation_ack_v2);

    let mut stamped = plain.clone();
    stamped.enable_message_correlation_ack_v2();
    let stamped_json = serde_json::to_string(&stamped).unwrap();
    let decoded: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
    assert!(decoded.message_correlation_ack_v2);
    let extra = (stamped_json.len() - plain_json.len()) as u64;
    assert!(
        stamped.approx_bytes() - plain.approx_bytes() >= extra,
        "estimate undercounts the stamp ({extra} bytes)"
    );
}

/// #2244: a deployment's resource metadata is resolved in the SAME engine
/// turn as its apply and returned with the proposal's result. Concurrent
/// redeploys of one process id (which the batcher may coalesce into one
/// entry, and which a new leader after a failover may apply between a
/// deploy's apply and a later read-back) must each report THEIR OWN
/// `(key, version)` — never a sibling's. A post-apply read of state (the
/// pre-#2244 shape) reports only the latest version for all of them.
#[tokio::test]
async fn concurrent_redeploys_each_resolve_their_own_metadata() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = Arc::new(
        RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
            .await
            .expect("bootstrap single-voter raft"),
    );
    // Distinct content per deploy so every one mints a new version.
    let bundle = |i: usize| {
        let proc = ProcessBuilder::new("p")
            .start_event("s")
            .end_event(format!("e{i}"))
            .connect("s", format!("e{i}"))
            .build()
            .expect("valid process");
        Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle {
            processes: vec![proc],
            decisions: Vec::new(),
            forms: Vec::new(),
            resources: Vec::new(),
        })
    };
    const N: usize = 8;
    let mut tasks = Vec::with_capacity(N);
    for i in 0..N {
        let part = part.clone();
        let command = bundle(i);
        tasks.push(tokio::spawn(async move {
            part.propose_result(command, 100).await
        }));
    }
    let mut versions = BTreeSet::new();
    for t in tasks {
        let item = t.await.expect("join").expect("propose");
        assert!(item.error.is_none(), "deploy rejected: {:?}", item.error);
        let (own_key, own_version) = item
            .events
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    version,
                    ..
                } => Some((*process_definition_key, *version)),
                _ => None,
            })
            .expect("each distinct deploy mints a version");
        let resolution = item.deployment.expect("deploy carries its resolution");
        assert_eq!(
            resolution.processes,
            vec![("p".to_string(), own_key, own_version)],
            "resolution must be the deploy's own, not a concurrent sibling's"
        );
        versions.insert(own_version);
    }
    assert_eq!(versions.len(), N, "every deploy minted a distinct version");
    // The pre-#2244 post-apply read would have reported the latest version
    // for every deploy — the mixing this guards against.
    let latest = engine
        .with(|j| j.state().processes.get("p").map(|d| d.version))
        .await;
    assert_eq!(latest, versions.last().copied());

    // An idempotent redeploy emits no definition event yet still resolves
    // to the existing (latest) metadata, atomically.
    // Concurrent proposals need not apply in task-index order, so first
    // establish a known latest bundle sequentially, then redeploy it.
    let known = part.propose_result(bundle(N), 150).await.expect("propose");
    let known_resolution = known.deployment.expect("resolution");
    assert!(
        known
            .events
            .iter()
            .any(|e| matches!(e, Event::ProcessDeployed { .. }))
    );
    let again = part.propose_result(bundle(N), 200).await.expect("propose");
    assert!(
        !again
            .events
            .iter()
            .any(|e| matches!(e, Event::ProcessDeployed { .. })),
        "identical redeploy must be idempotent"
    );
    assert_eq!(again.deployment.expect("resolution"), known_resolution);
    // A non-deployment command carries no resolution.
    let other = part
        .propose_result(Command::create_instance("p"), 300)
        .await
        .expect("propose");
    assert!(other.deployment.is_none());
}

/// #4136: a thrown error is attributed to the process its job has WHEN THE
/// ERROR APPLIES. A `pa` -> `pb` migration ordered just before it (here in the
/// same log entry) makes it `pb`'s: a read before the proposal would
/// still say `pa` and show the error to `pa`'s readers.
#[tokio::test]
async fn a_thrown_error_is_attributed_to_the_process_it_applied_under() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
        .await
        .expect("bootstrap single-voter raft");
    let mut target = 0;
    for id in ["pa", "pb"] {
        let process = ProcessBuilder::new(id)
            .start_event("s")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .expect("valid process");
        let bundle = nanobpmn_engine_core::DeploymentBundle {
            processes: vec![process],
            decisions: Vec::new(),
            forms: Vec::new(),
            resources: Vec::new(),
        };
        let item = part
            .propose_result(Command::DeployBundle(bundle), 1)
            .await
            .expect("deploy");
        target = item.deployment.expect("resolution").processes[0].1;
    }
    let created = part
        .propose_result(Command::create_instance("pa"), 2)
        .await
        .expect("create");
    assert!(created.error.is_none(), "{:?}", created.error);
    assert!(created.job_error.is_none(), "only a thrown error has one");
    part.propose_result(Command::activate_jobs("work", "w", 1, 60_000, 3), 3)
        .await
        .expect("activate");
    let (instance, job) = engine
        .with(|j| {
            let job = j.state().jobs.values().next().expect("a job");
            (job.instance_key, job.key)
        })
        .await;
    // One entry, so the order is fixed: the migration applies first.
    let batch = ReplicatedBatch::new(vec![
        ReplicatedCommand::new(
            Command::migrate_instance(instance, target, vec![("t".into(), "t".into())]),
            4,
        ),
        ReplicatedCommand::new(Command::throw_job_error(job, "E", "m"), 4),
    ]);
    let mut items = part
        .raft
        .client_write(batch)
        .await
        .expect("write")
        .data
        .items;
    let thrown = items.pop().expect("the throw's result");
    let migrated = items.pop().expect("the migration's result");
    assert!(migrated.error.is_none(), "{:?}", migrated.error);
    assert!(thrown.error.is_none(), "{:?}", thrown.error);
    let meta = thrown.job_error.expect("the thrown error's job");
    assert_eq!(meta.process_id.as_deref(), Some("pb"));
    assert_eq!(meta.job_type, "work");
    // A rejected throw settled no job.
    let again = part
        .propose_result(Command::throw_job_error(job, "E", "m"), 5)
        .await
        .expect("propose");
    assert!(again.error.is_some());
    assert!(again.job_error.is_none());
}

/// #1570: proposing `CancelInstance` through `RaftPartition::propose`
/// stamps the leader's soft-job deadline onto the replicated entry so the
/// committed `Event::JobCanceled` carries the real lock deadline.
#[tokio::test]
async fn raft_propose_cancel_instance_stamps_soft_job_deadline() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
        .await
        .expect("bootstrap single-voter raft");

    let proc = ProcessBuilder::new("soft_cancel")
        .start_event("s")
        .service_task("t", "work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    part.propose(Command::DeployProcess(proc), 100)
        .await
        .expect("deploy");
    let created = part
        .propose(Command::create_instance("soft_cancel"), 200)
        .await
        .expect("create");
    let instance_key = created
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("instance created");

    // Leader-local (soft) activation — never replicated.
    let job_key = engine
        .with(|journal| {
            let activated = journal.activate_jobs("work", "w1", 1, 5_000, 300);
            assert_eq!(activated.len(), 1);
            activated[0].key
        })
        .await;

    let canceled = part
        .propose(Command::cancel_instance(instance_key), 400)
        .await
        .expect("cancel");
    let recorded_deadline = canceled.iter().find_map(|e| match e {
        Event::JobCanceled {
            job_key: k,
            deadline,
            ..
        } if *k == job_key => Some(*deadline),
        _ => None,
    });
    assert_eq!(
        recorded_deadline,
        Some(Some(5_300)),
        "leader-stamped soft-job deadline must survive Raft propose/apply"
    );

    part.raft.shutdown().await.expect("clean shutdown");
}

#[test]
fn engine_error_status_maps_by_key_mutation_rejections() {
    // #1306: the single source of truth that lets every durable by-key
    // mutation routed through `apply_partition_command` surface the SAME HTTP
    // status whether it was applied directly or replicated through Raft.
    use nanobpmn_engine_core::EngineError as E;
    let cases: &[(E, u16)] = &[
        (E::InstanceNotFound { instance_key: 1 }, 404),
        (
            E::InstanceTransitionInvalid {
                instance_key: 1,
                from: "Terminated",
                to: "Suspended",
            },
            409,
        ),
        (E::IncidentNotFound { incident_key: 1 }, 404),
        (
            E::IncidentNotResolvable {
                incident_key: 1,
                reason: "no retries".into(),
            },
            409,
        ),
        (E::ScopeNotFound { scope_key: 1 }, 400),
        (E::UserTaskNotFound { user_task_key: 1 }, 404),
        (E::UserTaskNotActive { user_task_key: 1 }, 409),
        (E::UserTaskAlreadyAssigned { user_task_key: 1 }, 409),
        (
            E::AdHocSubProcessNotFound {
                ad_hoc_instance_key: 1,
            },
            404,
        ),
        (
            E::AdHocUnknownElement {
                instance_key: 1,
                element_id: "x".into(),
            },
            404,
        ),
        (
            E::AdHocNoActivationTargets {
                ad_hoc_instance_key: 1,
            },
            400,
        ),
        (
            E::TargetProcessDefinitionNotFound {
                process_definition_key: 1,
            },
            404,
        ),
        (
            E::MappingSourceElementNotFound {
                instance_key: 1,
                element_id: "a".into(),
            },
            400,
        ),
        (
            E::UnsupportedMigration {
                instance_key: 1,
                element_id: "e".into(),
                reason: "x".into(),
            },
            409,
        ),
        // Open-parallel/inclusive-join migration rejections (deadlock /
        // early-fire): centralizing the mapping here must not drop the
        // coverage the deleted `open_parallel_join_rejections_are_conflicts`
        // test gave these two variants.
        (
            E::MigratedParallelJoinArityChanged {
                instance_key: 1,
                source_element_id: "a".into(),
                target_element_id: "b".into(),
                source_incoming_count: 2,
                target_incoming_count: 3,
            },
            409,
        ),
        (
            E::MigratedJoinFlowMissing {
                instance_key: 1,
                source_element_id: "a".into(),
                target_element_id: "b".into(),
                flow_source_element_id: "c".into(),
                flow_ordinal: 0,
            },
            409,
        ),
        (
            E::MigratedGatewayRouteMissing {
                instance_key: 1,
                source_element_id: "a".into(),
                target_element_id: "b".into(),
                flow_index: 0,
            },
            409,
        ),
    ];
    for (err, want) in cases {
        assert_eq!(
            engine_error_status(err).0,
            *want,
            "{err:?} must map to {want}"
        );
    }
}

#[test]
fn engine_error_status_maps_modify_migrate_rejections() {
    // #1374: every modification / migration rejection the engine surface
    // defines maps to its Zeebe status class here, once — never the 500
    // fallback.
    use nanobpmn_engine_core::EngineError as E;
    let pid = || "p".to_string();
    let cases: Vec<(E, u16)> = vec![
        (
            E::ElementNotFound {
                instance_key: 1,
                element_id: "x".into(),
            },
            400,
        ),
        (
            E::ElementInstanceNotFound {
                instance_key: 1,
                element_instance_key: 2,
            },
            400,
        ),
        (
            E::ModificationInstructionNotYetSupported {
                instance_key: 1,
                instruction: "move_instructions",
            },
            400,
        ),
        (
            E::ModificationInstructionInvalid {
                instance_key: 1,
                process_id: pid(),
                reason: "r".into(),
            },
            400,
        ),
        (
            E::AmbiguousFlowScope {
                instance_key: 1,
                process_id: pid(),
                element_id: "x".into(),
            },
            400,
        ),
        (
            E::AncestorScopeNotFound {
                instance_key: 1,
                process_id: pid(),
                ancestor_element_instance_key: 9,
            },
            400,
        ),
        (
            E::AncestorNotAnAncestor {
                instance_key: 1,
                process_id: pid(),
                element_id: "x".into(),
                ancestor_element_instance_key: 9,
            },
            400,
        ),
        (
            E::ElementNotActivatable {
                instance_key: 1,
                process_id: pid(),
                element_id: "x".into(),
                reason: "r".into(),
            },
            400,
        ),
        (
            E::InstanceNotActive {
                instance_key: 1,
                process_id: pid(),
                state: "SUSPENDED",
            },
            409,
        ),
        (
            E::MigrationFlowScopeChanged {
                instance_key: 1,
                element_id: "x".into(),
                source_flow_scope_id: None,
                target_flow_scope_id: Some("sub".into()),
            },
            409,
        ),
        (
            E::MigrationMultiInstanceMismatch {
                instance_key: 1,
                source_element_id: "a".into(),
                source_element_type: "MULTI_INSTANCE_BODY".into(),
                target_element_id: "b".into(),
                target_element_type: "SERVICE_TASK".into(),
            },
            409,
        ),
        (
            E::MigrationLoopCharacteristicsChanged {
                instance_key: 1,
                source_element_id: "a".into(),
                target_element_id: "b".into(),
            },
            409,
        ),
        (
            E::MigrationCatchEventDetached {
                instance_key: 1,
                element_id: "a".into(),
                target_element_id: "b".into(),
                catch_event_id: "t1".into(),
                target_catch_event_id: "t2".into(),
            },
            409,
        ),
        (
            E::MigrationCatchEventsMerged {
                instance_key: 1,
                element_id: "a".into(),
                target_catch_event_id: "t2".into(),
                source_catch_event_ids: vec!["t1".into(), "t1b".into()],
            },
            409,
        ),
        (
            E::MigrationCompensationBoundaryTypeChanged {
                instance_key: 1,
                process_id: "p".into(),
                source_boundary_id: "b1".into(),
                target_boundary_id: "b2".into(),
                target_event_type: "TIMER",
            },
            400,
        ),
        (
            E::MigrationCompensationFlowScopeChanged {
                instance_key: 1,
                process_id: "p".into(),
                source_flow_scope_id: "p".into(),
                target_flow_scope_id: "sub".into(),
            },
            409,
        ),
        (
            E::MigrationCatchEventSubscriptionFailed {
                instance_key: 1,
                element_id: "a".into(),
                target_element_id: "b".into(),
                reason: "boom".into(),
            },
            409,
        ),
        (
            E::StartEventExpressionInvalid {
                process_id: "p".into(),
                element_id: "s".into(),
                reason: "boom".into(),
            },
            400,
        ),
        (
            E::InvalidProcessModel {
                process_id: "p".into(),
                reason: "boom".into(),
            },
            400,
        ),
    ];
    for (err, want) in cases {
        let (got, msg) = engine_error_status(&err);
        assert_eq!(got, want, "{err:?} -> {got} ({msg})");
        assert_eq!(msg, err.to_string());
    }
}

#[test]
fn engine_error_status_for_command_preserves_complete_job_adhoc_contract() {
    // #1308: `AdHocUnknownElement` is status-polymorphic across endpoints —
    // 404 for `ActivateAdHocActivities` (an unknown container/element is
    // "not found"), but 400 for `CompleteJob` (the agentic completion
    // referenced an unknown activation target — invalid data). The shared
    // command-agnostic `engine_error_status` cannot serve both, so the
    // replicated apply path keys the mapping on the command kind. Without
    // this, a replicated `CompleteJob` hitting `AdHocUnknownElement` is
    // mis-reported as 404 "job not found", falsely claiming the job is
    // missing — the exact divergence from the non-Raft direct contract.
    use nanobpmn_engine_core::EngineError as E;

    let adhoc_unknown = E::AdHocUnknownElement {
        instance_key: 1,
        element_id: "x".into(),
    };
    // Default / ActivateAdHocActivities contract: 404.
    assert_eq!(engine_error_status(&adhoc_unknown).0, 404);
    assert_eq!(
        engine_error_status_for("activate_ad_hoc_sub_process_activities", &adhoc_unknown).0,
        404,
    );
    // CompleteJob contract: 400 (invalid data), matching `complete_job_impl`.
    assert_eq!(
        engine_error_status_for("complete_job", &adhoc_unknown).0,
        400
    );

    // The rest of the `CompleteJob` ad-hoc / business-id direct contract the
    // shared mapping would otherwise drop to 500 (unmapped) or mis-route.
    let complete_job_cases: &[(E, u16)] = &[
        (E::AdHocActivateWithCompletion { job_key: 1 }, 400),
        (E::BusinessIdInvalid { chars: 0 }, 400),
        (E::BusinessIdOnChildInstance { instance_key: 1 }, 409),
        (E::BusinessIdAlreadyAssigned { instance_key: 1 }, 409),
    ];
    for (err, want) in complete_job_cases {
        assert_eq!(
            engine_error_status_for("complete_job", err).0,
            *want,
            "complete_job {err:?} must map to {want}"
        );
    }

    // A command-kind-agnostic error (e.g. `JobNotFound`) is unaffected by the
    // override and still maps identically through both functions.
    let job_not_found = E::JobNotFound { job_key: 7 };
    assert_eq!(
        engine_error_status_for("complete_job", &job_not_found).0,
        engine_error_status(&job_not_found).0,
    );
}

#[test]
fn only_a_lease_expired_forward_is_retried_on_the_same_node() {
    use openraft::errors::{ForwardReason, ForwardToLeader};
    let lease: RaftError<RaftConfig, ClientWriteError<RaftConfig>> =
        RaftError::APIError(ClientWriteError::ForwardToLeader(
            ForwardToLeader::empty().with_reason(ForwardReason::LeaseExpired),
        ));
    assert!(is_lease_expired(&lease));
    let redirect: RaftError<RaftConfig, ClientWriteError<RaftConfig>> =
        RaftError::APIError(ClientWriteError::ForwardToLeader(ForwardToLeader::empty()));
    assert!(!is_lease_expired(&redirect));
}

/// #5306: a new leader has no lease until its first heartbeat round lands. A
/// membership change that arrives earlier waits for it, as a write does. Only a
/// real redirect is returned at once.
#[tokio::test]
async fn a_membership_change_waits_for_the_lease_of_a_new_leader() {
    use openraft::errors::{ForwardReason, ForwardToLeader};
    for (reason, retried) in [
        (ForwardReason::LeaseExpired, true),
        (ForwardReason::NotLeader, false),
        (ForwardReason::LeadershipTransfer, false),
    ] {
        let mut calls = 0;
        let changed = retry_while_leader_log_uncommitted::<RaftConfig, _, _, _>(|| {
            calls += 1;
            let first = calls == 1;
            async move {
                if first {
                    let refused = ForwardToLeader::empty().with_reason(reason);
                    return Err(RaftError::APIError(ClientWriteError::ForwardToLeader(
                        refused,
                    )));
                }
                Ok(())
            }
        })
        .await;
        assert_eq!(changed.is_ok(), retried, "{reason:?}: {changed:?}");
    }
}

#[test]
fn propose_error_classifies_forward_to_leader_as_retryable_leader() {
    // #1306: a non-leader `client_write` surfaces openraft's `ForwardToLeader`,
    // which `from_client_write` must classify as the retryable
    // `ProposeError::Leader` (→ HTTP 503) — not collapse to `Other` (→ 500).
    // This guards the classification the forwarded-503 contract relies on.
    use openraft::errors::{ClientWriteError, ForwardToLeader, RaftError};

    let fwd = RaftError::APIError(ClientWriteError::ForwardToLeader(ForwardToLeader {
        leader_id: Some(2),
        leader_node: Some(BasicNode {
            addr: "127.0.0.1:9002".into(),
        }),
        reason: Default::default(),
    }));
    assert!(
        matches!(ProposeError::from_client_write(fwd), ProposeError::Leader),
        "ForwardToLeader must classify as the retryable Leader variant"
    );

    // A leadership hint with no known leader is still a leadership race.
    let fwd_no_leader = RaftError::APIError(ClientWriteError::<RaftConfig>::ForwardToLeader(
        ForwardToLeader {
            leader_id: None,
            leader_node: None,
            reason: Default::default(),
        },
    ));
    assert!(
        matches!(
            ProposeError::from_client_write(fwd_no_leader),
            ProposeError::Leader
        ),
        "ForwardToLeader with no leader hint must still classify as Leader"
    );

    // A non-leader fatal error (a change-membership conflict) is NOT a
    // leadership race: it must fall to `Other`, not be mislabeled retryable.
    use openraft::errors::{ChangeMembershipError, InProgress};
    let fatal = RaftError::APIError(ClientWriteError::<RaftConfig>::from(
        ChangeMembershipError::InProgress(InProgress {
            committed: None,
            membership_log_id: None,
        }),
    ));
    assert!(
        matches!(
            ProposeError::from_client_write(fatal),
            ProposeError::Other(_)
        ),
        "a non-ForwardToLeader error must classify as Other, not Leader"
    );
}

/// #3404 review: the governor reads the (log-scanning) tail bytes only when
/// they can change the decision, and the precheck agrees with `should_compact`
/// whenever it answers on its own.
#[test]
fn compaction_precheck_scans_only_when_the_tail_bytes_can_decide() {
    use super::registry::{CompactionPrecheck as P, compaction_precheck};
    let t = 1_000;
    // Fully snapshotted: skip, whatever the bytes or quiescence.
    assert_eq!(
        compaction_precheck(100, 100, i64::MAX, t, Some(100)),
        P::Skip
    );
    // Quiescent with a tail: trigger without scanning.
    assert_eq!(compaction_precheck(200, 100, 0, t, Some(200)), P::Trigger);
    // Byte trigger disabled: no scan.
    assert_eq!(
        compaction_precheck(200, 100, i64::MAX, 0, Some(150)),
        P::Skip
    );
    // Whole live log under the threshold: the tail cannot reach it, no scan.
    assert_eq!(compaction_precheck(200, 100, t - 1, t, Some(150)), P::Skip);
    // Whole log at/over the threshold, not quiescent: scan the tail.
    assert_eq!(compaction_precheck(200, 100, t, t, None), P::ReadTailBytes);
    // Exhaustive agreement over a small grid: whenever the precheck answers,
    // `should_compact` with any tail <= total gives the same answer.
    for applied in 0..4u64 {
        for snap in 0..4u64 {
            for total in 0..4i64 {
                for thresh in 0..4i64 {
                    for prev in [None, Some(0), Some(1), Some(2), Some(3)] {
                        let pre = compaction_precheck(applied, snap, total, thresh, prev);
                        for tail in 0..=total {
                            let full = should_compact(applied, snap, tail, thresh, prev);
                            match pre {
                                P::Skip => assert!(!full),
                                P::Trigger => assert!(full),
                                P::ReadTailBytes => {}
                            }
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn should_compact_only_with_unsnapshotted_tail() {
    let thresh = 128 * 1024 * 1024;
    // Fully snapshotted -> never compact, even if quiescent or over bytes.
    assert!(!should_compact(100, 100, thresh + 1, thresh, Some(100)));
    // Un-snapshotted tail + over byte threshold -> compact (byte cadence).
    assert!(should_compact(200, 100, thresh, thresh, None));
    // Under byte threshold but not quiescent (applied advanced) -> hold.
    assert!(!should_compact(200, 100, thresh - 1, thresh, Some(150)));
    // Quiescent (applied unchanged since last tick) with a tail -> compact.
    assert!(should_compact(200, 100, 0, thresh, Some(200)));
    // First observation (no prior) under threshold, not quiescent -> hold.
    assert!(!should_compact(200, 100, 0, thresh, None));
    // Byte threshold disabled (0): only quiescence triggers.
    assert!(!should_compact(200, 100, i64::MAX, 0, Some(150)));
    assert!(should_compact(200, 100, i64::MAX, 0, Some(200)));
}

#[test]
fn reap_superseded_snapshots_removes_stale_artifacts_and_keeps_current() {
    // #1488: the prompt-reaping helper. A snapshot dir holding the current
    // snapshot plus the stale shapes a real replica accrues — an un-tagged
    // pre-#1473 file, a predecessor-generation file, a same-generation
    // orphan — must be reduced to just the current file, while the durable
    // pointer and foreign files survive.
    let dir = std::env::temp_dir().join(format!(
        "nano-reap-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&dir).expect("create snapshot dir");
    let keep = dir.join("snap-installed-g3-9.bin");
    let stale = [
        dir.join("snap-7.bin"),              // pre-#1473 un-tagged
        dir.join("snap-g1-3.bin"),           // predecessor generation
        dir.join("snap-installed-g2-8.bin"), // superseded install
        dir.join("snap-g3-8.bin"),           // same-generation orphan
    ];
    for path in stale.iter().chain(std::iter::once(&keep)) {
        std::fs::write(path, b"snapshot-bytes").expect("write snapshot file");
    }
    let ptr = dir.join("current-snapshot.json");
    std::fs::write(&ptr, b"{}").expect("write pointer");
    let foreign = dir.join("notes.txt");
    std::fs::write(&foreign, b"not ours").expect("write foreign file");
    let incoming = dir.join(format!("incoming-{}-0.tmp", std::process::id()));
    std::fs::write(&incoming, b"partial").expect("write in-flight partial");

    let in_flight = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
    // A file a concurrent build is still writing (registered in flight)
    // must survive the reap; once its guard drops it is reapable again.
    let building = dir.join("snap-g3-10.bin");
    std::fs::write(&building, b"partial build").expect("write in-flight build");
    let guard = InFlightSnapshot::register(&in_flight, &building);
    // The streaming writer's `.tmp` staging file (snapstream.rs renames it
    // into place) is registered alongside its final path and must likewise
    // survive the reap — it matches the `snap-` prefix, so an unregistered
    // one would be deleted out from under the writer's reopen/rename.
    let staging = dir.join("snap-g3-10.tmp");
    std::fs::write(&staging, b"partial build staging").expect("write staging file");
    let staging_guard = InFlightSnapshot::register(&in_flight, &staging);
    // Likewise an install's promoted-but-unpublished file.
    let promoted = dir.join("snap-installed-g3-11.bin");
    std::fs::write(&promoted, b"promoted").expect("write promoted install");
    let promoted_guard = InFlightSnapshot::register(&in_flight, &promoted);

    reap_superseded_snapshots(&dir, &keep, &in_flight, 0, 0);
    assert!(building.exists(), "an in-flight build is never reaped");
    assert!(
        staging.exists(),
        "an in-flight build's .tmp staging file is never reaped"
    );
    assert!(promoted.exists(), "an unpublished install is never reaped");
    drop(guard);
    drop(staging_guard);
    drop(promoted_guard);
    assert!(
        in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "guards deregister on drop"
    );
    reap_superseded_snapshots(&dir, &keep, &in_flight, 0, 0);
    assert!(
        !building.exists(),
        "a superseded build is reaped once published"
    );
    assert!(
        !staging.exists(),
        "a leftover .tmp staging file is reaped once its guard drops"
    );
    assert!(
        !promoted.exists(),
        "a superseded install is reaped once published"
    );

    assert!(keep.exists(), "the current snapshot survives");
    for path in &stale {
        assert!(!path.exists(), "stale artifact reaped: {path:?}");
    }
    assert!(ptr.exists(), "the durable pointer is never reaped");
    assert!(foreign.exists(), "a foreign file is never reaped");
    assert!(
        incoming.exists(),
        "an in-flight receive is never reaped out from under openraft"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_build_reap_never_deletes_a_concurrently_published_install() {
    // #1488 review regression for the interleaving: a local build's sweep
    // runs while a follower install has published and returned (dropping
    // its in-flight guard); the build's `keep` names only its OWN file, so
    // without the per-partition snapshot publication lock the sweep deletes
    // the install's file even though `current-snapshot.json` references it
    // — leaving recovery without that snapshot after the covered log is
    // purged. The test drives the exact interleaving deterministically: a
    // barrier parks the build just BEFORE it takes the publication lock,
    // the install publishes and returns (dropping its guard), and only
    // then is the build released into its publish+sweep.
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    engine
        .with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy applies")
                .1
                .blocking_wait();
        })
        .await;
    let mut sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
    let dir = sm.snapshot_dir().to_path_buf();

    // The install's snapshot body comes from a throwaway builder on the
    // same engine; its published file is the stale artifact the racing
    // sweep later reaps.
    let mut donor_builder = sm.get_snapshot_builder().await;
    let mut donor = donor_builder.build_snapshot().await.expect("donor build");
    let donor_meta = donor.meta.clone();
    let mut donor_bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        donor
            .snapshot
            .read_to_end(&mut donor_bytes)
            .await
            .expect("read donor snapshot");
    }
    let donor_file = sm
        .current_snapshot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|s| s.path().to_path_buf())
        .expect("the donor build published");
    assert!(
        donor_file.exists(),
        "the donor snapshot is on disk before the race"
    );

    // The build's member is constructed BEFORE the receive starts: a
    // continuation member (shares the receive epoch — recv_idx and the
    // in-flight set — so a later receive is registered for it too), so its
    // construction sweep runs on a dir with no live incoming file.
    let build_engine = engine.clone();
    let build_member = Arc::new(
        sm.new_continuation_for_test(build_engine)
            .expect("continuation snapshot dir"),
    );

    // The receive starts now — registered in flight on the shared set, so
    // the build's publish sweep below cannot delete it mid-stream (the
    // second regression this round covers).
    let mut received = sm
        .begin_receiving_snapshot()
        .await
        .expect("begin receiving snapshot");
    {
        use tokio::io::AsyncWriteExt;
        received
            .write_all(&donor_bytes)
            .await
            .expect("write snapshot body");
        received.flush().await.expect("flush snapshot body");
    }

    // The racing build: parks at the barrier just before its publish.
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let build_barrier = Arc::clone(&barrier);
    let build = tokio::spawn(async move {
        let mut sm = build_member;
        let mut builder = sm.get_snapshot_builder().await;
        builder.set_test_writer_barrier(build_barrier);
        builder.build_snapshot().await.expect("racing build");
        sm
    });

    // The install publishes and returns while the build is parked before
    // its own publish. Its adoption is skipped: this replica shares the
    // engine whose state the snapshot was captured from, and the
    // checkpoint permit the adoption would take is held by the paused
    // build's own capture path — the race under test is the PUBLISH side
    // (pointer + reap), which runs in full.
    let install_sm = sm.clone();
    let install_meta = donor_meta.clone();
    let install = tokio::spawn(async move {
        install_sm
            .install_snapshot_skip_adoption_for_test(&install_meta, received)
            .await
            .expect("install snapshot");
        install_sm
    });
    let install_sm = install.await.expect("install task");
    let installed = install_sm
        .current_snapshot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|s| s.path().to_path_buf())
        .expect("the install published a current snapshot");
    assert!(
        installed.exists(),
        "the installed snapshot is on disk before the build's sweep"
    );
    assert!(
        !install_sm
            .in_flight_snapshots()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&installed),
        "the install's in-flight guard dropped when it returned"
    );

    // Release the build into its publish+sweep: the exact interleaving
    // that used to delete the published install — the build's `keep`
    // names only its own file and the install's guard is gone, so only
    // the publication lock (which serializes the install's publish with
    // this sweep) keeps the pointer's file alive.
    barrier.wait().await;
    let build_sm = build.await.expect("build task");

    // The build is newer, so it wins the pointer; the install's file is
    // reaped as superseded. The invariant under test: the pointer names
    // the build's file and that file is physically present — recovery
    // never references a reaped file.
    let ptr = read_snapshot_ptr(&dir).expect("a durable pointer is published");
    let build_file = build_sm
        .current_snapshot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|s| s.path().to_path_buf())
        .expect("the build published");
    assert_eq!(
        ptr.path(),
        build_file,
        "the durable pointer names the newer build's snapshot"
    );
    assert!(
        ptr.path().exists(),
        "the pointer's snapshot file survives every reap"
    );
    assert!(
        !installed.exists(),
        "the superseded install is reaped once the newer build publishes"
    );
    assert!(
        !donor_file.exists(),
        "the superseded donor snapshot is reaped"
    );
}

/// Shared fixture for the publication-race regressions (#1488 review): a
/// replica with a published donor snapshot, a continuation member to run
/// the racing build on, and a received (not yet installed) copy of the
/// donor body.
async fn publication_race_fixture() -> (
    Arc<PartitionStateMachine>,
    PathBuf,
    SnapshotMeta,
    Arc<PartitionStateMachine>,
    SnapshotFile,
) {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    engine
        .with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy applies")
                .1
                .blocking_wait();
        })
        .await;
    let mut sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
    let dir = sm.snapshot_dir().to_path_buf();
    let mut donor_builder = sm.get_snapshot_builder().await;
    let mut donor = donor_builder.build_snapshot().await.expect("donor build");
    let donor_meta = donor.meta.clone();
    let mut donor_bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        donor
            .snapshot
            .read_to_end(&mut donor_bytes)
            .await
            .expect("read donor snapshot");
    }
    let build_member = Arc::new(
        sm.new_continuation_for_test(engine)
            .expect("continuation snapshot dir"),
    );
    let mut received = sm
        .begin_receiving_snapshot()
        .await
        .expect("begin receiving snapshot");
    {
        use tokio::io::AsyncWriteExt;
        received
            .write_all(&donor_bytes)
            .await
            .expect("write snapshot body");
        received.flush().await.expect("flush snapshot body");
    }
    (sm, dir, donor_meta, build_member, received)
}

#[tokio::test]
async fn a_competing_publisher_waits_for_the_publication_lock() {
    // #1488 review regression: park a build INSIDE the publication lock
    // (pointer + cache published, reap not yet run) and prove a concurrent
    // install cannot publish until the build releases the lock. Removing
    // either `snapshot_publish_lock` acquisition makes the install finish
    // inside the window and fails this test.
    let (sm, dir, donor_meta, build_member, received) = publication_race_fixture().await;
    let reached = Arc::new(tokio::sync::Barrier::new(2));
    let release = Arc::new(tokio::sync::Barrier::new(2));
    let (b_reached, b_release) = (Arc::clone(&reached), Arc::clone(&release));
    let build = tokio::spawn(async move {
        let mut sm = build_member;
        let mut builder = sm.get_snapshot_builder().await;
        builder.set_test_publish_barrier(b_reached, b_release);
        builder.build_snapshot().await.expect("racing build");
        sm
    });
    reached.wait().await;

    let install_sm = sm.clone();
    let install = tokio::spawn(async move {
        install_sm
            .install_snapshot_skip_adoption_for_test(&donor_meta, received)
            .await
            .expect("install snapshot");
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        !install.is_finished(),
        "the install must not publish while the build holds the publication lock"
    );
    release.wait().await;
    let _build_sm = build.await.expect("build task");
    install.await.expect("install task");

    let ptr = read_snapshot_ptr(&dir).expect("a durable pointer is published");
    assert!(
        ptr.path().exists(),
        "the pointer's snapshot file survives every reap"
    );
}

/// Serves the current snapshot while `publish` replaces it, just before the
/// body is opened. The publisher gets time to unlink the replaced body; if the
/// serve makes it wait, the serve goes on and the publisher finishes after it.
async fn serve_while_publishing(
    sm: &mut Arc<PartitionStateMachine>,
    publish: impl std::future::Future<Output = ()> + Send + 'static,
) {
    let old = sm
        .current_snapshot()
        .lock()
        .unwrap()
        .as_ref()
        .expect("a published snapshot")
        .path()
        .to_path_buf();
    let (replaced_tx, replaced_rx) = std::sync::mpsc::channel();
    let body = old.clone();
    sm.before_next_snapshot_replacement(move || {
        replaced_tx.send(body.exists()).ok();
    });
    let runtime = tokio::runtime::Handle::current();
    let (publisher_tx, publisher_rx) = std::sync::mpsc::channel();
    sm.before_next_snapshot_open(move || {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let publisher = runtime.spawn(async move {
            publish.await;
            done_tx.send(()).ok();
        });
        done_rx
            .recv_timeout(std::time::Duration::from_millis(500))
            .ok();
        publisher_tx.send(publisher).ok();
    });
    let served = sm.get_current_snapshot().await;
    let mut served = served
        .expect("a replaced snapshot must not fail the read: openraft stops the core on it")
        .expect("a current snapshot");
    let mut body = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut served.snapshot, &mut body)
        .await
        .expect("read the served body");
    assert!(!body.is_empty(), "the served body is readable");
    publisher_rx
        .recv()
        .expect("the publisher ran")
        .await
        .expect("publisher task");
    assert!(
        replaced_rx.recv().expect("the snapshot was replaced"),
        "a body is unlinked only after it is no longer the current one"
    );
    assert!(!old.exists(), "the publisher replaced the served snapshot");
}

/// #4943: a leader serves its snapshot to a returning member while a build
/// publishes a newer one and unlinks the served body.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serving_a_snapshot_survives_a_build_that_replaces_it() {
    let (mut sm, _dir, _meta, _build_member, _received) = publication_race_fixture().await;
    let mut builder = sm.get_snapshot_builder().await;
    serve_while_publishing(&mut sm, async move {
        builder.build_snapshot().await.expect("racing build");
    })
    .await;
}

/// #4943: the same for an install, which also reaps every superseded body.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serving_a_snapshot_survives_an_install_that_replaces_it() {
    let (mut sm, _dir, donor_meta, _build_member, received) = publication_race_fixture().await;
    let installer = sm.clone();
    serve_while_publishing(&mut sm, async move {
        installer
            .install_snapshot_skip_adoption_for_test(&donor_meta, received)
            .await
            .expect("racing install");
    })
    .await;
}

/// #1664 review: a snapshot build captured BEFORE a divergence latch
/// trips, released into publication AFTER it, must not publish — the
/// diverged state can never become the durable boot baseline again.
#[tokio::test]
async fn a_build_captured_before_a_divergence_never_publishes_after_it() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    engine
        .with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy applies")
                .1
                .blocking_wait();
        })
        .await;
    let mut sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
    let dir = sm.snapshot_dir().to_path_buf();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut builder = sm.get_snapshot_builder().await;
    builder.set_test_writer_barrier(Arc::clone(&barrier));
    let build = tokio::spawn(async move { builder.build_snapshot().await });
    // Divergence latches (and quarantines) while the build is parked.
    let chain = ChainDigest::genesis(1);
    let _ = sm
        .fail_stop_divergence(Divergence {
            index: 1,
            detected_at: 2,
            leader: chain,
            local: chain.fold(1, 0, &[]),
        })
        .await;
    barrier.wait().await;
    let built = build.await.expect("build task");
    assert!(built.is_err(), "a latched divergence refuses publication");
    assert!(
        read_snapshot_ptr(&dir).is_none(),
        "no boot-baseline pointer is published after the latch"
    );
}

/// #1691: the divergence latch is crash-durable. A member restarted on a
/// diverged replica's dir refuses to adopt its local state (a diverged
/// chain can be self-consistent, so replay verification alone would pass),
/// and only an authoritative leader snapshot install clears the marker.
///
/// #1691 review (round 4): this runs on an INDEPENDENT durable journal —
/// reopened from its directory after a deterministic shutdown — so the
/// boot-time fence is the only thing between the refusal and the diverged
/// journal (the old fixture shared one in-memory journal between both
/// state machines, so `fail_stop_divergence` had already fenced the
/// "restarted" engine before the boot attempt), and the resync's
/// `checkpoint_base` really publishes the adopted base (an in-memory
/// journal no-ops it).
#[tokio::test]
async fn a_restart_after_a_divergence_refuses_local_state_until_resync() {
    let journal_dir = unique_log_dir("1691-resync");
    std::fs::create_dir_all(&journal_dir).expect("journal dir");
    let snap_dir = journal_dir.join("snapshots");
    let chain = ChainDigest::genesis(1);
    let divergence = Divergence {
        index: 1,
        detected_at: 2,
        leader: chain,
        local: chain.fold(1, 0, &[]),
    };
    // The leader's authoritative snapshot (an in-memory donor), to be
    // "received" by the diverged replica below. Written in the real
    // streaming on-disk format (#1337), the bytes `install_snapshot`
    // actually consumes.
    let donor = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    donor
        .with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("donor deploy applies")
                .1
                .blocking_wait();
        })
        .await;
    let (capture, cold_keys, stores) = donor
        .with(|j| j.streaming_snapshot_parts().expect("donor capture"))
        .await;
    let donor_body = journal_dir.join("leader-snapshot.bin");
    {
        let header = nano_server_storage::seglog::snapshot_envelope_header_line(
            &journal_dir,
            capture.state().snapshot_format_version(),
        )
        .expect("snapshot header");
        nano_server_storage::snapstream::write_streaming_snapshot_from_stores(
            &donor_body,
            &header,
            0,
            None,
            capture,
            &cold_keys,
            stores,
            false,
        )
        .expect("write leader snapshot body");
    }
    let leader_bytes = std::fs::read(&donor_body).expect("read leader snapshot body");
    let leader_meta = SnapshotMeta {
        last_log_id: Some(LogId::new(crate::oraft::leader_id(1, 1), 7)),
        last_membership: StoredMembership::default(),
    };

    // Phase 1: a DURABLE replica applies an entry, detects a divergence,
    // and fail-stops — persisting the marker at its stable journal dir.
    {
        let engine = durable_engine(&journal_dir);
        engine
            .with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("deploy applies")
                    .1
                    .blocking_wait();
            })
            .await;
        let sm = PartitionStateMachine::new(
            engine.clone(),
            0,
            snap_dir.clone(),
            Some(journal_dir.clone()),
            0,
        )
        .expect("state machine");
        let _ = sm.fail_stop_divergence(divergence.clone()).await;
        assert_eq!(
            read_divergence_marker(&divergence_marker_path(Some(&journal_dir), &snap_dir, 0))
                .and_then(Result::ok),
            Some(divergence),
            "the divergence is persisted at the stable per-partition dir"
        );
        drop(sm);
        shutdown_engine(engine).await;
    }

    // Phase 2: RESTART over the same durable journal. The reopened journal
    // starts UNFENCED (the fence is in-memory only) — the crash-durable
    // marker is the only thing refusing the boot.
    let engine2 = durable_engine(&journal_dir);
    assert!(
        !engine2.with(|j| j.is_fenced()).await,
        "a reopened journal starts unfenced: only the marker fences the boot"
    );
    let mut restarted = Arc::new(
        PartitionStateMachine::new(
            engine2.clone(),
            0,
            snap_dir.clone(),
            Some(journal_dir.clone()),
            0,
        )
        .expect("restarted state machine"),
    );
    assert!(restarted.digest_ledger().divergence().is_none());
    let refused = restarted
        .restore_newest_boot_state()
        .await
        .expect_err("a diverged replica must not resume its local state");
    assert!(refused.to_string().contains("#1691"), "{refused}");
    assert!(
        engine2.with(|j| j.is_fenced()).await,
        "a refused boot fences the engine against direct writes"
    );
    assert!(
        engine2
            .with(|j| j.apply_command_at(deploy_command(), 2).map(|_| ()))
            .await
            .is_err(),
        "the fenced journal rejects commands after the refused boot"
    );
    // A corrupt marker still fails closed.
    std::fs::write(
        divergence_marker_path(Some(&journal_dir), &snap_dir, 0),
        b"{not json",
    )
    .expect("corrupt");
    assert!(restarted.restore_newest_boot_state().await.is_err());

    // Phase 3: authoritative leader resync. The install ADOPTS the leader's
    // state over the fence (an authoritative adoption supersedes it) and
    // checkpoints it as the journal's durable recovery base, then durably
    // clears the marker.
    let mut received = restarted
        .begin_receiving_snapshot()
        .await
        .expect("begin receiving snapshot");
    {
        use tokio::io::AsyncWriteExt;
        received
            .write_all(&leader_bytes)
            .await
            .expect("write snapshot body");
        received.flush().await.expect("flush snapshot body");
    }
    restarted
        .install_snapshot(&leader_meta, received)
        .await
        .expect("leader resync installs over the fence");
    assert!(
        read_divergence_marker(&divergence_marker_path(Some(&journal_dir), &snap_dir, 0)).is_none(),
        "cleared by resync"
    );
    assert!(
        !engine2.with(|j| j.is_fenced()).await,
        "the adopted authoritative state supersedes the fence"
    );
    // The adopted state serves commands...
    engine2
        .with(|j| {
            let (_, commit) = j
                .apply_command_at(deploy_command(), 3)
                .expect("a command applies after the resync");
            commit
        })
        .await
        .wait()
        .await;
    // ...and the journal's recovery base now covers the adopted snapshot:
    // a SECOND restart (another independent reopen) boots clean and still
    // serves commands.
    drop(restarted);
    shutdown_engine(engine2).await;
    let engine3 = durable_engine(&journal_dir);
    assert!(
        !engine3.with(|j| j.is_fenced()).await,
        "the resync left no fence behind"
    );
    let rebooted = PartitionStateMachine::new(
        engine3.clone(),
        0,
        snap_dir.clone(),
        Some(journal_dir.clone()),
        0,
    )
    .expect("rebooted state machine");
    rebooted
        .restore_newest_boot_state()
        .await
        .expect("boots after resync");
    engine3
        .with(|j| {
            let (_, commit) = j
                .apply_command_at(deploy_command(), 4)
                .expect("a command applies after the second restart");
            commit
        })
        .await
        .wait()
        .await;
    drop(rebooted);
    shutdown_engine(engine3).await;
    let _ = std::fs::remove_dir_all(&journal_dir);
}

/// #1691 review: the marker must survive until the leader's state is
/// ADOPTED and checkpointed. A snapshot published without adoption (the
/// crash/adoption-failure window) leaves the divergent journal on disk, so
/// the marker must still fence the next boot.
#[tokio::test]
async fn a_resync_interrupted_before_adoption_keeps_the_marker() {
    let (restarted, _dir, leader_meta, diverged, received) = publication_race_fixture().await;
    let chain = ChainDigest::genesis(1);
    let _ = diverged
        .fail_stop_divergence(Divergence {
            index: 1,
            detected_at: 2,
            leader: chain,
            local: chain.fold(1, 0, &[]),
        })
        .await;
    // A recovery-only member (#1701) stays in recovery across it too.
    restarted.set_recovering(true);
    restarted
        .install_snapshot_skip_adoption_for_test(&leader_meta, received)
        .await
        .expect("publication without adoption");
    assert!(
        read_divergence_marker(restarted.marker()).is_some(),
        "an unadopted resync must not clear the marker"
    );
    assert!(
        restarted.is_recovering(),
        "an unadopted resync never leaves recovery mode"
    );
    assert!(restarted.restore_newest_boot_state().await.is_err());
}

/// #1691 review: owned journals opened from one `SharedWriter` share a
/// directory, so the marker (and its staging file) are namespaced by
/// partition — one partition's divergence never refuses a sibling's boot
/// and a sibling's resync never clears another partition's fence.
#[test]
fn divergence_markers_are_namespaced_by_partition() {
    let dir = MarkerTestDir::new();
    let shared = Some(dir.path());
    let snaps = dir.path().join("unused-snapshots");
    let p0 = divergence_marker_path(shared, &snaps, 0);
    let p1 = divergence_marker_path(shared, &snaps, 1);
    assert_ne!(p0, p1);
    assert_ne!(
        divergence_marker_staging_path(&p0),
        divergence_marker_staging_path(&p1),
        "staging files are namespaced too"
    );
    let chain = ChainDigest::genesis(1);
    let d = Divergence {
        index: 1,
        detected_at: 2,
        leader: chain,
        local: chain.fold(1, 0, &[]),
    };
    persist_divergence_fence(&p0, &d).expect("persist p0");
    assert!(read_divergence_marker(&p1).is_none(), "sibling unaffected");
    clear_divergence_marker(&p1).expect("clear p1");
    assert_eq!(
        read_divergence_marker(&p0).and_then(Result::ok),
        Some(d),
        "a sibling's clear leaves this partition's fence"
    );
}

/// #1691 review: every bootstrap constructor resolves the SAME canonical
/// marker for a partition (anchored at the engine journal's durable dir,
/// whatever its Raft log/snapshot dir), and a marked journal fails every
/// one of them closed with a typed, operator-actionable
/// [`DivergedBootRefused`] — fencing the engine. No marker → normal boot.
#[tokio::test]
async fn every_bootstrap_constructor_refuses_a_marked_partition() {
    let journal_dir = unique_log_dir("1691-ctors");
    let raft_dir = unique_log_dir("1691-ctors-raft");
    std::fs::create_dir_all(&journal_dir).expect("journal dir");
    let expected = divergence_marker_path(Some(&journal_dir), Path::new("/ignored"), 0);
    let chain = ChainDigest::genesis(1);
    let d = Divergence {
        index: 1,
        detected_at: 2,
        leader: chain,
        local: chain.fold(1, 0, &[]),
    };
    persist_divergence_fence(&expected, &d).expect("persist marker");

    fn assert_refused(r: anyhow::Result<RaftPartition>, expected: &Path, what: &str) {
        let err = match r {
            Ok(_) => panic!("{what}: a marked partition must not boot"),
            Err(e) => e,
        };
        let refused = err
            .downcast_ref::<DivergedBootRefused>()
            .unwrap_or_else(|| panic!("{what}: untyped refusal: {err:#}"));
        assert_eq!(refused.partition_id, 0, "{what}");
        assert_eq!(refused.marker, expected, "{what}: one canonical marker");
        let msg = refused.to_string();
        assert!(
            msg.contains("partition 0") && msg.contains("Remedy"),
            "{msg}"
        );
    }

    for what in ["single_durable", "member", "fresh_receiver", "single"] {
        let engine = durable_engine(&journal_dir);
        let r = match what {
            "single_durable" => {
                RaftPartition::bootstrap_single_durable(
                    0,
                    0,
                    "n0".to_string(),
                    engine.clone(),
                    &raft_dir,
                )
                .await
            }
            "member" => {
                RaftPartition::bootstrap_member(
                    0,
                    0,
                    engine.clone(),
                    Arc::new(NullTransport),
                    Some(raft_dir.clone()),
                )
                .await
            }
            "fresh_receiver" => {
                RaftPartition::bootstrap_fresh_receiver(
                    0,
                    0,
                    engine.clone(),
                    Arc::new(NullTransport),
                )
                .await
            }
            _ => RaftPartition::bootstrap_single(0, 0, "n0".to_string(), engine.clone()).await,
        };
        assert_refused(r, &expected, what);
        assert!(
            engine.with(|j| j.is_fenced()).await,
            "{what}: a refused boot fences the engine"
        );
        shutdown_engine(engine).await;
    }

    // No marker → the same durable boot proceeds normally.
    clear_divergence_marker(&expected).expect("clear marker");
    let engine = durable_engine(&journal_dir);
    let part =
        RaftPartition::bootstrap_single_durable(0, 0, "n0".to_string(), engine.clone(), &raft_dir)
            .await
            .expect("an unmarked partition boots");
    assert!(!engine.with(|j| j.is_fenced()).await);
    part.raft.shutdown().await.ok();
    drop(part);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&journal_dir);
    let _ = std::fs::remove_dir_all(&raft_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_to_applied_forces_an_empty_replica_onto_the_snapshot() {
    // #2241: after the owner compacts its (legacy) log, an empty replica
    // cannot replay that log from index 1 — it must install the snapshot.
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let leader_engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let leader = RaftPartition::bootstrap_member(0, 0, leader_engine, transport.clone(), None)
        .await
        .expect("boot leader");
    cluster.register(0, 0, leader.raft.clone());
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );
    leader
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    // openraft 0.10 answers `client_write` from inside the apply stream,
    // before the applied-index metric moves: wait for it to settle.
    assert!(
        wait_until(5_000, || {
            let m = leader.raft.metrics().borrow_watched().clone();
            m.last_applied.map(|l| l.index) == m.last_log_index
        })
        .await,
        "the deploy is applied"
    );
    let applied = leader.compaction_indices().0;
    assert!(applied > 0);
    let compacted = leader.compact_to_applied(5_000).await.expect("compact");
    assert_eq!(compacted, applied);
    assert!(
        leader
            .raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|p| p.index >= applied),
        "the log is purged through the applied index"
    );

    let follower_engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let follower = RaftPartition::bootstrap_member(1, 0, follower_engine, transport.clone(), None)
        .await
        .expect("boot follower");
    cluster.register(0, 1, follower.raft.clone());
    leader
        .add_learner(1, BasicNode::new("local-1"))
        .await
        .expect("add learner");
    assert!(
        wait_until(10_000, || follower
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|s| s.index >= applied))
        .await,
        "the empty replica catches up through the owner's snapshot"
    );
    leader.raft.shutdown().await.ok();
    follower.raft.shutdown().await.ok();
}

/// #4462: a follower whose snapshot install is slow must not campaign while
/// it installs. The install's reply is postponed at the head of openraft's
/// command queue, so its vote requests cannot be sent and its reply to the
/// leader is held back too; ticks used to elect() anyway, raising its term once
/// per election timeout and then flushing every queued vote request at once,
/// which deposed the healthy leader (and so restarted the install). That holds
/// too when the follower's core is descheduled for longer than an election
/// timeout, so that a tick is the first thing it handles afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_snapshot_install_never_makes_the_follower_campaign() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let boot = |id: u64| {
        let transport = transport.clone();
        async move {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            let part = RaftPartition::bootstrap_member(id, 0, engine.clone(), transport, None)
                .await
                .expect("boot member");
            (part, engine)
        }
    };
    let (leader, _) = boot(0).await;
    let (peer, _) = boot(2).await;
    cluster.register(0, 0, leader.raft.clone());
    cluster.register(0, 2, peer.raft.clone());
    let members = (0..3)
        .map(|id| (id, BasicNode::new(format!("local-{id}"))))
        .collect::<BTreeMap<_, _>>();
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(5_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected without the third voter"
    );
    leader
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    let compacted = leader.compact_to_applied(5_000).await.expect("compact");

    // The third voter starts empty, so it needs the snapshot; the install
    // adopts it in an engine turn, held here in place of a slow adoption.
    // Its core runs on a thread of its own, which the test can stall.
    let (stop_core, core_stopped) = tokio::sync::oneshot::channel::<()>();
    let core_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("follower runtime");
    let core = core_rt.handle().clone();
    std::thread::spawn(move || core_rt.block_on(core_stopped).ok());
    let (follower, engine) = core.spawn(boot(1)).await.expect("boot the follower");
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (holding, held_now) = tokio::sync::oneshot::channel::<()>();
    let turn = tokio::spawn(async move {
        engine
            .with(move |_| {
                holding.send(()).ok();
                held.recv().is_err()
            })
            .await
    });
    held_now.await.expect("the engine turn is held");
    let term = leader.raft.metrics().borrow_watched().current_term;
    cluster.register(0, 1, follower.raft.clone());
    assert!(
        wait_until(10_000, || {
            let m = follower.raft.metrics().borrow_watched().clone();
            m.membership_config.voter_ids().any(|v| v == 1)
        })
        .await,
        "the follower accepted the snapshot and learned it is a voter: {:?}, leader {:?}",
        follower.raft.metrics().borrow_watched(),
        leader.raft.metrics().borrow_watched()
    );
    // Several election timeouts (at most lease + 1 s each).
    tokio::time::sleep(std::time::Duration::from_secs(6)).await;
    assert!(
        follower
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .is_none_or(|l| l.index < compacted),
        "the install is still held"
    );
    assert_eq!(
        follower.raft.metrics().borrow_watched().current_term,
        term,
        "the installing follower campaigned"
    );

    // Deschedule the core for longer than an election timeout (at most lease +
    // 1 s). Its peers can not reach it, so the first thing it handles once it
    // resumes is a tick.
    cluster.unregister(0, 1);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    core.spawn(async { std::thread::sleep(std::time::Duration::from_secs(4)) })
        .await
        .expect("stall the follower's core");
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(
        follower.raft.metrics().borrow_watched().current_term,
        term,
        "the installing follower campaigned after its core was descheduled"
    );
    cluster.register(0, 1, follower.raft.clone());
    // The leader reaches it again before the install ends.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    drop(release);
    assert!(turn.await.expect("the held turn ends"));
    assert!(
        wait_until(10_000, || follower
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .is_some_and(|l| l.index >= compacted))
        .await,
        "the follower catches up once the install finishes"
    );
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    for part in [&leader, &peer, &follower] {
        let m = part.raft.metrics().borrow_watched().clone();
        assert_eq!(
            (m.current_term, m.current_leader),
            (term, Some(0)),
            "the leader survives the follower's install"
        );
    }
    for part in [leader, peer, follower] {
        part.raft.shutdown().await.ok();
    }
    drop(stop_core);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_to_applied_publishes_a_fresh_snapshot_over_a_same_index_one() {
    // #2241: an existing snapshot can already sit at the applied index yet
    // lack state that never advanced the Raft index (legacy deployments).
    // Compaction must wait for a NEW build to be published, not return as
    // soon as the old snapshot's index matches.
    let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
    let leader = RaftPartition::bootstrap_member(
        0,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport,
        None,
    )
    .await
    .expect("boot");
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );
    leader
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    // openraft 0.10 answers `client_write` from inside the apply stream,
    // before the applied-index metric moves: wait for it to settle.
    assert!(
        wait_until(5_000, || {
            let m = leader.raft.metrics().borrow_watched().clone();
            m.last_applied.map(|l| l.index) == m.last_log_index
        })
        .await,
        "the deploy is applied"
    );
    let applied = leader.compaction_indices().0;
    leader.raft.trigger().snapshot().await.expect("snapshot");
    assert!(
        wait_until(5_000, || leader.compaction_indices().1 >= applied).await,
        "a same-index snapshot exists before compaction"
    );
    let builds_before = leader.published_build_count();
    assert_eq!(leader.compaction_indices().0, applied, "no new entries");
    leader.compact_to_applied(5_000).await.expect("compact");
    assert!(
        leader.published_build_count() > builds_before,
        "compaction returned before a fresh snapshot was published"
    );
    leader.raft.shutdown().await.ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_member_replicates_nothing_until_released() {
    // #2241: a legacy partition-0 owner is booted with outbound replication
    // held, so a resyncing replica cannot replay its legacy log before it
    // is compacted; once compacted and released the replica installs the
    // snapshot.
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let leader = RaftPartition::bootstrap_member_held(
        0,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport.clone(),
        None,
    )
    .await
    .expect("boot leader");
    assert!(!leader.outbound_released());
    cluster.register(0, 0, leader.raft.clone());
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );
    leader
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    let follower = RaftPartition::bootstrap_member(
        1,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport.clone(),
        None,
    )
    .await
    .expect("boot follower");
    cluster.register(0, 1, follower.raft.clone());
    leader
        .add_learner(1, BasicNode::new("local-1"))
        .await
        .expect("add learner");
    assert!(
        !wait_until(1_000, || follower
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .is_some())
        .await,
        "a held member must not ship any log entry"
    );
    let applied = leader.compact_to_applied(5_000).await.expect("compact");
    leader.release_outbound().await.expect("release");
    assert!(
        wait_until(10_000, || follower
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|s| s.index >= applied))
        .await,
        "the released replica catches up through the owner's snapshot"
    );
    leader.raft.shutdown().await.ok();
    follower.raft.shutdown().await.ok();
}

/// #5061: a snapshot build that was already running counts as published before
/// the core hears that it finished. Until then the core ignores a trigger, so
/// a compaction that asked only once waited for a build nobody had started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_to_applied_is_not_lost_while_another_build_finishes() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let leader = Arc::new(
        RaftPartition::bootstrap_member(0, 0, engine, Arc::new(NullTransport), None)
            .await
            .expect("boot leader"),
    );
    let members = BTreeMap::from([(0, BasicNode::new("local-0"))]);
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(10_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );
    leader
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");

    // Park the first build once it is published. The core cannot hear that it
    // finished until the build is released, however late this test runs.
    let (reached, release) = (
        Arc::new(tokio::sync::Barrier::new(2)),
        Arc::new(tokio::sync::Barrier::new(2)),
    );
    leader.arm_build_publish_barrier((reached.clone(), release.clone()));
    let builds = leader.published_build_count();
    leader.raft.trigger().snapshot().await.expect("trigger");
    tokio::time::timeout(std::time::Duration::from_secs(10), reached.wait())
        .await
        .expect("the first build is published");
    assert_eq!(leader.published_build_count(), builds + 1);
    let compacting = leader.clone();
    let compaction = tokio::spawn(async move { compacting.compact_to_applied(5_000).await });
    // The compaction triggers its own build while the core is still unaware
    // that the first one finished. The round trip queues behind that trigger,
    // so the core has handled it before it may learn of the finished build.
    assert!(
        wait_until(4_000, || leader.compaction_trigger_count() > 0).await,
        "the compaction asked for a build"
    );
    leader
        .raft
        .with_raft_state(|_| ())
        .await
        .expect("the core handled the trigger");
    release.wait().await;
    compaction
        .await
        .expect("join")
        .expect("the compaction builds its own snapshot");
    leader.raft.shutdown().await.ok();
}

/// #5061: a build that was already running can have captured an index below the
/// one a compaction must cover. When it publishes, a build is new but does not
/// cover enough, so the compaction must still ask for another.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_to_applied_builds_again_after_an_older_capture_is_published() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let leader = Arc::new(
        RaftPartition::bootstrap_member(0, 0, engine, Arc::new(NullTransport), None)
            .await
            .expect("boot leader"),
    );
    let members = BTreeMap::from([(0, BasicNode::new("local-0"))]);
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(10_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );

    // Hold every build permit so the first build parks after its capture. The
    // core and the state machine work in order, so the entry proposed after the
    // trigger is applied after that capture.
    let permits = snapshot_build_sem()
        .acquire_many(snapshot_build_concurrency().max(1))
        .await
        .expect("hold every build permit");
    let builds = leader.published_build_count();
    leader.raft.trigger().snapshot().await.expect("trigger");
    leader
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    let compacting = leader.clone();
    let compaction = tokio::spawn(async move { compacting.compact_to_applied(5_000).await });
    // The compaction has read the published count, and asked for a build, while
    // the first one is still parked.
    assert!(
        wait_until(4_000, || leader.compaction_trigger_count() > 0).await,
        "the compaction asked for a build"
    );
    assert_eq!(leader.published_build_count(), builds, "still parked");
    drop(permits);
    let covered = compaction
        .await
        .expect("join")
        .expect("the compaction builds a snapshot that covers the later entry");
    assert!(leader.compaction_indices().1 >= covered);
    assert!(
        leader.published_build_count() >= builds + 2,
        "the first build did not cover the later entry"
    );
    leader.raft.shutdown().await.ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_to_applied_on_a_rebooted_durable_member_covers_its_whole_log() {
    // #2241: a restarted durable member re-applies its persisted (legacy)
    // log asynchronously after boot. Compacting at once must wait for that,
    // never report Ok(0) over an uncompacted log the caller then marks done.
    let raft_dir = unique_log_dir("2241-reboot-compact-raft");
    let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
    let first = RaftPartition::bootstrap_member(
        0,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport.clone(),
        Some(raft_dir.clone()),
    )
    .await
    .expect("boot");
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    first.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || first
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );
    first
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    let last_log = first
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap_or(0);
    assert!(last_log > 0);
    first.raft.shutdown().await.ok();
    drop(first);

    // Reboot the pre-initialized durable group and compact immediately.
    let rebooted = RaftPartition::bootstrap_member(
        0,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport,
        Some(raft_dir.clone()),
    )
    .await
    .expect("reboot");
    let compacted = rebooted.compact_to_applied(10_000).await.expect("compact");
    assert!(
        compacted >= last_log,
        "compaction covers the whole persisted log: {compacted} < {last_log}"
    );
    assert!(
        rebooted
            .raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|p| p.index >= last_log),
        "the legacy log is purged, so no replica can replay it"
    );
    rebooted.raft.shutdown().await.ok();
    let _ = std::fs::remove_dir_all(&raft_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_to_applied_on_a_rebooted_member_with_an_uncommitted_suffix_succeeds() {
    // #2241: a multi-voter durable log can retain an uncommitted suffix
    // that startup replay never applies. Compaction must target the
    // committed index, not the last log index, or the held legacy owner
    // times out and is retired on every boot.
    let raft_dir = unique_log_dir("2241-uncommitted-suffix-raft");
    let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
    let first = RaftPartition::bootstrap_member(
        0,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport.clone(),
        Some(raft_dir.clone()),
    )
    .await
    .expect("boot");
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    first.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || first
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );
    first
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    // Add an unreachable voter: the joint-config entry is appended but can
    // never commit (node 1 never acks), leaving an uncommitted suffix.
    first
        .raft
        .add_learner(1, BasicNode::new("local-1"), false)
        .await
        .expect("add learner");
    let raft = first.raft.clone();
    let change = tokio::spawn(async move {
        let voters: std::collections::BTreeSet<u64> = [0, 1].into_iter().collect();
        raft.change_membership(voters, false).await
    });
    let committed_before = first
        .raft
        .with_raft_state(|st| st.local_committed().map(|l| l.index).unwrap_or(0))
        .await
        .expect("state");
    assert!(
        wait_until(3_000, || first
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .unwrap_or(0)
            > committed_before)
        .await,
        "an uncommitted suffix exists"
    );
    let last_log = first
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap_or(0);
    change.abort();
    first.raft.shutdown().await.ok();
    drop(first);

    let rebooted = RaftPartition::bootstrap_member(
        0,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport,
        Some(raft_dir.clone()),
    )
    .await
    .expect("reboot");
    let compacted = rebooted
        .compact_to_applied(5_000)
        .await
        .expect("compaction must not wait for the uncommitted suffix");
    assert!(
        compacted >= committed_before && compacted < last_log,
        "compacted through the committed prefix only: {compacted} (committed \
         {committed_before}, last log {last_log})"
    );
    rebooted.raft.shutdown().await.ok();
    let _ = std::fs::remove_dir_all(&raft_dir);
}

/// #1701: a divergence-marked partition heals ITSELF through the public
/// recovery bootstrap constructor — no operator wipe. The recovery member
/// starts fenced and empty, refuses log entries, and accepts only the
/// leader's snapshot; once that is adopted + checkpointed the marker is
/// cleared, the fence lifted, and the member applies the leader's log as a
/// normal replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marked_partition_self_heals_from_the_leader_snapshot() {
    use crate::raft_net::LocalCluster;
    let journal_dir = unique_log_dir("1701-heal");
    std::fs::create_dir_all(&journal_dir).expect("journal dir");
    let marker = divergence_marker_path(Some(&journal_dir), Path::new("/ignored"), 0);

    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    // Leader: a sole voter that commits, snapshots and PURGES its log, so a
    // returning replica can only catch up from the snapshot.
    let leader_engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let leader = RaftPartition::bootstrap_member(0, 0, leader_engine, transport.clone(), None)
        .await
        .expect("boot leader");
    cluster.register(0, 0, leader.raft.clone());
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );
    leader
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    let applied = leader
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .expect("leader applied");
    leader.raft.trigger().snapshot().await.expect("snapshot");
    assert!(
        wait_until(5_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|s| s.index >= applied.index))
        .await,
        "leader snapshot built"
    );
    leader
        .raft
        .trigger()
        .purge_log(applied.index)
        .await
        .expect("purge");
    assert!(
        wait_until(5_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some())
        .await,
        "leader log purged"
    );

    // The diverged replica: a durable journal carrying LOCAL state, plus
    // the crash-durable marker a fail-stop left behind.
    let engine = durable_engine(&journal_dir);
    engine
        .with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("local deploy applies")
                .1
                .blocking_wait();
        })
        .await;
    let chain = ChainDigest::genesis(1);
    persist_divergence_fence(
        &marker,
        &Divergence {
            index: 1,
            detected_at: 2,
            leader: chain,
            local: chain.fold(1, 0, &[]),
        },
    )
    .expect("persist marker");
    // Every NORMAL constructor still refuses it (#1691).
    let refused = RaftPartition::bootstrap_fresh_receiver(1, 0, engine.clone(), transport.clone())
        .await
        .err()
        .expect("a fresh receiver refuses a marked partition");
    assert!(refused.downcast_ref::<DivergedBootRefused>().is_some());

    // The server's receiver path heals instead of refusing.
    let recovering =
        RaftPartition::bootstrap_receiver_healing(1, 0, engine.clone(), transport.clone())
            .await
            .expect("the recovery receiver boots a marked partition");
    assert!(recovering.is_recovering());
    assert!(
        engine.with(|j| j.is_fenced()).await,
        "local state is fenced until the snapshot is adopted"
    );
    assert!(
        engine
            .with(|j| j.apply_command_at(deploy_command(), 2).map(|_| ()))
            .await
            .is_err(),
        "the known-diverged journal is never extended"
    );
    cluster.register(0, 1, recovering.raft.clone());
    leader
        .add_learner(1, BasicNode::new("local-1"))
        .await
        .expect("add learner");

    assert!(
        wait_until(10_000, || !recovering.is_recovering()).await,
        "the recovery member adopts the leader's snapshot"
    );
    assert!(read_divergence_marker(&marker).is_none(), "marker cleared");
    assert!(!engine.with(|j| j.is_fenced()).await, "fence lifted");
    assert!(!recovering.is_shutdown());

    // It now continues as a normal replica, applying the leader's log.
    leader
        .propose(deploy_command(), 2_000)
        .await
        .expect("deploy 2");
    let target = leader
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .expect("applied")
        .index;
    assert!(
        wait_until(5_000, || recovering
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .is_some_and(|l| l.index >= target))
        .await,
        "the healed member applies entries after the resync"
    );
    assert!(!recovering.is_shutdown());

    leader.raft.shutdown().await.ok();
    recovering.raft.shutdown().await.ok();
    drop(recovering);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&journal_dir);
}

/// #1701: a recovery-only member refuses every log entry BEFORE touching
/// the engine (local state is never extended), and the recovery
/// constructor refuses — without fencing — a partition that has no marker.
#[tokio::test]
async fn a_recovery_member_refuses_entries_and_needs_a_marker() {
    let journal_dir = unique_log_dir("1701-refuse");
    std::fs::create_dir_all(&journal_dir).expect("journal dir");
    let engine = durable_engine(&journal_dir);
    let err =
        RaftPartition::bootstrap_recovery_receiver(0, 0, engine.clone(), Arc::new(NullTransport))
            .await
            .err()
            .expect("no marker, no recovery boot");
    assert!(err.to_string().contains("no divergence marker"), "{err}");
    assert!(
        !engine.with(|j| j.is_fenced()).await,
        "a healthy partition is never fenced by a refused recovery boot"
    );

    // State-machine level: a recovering member refuses an entry apply
    // and the engine is not touched (no instance is deployed).
    let sm = Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
    sm.set_recovering(true);
    let before = engine.with(|j| j.raft_applied()).await;
    let r = apply_entry(&sm, 1, vec![ReplicatedCommand::new(deploy_command(), 1)]).await;
    assert!(r.is_err(), "a recovery member refuses entries");
    assert_eq!(engine.with(|j| j.raft_applied()).await, before);
    assert!(sm.meta().lock().expect("meta").last_applied().is_none());
    drop(sm);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&journal_dir);
}

/// The divergence gate runs BEFORE any fallible bootstrap setup (#1691
/// review): with a valid marker AND an unusable snapshot directory (a
/// regular file where `create_dir_all` must fail), every constructor still
/// refuses with the typed [`DivergedBootRefused`] and fences the engine —
/// a snapshot-setup failure must never abort the boot before the
/// known-diverged journal is fenced.
#[tokio::test]
async fn a_marked_partition_is_fenced_even_when_snapshot_setup_fails() {
    let journal_dir = unique_log_dir("1691-fence-before-setup");
    let raft_dir = unique_log_dir("1691-fence-before-setup-raft");
    std::fs::create_dir_all(&journal_dir).expect("journal dir");
    let marker = divergence_marker_path(Some(&journal_dir), Path::new("/ignored"), 0);
    let chain = ChainDigest::genesis(1);
    let d = Divergence {
        index: 1,
        detected_at: 2,
        leader: chain,
        local: chain.fold(1, 0, &[]),
    };
    persist_divergence_fence(&marker, &d).expect("persist marker");

    // An unusable snapshot/log dir: a regular FILE, so `create_dir_all` and
    // the log-store open both fail on it.
    let blocker = unique_log_dir("1691-fence-before-setup-blocker");
    std::fs::write(&blocker, b"not a dir").expect("blocker file");

    for what in ["single_durable", "member", "fresh_receiver", "single"] {
        let engine = durable_engine(&journal_dir);
        let r = match what {
            "single_durable" => {
                RaftPartition::bootstrap_single_durable(
                    0,
                    0,
                    "n0".to_string(),
                    engine.clone(),
                    &blocker,
                )
                .await
            }
            "member" => {
                RaftPartition::bootstrap_member(
                    0,
                    0,
                    engine.clone(),
                    Arc::new(NullTransport),
                    Some(blocker.clone()),
                )
                .await
            }
            "fresh_receiver" => {
                RaftPartition::bootstrap_fresh_receiver(
                    0,
                    0,
                    engine.clone(),
                    Arc::new(NullTransport),
                )
                .await
            }
            _ => RaftPartition::bootstrap_single(0, 0, "n0".to_string(), engine.clone()).await,
        };
        let err = match r {
            Ok(_) => panic!("{what}: a marked partition must not boot"),
            Err(e) => e,
        };
        let refused = err
            .downcast_ref::<DivergedBootRefused>()
            .unwrap_or_else(|| panic!("{what}: the gate must fire before setup fails: {err:#}"));
        assert_eq!(refused.partition_id, 0, "{what}");
        assert_eq!(refused.marker, marker, "{what}: one canonical marker");
        assert!(
            engine.with(|j| j.is_fenced()).await,
            "{what}: a known-diverged journal is fenced even when snapshot setup would fail"
        );
        shutdown_engine(engine).await;
    }

    let _ = std::fs::remove_dir_all(&journal_dir);
    let _ = std::fs::remove_dir_all(&raft_dir);
    let _ = std::fs::remove_file(&blocker);
}

/// A per-test scratch dir under the system temp dir, removed on drop.
struct MarkerTestDir(PathBuf);
impl MarkerTestDir {
    fn new() -> Self {
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "nano-marker-test-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&p).expect("mkdir");
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for MarkerTestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// #1691 review: marker publication failure still leaves a durable fence
/// (an empty fallback marker) that refuses the next boot.
#[test]
fn a_failed_marker_publication_still_fences_the_boot() {
    let dir = MarkerTestDir::new();
    let chain = ChainDigest::genesis(1);
    let d = Divergence {
        index: 1,
        detected_at: 2,
        leader: chain,
        local: chain.fold(1, 0, &[]),
    };
    // A directory squatting the tmp path makes the detailed write fail.
    let marker = divergence_marker_path(Some(dir.path()), dir.path(), 0);
    std::fs::create_dir(divergence_marker_staging_path(&marker)).expect("squat tmp");
    assert!(persist_divergence_fence(&marker, &d).is_err());
    assert!(
        matches!(read_divergence_marker(&marker), Some(Err(_))),
        "the fallback marker fails closed"
    );
}

/// #1691 review: a marker lookup error is not "absent".
#[test]
fn a_marker_lookup_error_fails_closed() {
    let dir = MarkerTestDir::new();
    let file = dir.path().join("not-a-dir");
    std::fs::write(&file, b"x").expect("file");
    // `<file>/divergence-marker-p0.json` → ENOTDIR, not NotFound.
    let under_file = divergence_marker_path(Some(&file), &file, 0);
    assert!(matches!(read_divergence_marker(&under_file), Some(Err(_))));
    let marker = divergence_marker_path(Some(dir.path()), dir.path(), 0);
    assert!(read_divergence_marker(&marker).is_none());
    clear_divergence_marker(&marker).expect("absent clear still syncs");
}

/// #1664 review: a divergence quarantine keeps BOTH the pointer and the
/// snapshot body it names, and neither is reclaimed by the next
/// constructor sweep on the same durable dir (forensics retention).
#[tokio::test]
async fn a_quarantined_snapshot_survives_the_next_constructor_sweep() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    engine
        .with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy applies")
                .1
                .blocking_wait();
        })
        .await;
    let sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
    let dir = sm.snapshot_dir().to_path_buf();
    let mut builder = Arc::clone(&sm).get_snapshot_builder().await;
    builder.build_snapshot().await.expect("build publishes");
    let body = read_snapshot_ptr(&dir)
        .expect("pointer published")
        .path()
        .to_path_buf();
    let body_name = body
        .file_name()
        .and_then(|n| n.to_str())
        .expect("body name")
        .to_owned();
    let chain = ChainDigest::genesis(1);
    let _ = sm
        .fail_stop_divergence(Divergence {
            index: 1,
            detected_at: 7,
            leader: chain,
            local: chain.fold(1, 0, &[]),
        })
        .await;
    drop(sm);
    // The next member on the same dir runs the constructor sweep.
    let next =
        PartitionStateMachine::new(engine.clone(), 0, dir.clone(), None, 0).expect("next member");
    assert!(
        read_snapshot_ptr(&dir).is_none(),
        "no live baseline remains"
    );
    assert!(
        dir.join(quarantined_name(7, "current-snapshot.json"))
            .is_file(),
        "the quarantined pointer is retained"
    );
    assert!(
        dir.join(quarantined_name(7, &body_name)).is_file(),
        "the quarantined body survives the constructor sweep"
    );
    assert!(!body.exists(), "the body left the reclaimable namespace");
    drop(next);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_older_build_never_regresses_a_newer_installed_snapshot() {
    // #1488 review regression: a build captured at index N reaches
    // publication after an install at M > N published. The build must not
    // replace the pointer/cache nor reap the installed file (OpenRaft may
    // already purge through M); it hands back the newer snapshot instead.
    let (sm, dir, donor_meta, _build_member, received) = publication_race_fixture().await;
    let mut newer_meta = donor_meta.clone();
    // The donor build captured no applied log id (None); any Some(..) is
    // strictly newer than both it and the racing build's capture.
    newer_meta.last_log_id = Some(LogId::new(crate::oraft::leader_id(1, 0), 100));

    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let build_barrier = Arc::clone(&barrier);
    // Build on the SAME state machine the install publishes to: the
    // non-regression check reads its published-snapshot cache. Capture
    // the builder BEFORE spawning/installing so it deterministically
    // records the pre-install (older) applied index.
    let mut build_sm = sm.clone();
    let mut builder = build_sm.get_snapshot_builder().await;
    builder.set_test_writer_barrier(build_barrier);
    let build = tokio::spawn(async move { builder.build_snapshot().await.expect("racing build") });

    sm.install_snapshot_skip_adoption_for_test(&newer_meta, received)
        .await
        .expect("install snapshot");
    let installed = sm
        .current_snapshot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|s| s.path().to_path_buf())
        .expect("the install published");

    barrier.wait().await;
    let built = build.await.expect("build task");
    assert_eq!(
        built.meta.last_log_id, newer_meta.last_log_id,
        "the stale build hands back the newer published snapshot"
    );
    let ptr = read_snapshot_ptr(&dir).expect("a durable pointer is published");
    assert_eq!(ptr.path(), installed, "the pointer never regresses");
    assert!(
        installed.exists(),
        "the newer installed snapshot is never reaped"
    );
    let current = sm
        .current_snapshot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|s| s.meta().last_log_id);
    assert_eq!(
        current,
        Some(newer_meta.last_log_id),
        "the cache never regresses"
    );
}

#[test]
fn snapshot_alert_threshold_defaults_positive() {
    // #1488: the alert threshold helper. The env var is read per call; the
    // test env never sets it, so this asserts the documented default (1 GiB,
    // ~2000x the healthy per-partition snapshot size observed in the #100
    // soak) — high enough that ordinary growth never pages, low enough that
    // a multi-GB follower blowup fires immediately.
    assert_eq!(
        snapshot_alert_bytes_threshold(),
        1024 * 1024 * 1024,
        "the default alert ceiling is 1 GiB"
    );
}

#[tokio::test]
async fn install_snapshot_publishes_size_metric_and_reaps_superseded_files() {
    // #1488 end-to-end at the state-machine surface: a follower installing a
    // snapshot publishes the per-partition/per-replica size series AND
    // promptly reaps the superseded snapshot files already in its dir.
    let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    src.with(|j| {
        j.apply_command_at(deploy_command(), 1)
            .expect("deploy applies")
            .1
            .blocking_wait();
    })
    .await;
    let mut src_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
    let mut builder = src_sm.get_snapshot_builder().await;
    let snap = builder.build_snapshot().await.expect("build snapshot");
    let mut reader = snap.snapshot;
    let mut bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        reader
            .read_to_end(&mut bytes)
            .await
            .expect("read snapshot body");
    }

    // The follower: an empty replica whose snapshot dir already holds a
    // superseded artifact (as a lagging follower's would after earlier
    // installs / crashed receives). Its replica label is unique to this
    // test, so neither the source build's `{node="0"}` series nor any
    // parallel test can satisfy (or clobber) the destination assertion.
    const DST_NODE: NodeId = 1_488_550_001;
    let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let mut dst_sm: Arc<PartitionStateMachine> = Arc::new(
        PartitionStateMachine::new(
            dst.clone(),
            0,
            PartitionStateMachine::temp_snapshot_dir(0),
            None,
            DST_NODE,
        )
        .expect("snapshot dir"),
    );
    let series = format!("nanobpm_raft_snapshot_file_bytes{{node=\"{DST_NODE}\",partition=\"0\"}}");
    assert!(
        !crate::metrics::gather().contains(&series),
        "the destination series must be absent before install"
    );
    let stale = dst_sm.snapshot_dir().join("snap-g1-1.bin");
    std::fs::write(&stale, b"stale").expect("write stale snapshot");

    let mut received = dst_sm
        .begin_receiving_snapshot()
        .await
        .expect("begin receiving snapshot");
    {
        use tokio::io::AsyncWriteExt;
        received
            .write_all(&bytes)
            .await
            .expect("write snapshot body");
        received.flush().await.expect("flush snapshot body");
    }
    dst_sm
        .install_snapshot(&snap.meta, received)
        .await
        .expect("install snapshot");

    // The superseded file is reaped promptly, the installed snapshot is the
    // only one left, and the per-partition/per-replica gauge carries the
    // installed file's size for this replica.
    assert!(
        !stale.exists(),
        "the superseded snapshot was reaped at install time"
    );
    let remaining: Vec<_> = std::fs::read_dir(dst_sm.snapshot_dir())
        .expect("list snapshot dir")
        .flatten()
        .filter_map(|e| {
            e.file_name()
                .to_str()
                .map(str::to_owned)
                .filter(|n| n.starts_with("snap-"))
        })
        .collect();
    assert_eq!(
        remaining.len(),
        1,
        "exactly the installed snapshot remains, got {remaining:?}"
    );
    let gauge = crate::metrics::gather();
    let expected = format!("{series} {}", bytes.len());
    assert!(
        gauge.contains(&expected),
        "the per-replica size series is published ({expected}):\n{gauge}"
    );
}

#[test]
fn snapshot_build_concurrency_defaults_and_floors() {
    // Env-free default is 2 concurrent builds (steady-state co-hosted partitions
    // rarely coincide thanks to the jitter, so a small cap is unobtrusive).
    // The env var is read at process start via the OnceLock, so here we only
    // assert the pure default + floor of the helper.
    let c = snapshot_build_concurrency();
    assert!(c >= 1, "concurrency must be floored at 1, got {c}");
    // The semaphore is sized from the same helper, so it always has >=1 permit
    // (acquire_many(concurrency) for the exclusive recovery path can succeed).
    // Probe a freshly constructed one: the process-global instance is shared
    // with concurrently running tests whose snapshot builds hold its permits,
    // so its *available* count is not a capacity measure.
    assert_eq!(new_snapshot_build_sem().available_permits(), c as usize);
}

#[test]
fn snapshot_recovery_engages_on_large_sm_not_small() {
    use std::time::Duration;
    let thresh = snapshot_recovery_bytes_threshold();
    assert!(thresh > 0, "recovery byte threshold must be positive");

    // A lean steady-state snapshot (well under the threshold) leaves the
    // build-concurrency limiter + cadence stretch disengaged.
    crate::metrics::observe_snapshot_build(Duration::ZERO, Duration::ZERO, 1024);
    assert!(
        !snapshot_recovery_engaged(),
        "small SM ({} bytes) must not engage recovery gating (threshold {thresh})",
        crate::metrics::last_snapshot_bytes(),
    );

    // A large resident SM (a returning owner draining a deep reclaim backlog)
    // crosses the threshold and engages both fixes.
    crate::metrics::observe_snapshot_build(Duration::ZERO, Duration::ZERO, thresh + 1);
    assert!(
        snapshot_recovery_engaged(),
        "large SM ({} bytes) must engage recovery gating (threshold {thresh})",
        crate::metrics::last_snapshot_bytes(),
    );

    // Reset the process-global gauge so we don't perturb other tests.
    crate::metrics::observe_snapshot_build(Duration::ZERO, Duration::ZERO, 0);
}

#[test]
fn snapshot_jitter_is_bounded_centered_and_desynchronizes_partitions() {
    let base = 5000u64;
    let pct = 25u64;
    let range = base * pct / 100; // ±1250

    // Bounded: every partition stays within ± range of the base.
    let vals: Vec<u64> = (0..12)
        .map(|p| jitter_snapshot_logs(base, pct, p))
        .collect();
    for (p, &v) in vals.iter().enumerate() {
        assert!(
            v >= base - range && v <= base + range,
            "partition {p} jittered to {v}, outside [{}, {}]",
            base - range,
            base + range
        );
    }

    // Deterministic: same inputs → same output.
    assert_eq!(vals[3], jitter_snapshot_logs(base, pct, 3));

    // Desynchronizes: the 12 co-hosted partitions do not all share one
    // threshold — the whole point of the jitter. Expect a wide spread.
    let mut sorted = vals.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert!(
        sorted.len() >= 10,
        "expected the 12 partitions to spread across distinct thresholds, got {sorted:?}"
    );

    // Roughly centered: the mean offset should be near zero, not skewed to
    // one side (which would defeat the "average cadence unchanged" property).
    let sum: i64 = vals.iter().map(|&v| v as i64 - base as i64).sum();
    let mean = sum / vals.len() as i64;
    assert!(
        mean.abs() < range as i64 / 2,
        "jitter mean {mean} too skewed"
    );

    // pct == 0 disables jitter for an exact, test-pinnable base.
    for p in 0..12 {
        assert_eq!(jitter_snapshot_logs(base, 0, p), base);
    }

    // Never returns 0 even with an absurdly small base (openraft would reject
    // a zero snapshot threshold).
    assert!(jitter_snapshot_logs(1, 90, 7) >= 1);
}

#[test]
fn creation_and_activation_are_low_priority_intake() {
    use std::collections::BTreeMap;
    // Fresh demand entering the system — process creation AND job activation
    // (a poll) — takes the low-priority lane. Putting activation on the high
    // lane lets a flood of empty polls from idle workers starve creation,
    // which is exactly what Zeebe avoids by NOT whitelisting JobBatch.ACTIVATE.
    assert!(is_creation_intake(&Command::CreateInstance {
        process_id: "p".into(),
        variables: BTreeMap::new(),
        tags: vec![],
        business_id: None,
        process_definition_key: None,
        version: None,
    }));
    assert!(is_creation_intake(&Command::activate_jobs(
        "t", "w", 1, 1, 0
    )));
    // #932: conditional-start evaluation creates instances — creation intake.
    assert!(is_creation_intake(
        &Command::EvaluateConditionalStartEvents {
            variables: BTreeMap::new(),
            process_definition_key: None,
        }
    ));

    // The drain / progress path (finalization, cancellation, maintenance)
    // takes the high-priority lane; its volume is bounded by low-lane
    // admission, so it can never permanently starve a create.
    assert!(!is_creation_intake(&Command::complete_job_with(
        1,
        BTreeMap::new()
    )));
    assert!(!is_creation_intake(&Command::fail_job(1, 0, "e")));
    assert!(!is_creation_intake(&Command::ExpireJobs { now: 0 }));
    assert!(!is_creation_intake(&Command::TriggerTimers { now: 0 }));
    assert!(!is_creation_intake(&Command::cancel_instance(1)));
    assert!(!is_creation_intake(&deploy_command()));
}

/// #1574 review: the lifecycle guard a member-bound engine op takes must
/// survive CANCELLATION of the calling future. The orphan drainer/watcher
/// run under a shutdown `select!`; if the stop branch wins after the actor
/// callback was queued, the outer future is dropped — the guard must live
/// in the QUEUED CLOSURE so the queued update still finishes under the
/// shared hold, and retirement's exclusive lock waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_member_engine_op_holds_its_guard_until_the_job_runs() {
    use std::sync::mpsc;
    use std::time::Duration;

    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let epoch = engine.lifecycle_epoch();
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    // Occupy the actor with a blocking job so the next job stays QUEUED.
    let blocker = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .with(move |_| {
                    entered_tx.send(()).ok();
                    release_rx.recv().ok();
                })
                .await;
        }
    });
    entered_rx
        .recv()
        .expect("the blocking job is running on the actor");

    // Queue the member-bound op, then CANCEL its future mid-flight (the
    // shutdown select! dropping the drainer/watcher future). Poll it on a
    // task so it enters the lifecycle lock and queues its actor callback.
    let (job_ran_tx, job_ran_rx) = mpsc::channel::<()>();
    let (guard_held_tx, guard_held_rx) = mpsc::channel::<()>();
    let op = tokio::spawn({
        let engine = engine.clone();
        async move {
            with_member_engine_observed(
                &engine,
                epoch,
                move |_| {
                    job_ran_tx.send(()).ok();
                },
                move || {
                    guard_held_tx.send(()).ok();
                },
            )
            .await;
        }
    });
    // The op holds the shared guard and its callback sits QUEUED behind
    // the blocker. Now CANCEL the op's future (the shutdown select!
    // dropping the drainer/watcher): any guard the FUTURE holds dies with
    // it, while the queued callback's fate is the question under test.
    guard_held_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the op entered the lifecycle lock");
    op.abort();
    assert!(
        op.await.unwrap_err().is_cancelled(),
        "the op task was cancelled mid-flight"
    );

    // The cancelled future must NOT have released the guard: retirement's
    // exclusive lock is still blocked behind the queued job's shared hold.
    let retire_probe = tokio::spawn({
        let engine = engine.clone();
        async move { engine.lifecycle_exclusive().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !retire_probe.is_finished(),
        "a cancelled op must not release the lifecycle guard before its queued job runs"
    );
    // The probe holds the write slot (write-preferring lock); keep it as
    // the retirement under test.
    let retire = retire_probe;

    // Unblock the actor: the queued job runs under its guard, THEN
    // retirement's exclusive lock is granted.
    release_tx.send(()).expect("release the blocking job");
    blocker.await.expect("blocker task");
    job_ran_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the queued job still ran after its caller was cancelled");
    let exclusive = tokio::time::timeout(Duration::from_secs(5), retire)
        .await
        .expect("retirement completes once the queued job ran")
        .expect("retire task");
    // The job ran BEFORE the exclusive was granted: the epoch only
    // advances under the exclusive lock, which could not be taken while
    // the job's guard lived.
    assert_eq!(
        engine.lifecycle_epoch(),
        epoch + 1,
        "retirement advanced the epoch only after the queued job finished"
    );
    drop(exclusive);
}

/// #1574 review: the orphan drainer holds the engine + a Batcher (→ Raft)
/// while the journal inside that engine owns the drainer's channel sender,
/// so `rx.recv()` never yields `None`. The orphan tasks must still exit on
/// every shutdown path — a direct `raft.shutdown()`, `retire()`, and a plain
/// drop of the partition — or they keep the Raft alive forever.
#[tokio::test]
async fn orphan_propose_tasks_exit_on_shutdown() {
    async fn assert_exits(tasks: [tokio::task::JoinHandle<()>; 2], path: &str) {
        for task in tasks {
            tokio::time::timeout(std::time::Duration::from_secs(10), task)
                .await
                .unwrap_or_else(|_| panic!("orphan task still alive after {path}"))
                .expect("orphan task exits cleanly");
        }
    }
    let boot = || async {
        RaftPartition::bootstrap_single(
            0,
            0,
            "addr".into(),
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        )
        .await
        .expect("boot")
    };

    let mut part = boot().await;
    let tasks = std::mem::replace(
        part.orphan_tasks_mut(),
        [tokio::spawn(async {}), tokio::spawn(async {})],
    );
    part.raft.shutdown().await.expect("clean shutdown");
    assert_exits(tasks, "raft.shutdown()").await;

    let mut part = boot().await;
    let tasks = std::mem::replace(
        part.orphan_tasks_mut(),
        [tokio::spawn(async {}), tokio::spawn(async {})],
    );
    drop(part.retire().await.expect("retire"));
    assert_exits(tasks, "retire()").await;

    let mut part = boot().await;
    let tasks = std::mem::replace(
        part.orphan_tasks_mut(),
        [tokio::spawn(async {}), tokio::spawn(async {})],
    );
    drop(part);
    assert_exits(tasks, "drop(RaftPartition)").await;
}

/// A fresh receiver is provably empty, and the emptiness guard fails closed
/// on a member that carries a lineage (issue #1454): a receiver with a
/// committed prefix would present a new leader with a divergent committed
/// lineage.
#[tokio::test]
async fn fresh_receiver_starts_empty_and_the_guard_rejects_a_lineage() {
    let fresh = RaftPartition::bootstrap_fresh_receiver(
        1,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        Arc::new(NullTransport),
    )
    .await
    .expect("a fresh receiver boots empty");
    fresh
        .ensure_fresh_receiver_state()
        .await
        .expect("fresh receiver state is empty");
    fresh.raft.shutdown().await.ok();

    // An initialized single voter carries a log, a vote and a committed entry.
    let led = RaftPartition::bootstrap_single(
        0,
        0,
        "http://self".into(),
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
    )
    .await
    .expect("bootstrap single-voter raft");
    let mut rejected = false;
    for _ in 0..300 {
        if led.ensure_fresh_receiver_state().await.is_err() {
            rejected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(rejected, "a member with a lineage is not a fresh receiver");
    led.raft.shutdown().await.ok();
}

#[tokio::test]
async fn single_voter_replicates_and_applies_a_command() {
    let part = RaftPartition::bootstrap_single(
        0,
        0,
        "http://self".into(),
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
    )
    .await
    .expect("bootstrap single-voter raft");

    // Deploy through the Raft log, then create an instance through it.
    let deploy_events = part.propose(deploy_command(), 1_000).await.expect("deploy");
    assert!(
        deploy_events
            .iter()
            .any(|e| matches!(e, Event::ProcessDeployed { .. })),
        "the deploy command replicated and applied (got {deploy_events:?})"
    );

    let create_events = part
        .propose(
            Command::CreateInstance {
                process_id: "p".into(),
                variables: Default::default(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: None,
                version: None,
            },
            2_000,
        )
        .await
        .expect("create");
    assert!(
        create_events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })),
        "the create command replicated and applied (got {create_events:?})"
    );

    // The Raft metrics confirm this node is the leader of a committed log.
    let metrics = part.raft.metrics().borrow_watched().clone();
    assert_eq!(metrics.current_leader, Some(0));
    assert!(
        metrics.last_applied.map(|l| l.index).unwrap_or(0) >= 2,
        "at least the deploy + create entries committed and applied"
    );

    part.raft.shutdown().await.expect("clean shutdown");
}

#[tokio::test]
async fn snapshot_captures_compact_state_and_installs_into_a_fresh_replica() {
    // A source state machine accrues live state directly through its engine
    // actor (the same effect `apply` has), then snapshots it. It holds one
    // auto-completing instance (start->end "p", terminal on create) AND one
    // that parks on a service-task job (stays Active), so the install path is
    // exercised for both a terminal shell and a live instance.
    let wait_proc = ProcessBuilder::new("w")
        .start_event("s")
        .service_task("t", "work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    src.with(|j| {
        j.apply_command_at(deploy_command(), 1)
            .expect("deploy applies")
            .1
            .blocking_wait();
    })
    .await;
    src.with(move |j| {
        j.apply_command_at(Command::DeployProcess(wait_proc), 2)
            .expect("deploy wait proc applies")
            .1
            .blocking_wait();
    })
    .await;
    src.with(|j| {
        j.apply_command_at(
            Command::CreateInstance {
                process_id: "p".into(),
                variables: Default::default(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: None,
                version: None,
            },
            3,
        )
        .expect("create applies")
        .1
        .blocking_wait();
    })
    .await;
    let active_key = src
        .with(|j| {
            let (ev, _) = j
                .apply_command_at(
                    Command::CreateInstance {
                        process_id: "w".into(),
                        variables: Default::default(),
                        tags: Vec::new(),
                        business_id: None,
                        process_definition_key: None,
                        version: None,
                    },
                    4,
                )
                .expect("create applies");
            ev.iter().find_map(|e| e.instance_key()).unwrap()
        })
        .await;

    let mut src_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
    let mut builder = src_sm.get_snapshot_builder().await;
    let snap = builder.build_snapshot().await.expect("build snapshot");

    // The body is a compact chunked snapshot on disk (#1337), not an event
    // log: streaming it back reassembles a self-contained EngineSnapshot.
    let mut reader = snap.snapshot;
    let mut bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        reader
            .read_to_end(&mut bytes)
            .await
            .expect("read snapshot body");
    }
    let _: nanobpmn_engine_core::EngineSnapshot =
        nano_server_storage::snapstream::read_streaming_engine_snapshot_from(std::io::Cursor::new(
            &bytes,
        ))
        .expect("snapshot body is a streaming state capture");

    // A brand-new, empty replica installs the snapshot and ends up with
    // byte-for-byte identical engine state — the cross-node catch-up path.
    // Drive the receive→write→install sequence openraft's chunked transfer
    // performs: begin a receiving file, stream the body in, then install.
    let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let mut dst_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("snapshot dir"));
    let mut received = dst_sm
        .begin_receiving_snapshot()
        .await
        .expect("begin receiving snapshot");
    {
        use tokio::io::AsyncWriteExt;
        received
            .write_all(&bytes)
            .await
            .expect("write snapshot body");
        received.flush().await.expect("flush snapshot body");
    }
    dst_sm
        .install_snapshot(&snap.meta, received)
        .await
        .expect("install snapshot");

    let src_state = src.with(|j| j.state().clone()).await;
    let dst_state = dst.with(|j| j.state().clone()).await;
    // The deployed definitions transfer verbatim in the snapshot.
    assert_eq!(
        src_state.processes, dst_state.processes,
        "the deployed definitions transferred in the snapshot"
    );
    assert!(
        !dst_state.processes.is_empty(),
        "the deployed definition transferred in the snapshot"
    );
    // #4517: the source's ended instance transfers too, since this replica may
    // lead next and serve the member that has yet to project it.
    assert!(
        dst_state.instances.contains_key(&active_key),
        "the in-flight instance transferred and stays resident after install"
    );
    assert_eq!(
        dst_state.instances, src_state.instances,
        "the ended instance is kept until it is projected"
    );
}

/// #3927 review: a replica that recorded the `subscription-process-id-v1`
/// latch and installs a pre-latch (v0.27.0) leader's snapshot persists the
/// latch must survive a RESTART that restores from that snapshot (the
/// covered log compacted away) — not only in memory — AND every snapshot
/// this replica later forwards as leader: the install rewrites the body
/// with the latch, so a fresh receiver of the forwarded body gets it too.
#[tokio::test]
async fn installed_legacy_snapshot_keeps_the_subscription_latch_across_restart() {
    // Leader: a pre-latch state.
    let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let src_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
    let mut src_sm = src_sm;
    let mut builder = src_sm.get_snapshot_builder().await;
    let snap = builder.build_snapshot().await.expect("build snapshot");
    let mut reader = snap.snapshot;
    let mut bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        reader.read_to_end(&mut bytes).await.expect("read body");
    }
    let body: nanobpmn_engine_core::EngineSnapshot =
        nano_server_storage::snapstream::read_streaming_engine_snapshot_from(std::io::Cursor::new(
            &bytes,
        ))
        .expect("decode body");
    assert!(
        !body.state.subscription_process_id_latched,
        "a pre-latch body"
    );

    // Follower: already recorded the latch (an in-memory journal, durable
    // Raft snapshot storage).
    let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    dst.with(|j| {
        let mut latched = j.engine_snapshot();
        latched.state.subscription_process_id_latched = true;
        j.restore_engine_from_snapshot(latched).expect("latch");
    })
    .await;
    let mut dst_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("snapshot dir"));
    let mut received = dst_sm
        .begin_receiving_snapshot()
        .await
        .expect("begin receiving");
    {
        use tokio::io::AsyncWriteExt;
        received.write_all(&bytes).await.expect("write body");
        received.flush().await.expect("flush body");
    }
    dst_sm
        .install_snapshot(&snap.meta, received)
        .await
        .expect("install snapshot");
    assert!(
        dst.with(|j| j.state().subscription_process_id_latched)
            .await,
        "the install keeps the latch in memory"
    );

    // Restart: a fresh in-memory journal over the same snapshot dir.
    let restarted = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let reopened = dst_sm
        .new_continuation_for_test(restarted.clone())
        .expect("reopen snapshot dir");
    reopened
        .restore_from_current_snapshot()
        .await
        .expect("boot restore");
    assert!(
        restarted
            .with(|j| j.state().subscription_process_id_latched)
            .await,
        "a restart from the installed legacy snapshot must keep the latch"
    );

    // Forward: this replica becomes leader and ships its current snapshot
    // to a FRESH receiver with no latch of its own. The forwarded body
    // must carry the latch itself.
    let fwd = dst_sm
        .get_current_snapshot()
        .await
        .expect("current snapshot")
        .expect("a published snapshot");
    let mut fwd_reader = fwd.snapshot;
    let mut fwd_bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        fwd_reader
            .read_to_end(&mut fwd_bytes)
            .await
            .expect("read forwarded body");
    }
    let fwd_body: nanobpmn_engine_core::EngineSnapshot =
        nano_server_storage::snapstream::read_streaming_engine_snapshot_from(std::io::Cursor::new(
            &fwd_bytes,
        ))
        .expect("decode forwarded body");
    assert!(
        fwd_body.state.subscription_process_id_latched,
        "the forwarded snapshot body carries the latch"
    );
    let fresh = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let mut fresh_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(fresh.clone(), 0).expect("snapshot dir"));
    let mut fresh_received = fresh_sm
        .begin_receiving_snapshot()
        .await
        .expect("begin receiving");
    {
        use tokio::io::AsyncWriteExt;
        fresh_received
            .write_all(&fwd_bytes)
            .await
            .expect("write body");
        fresh_received.flush().await.expect("flush body");
    }
    fresh_sm
        .install_snapshot(&fwd.meta, fresh_received)
        .await
        .expect("fresh install");
    assert!(
        fresh
            .with(|j| j.state().subscription_process_id_latched)
            .await,
        "a fresh receiver of the forwarded snapshot gets the latch"
    );
    let fresh_restarted = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    fresh_sm
        .new_continuation_for_test(fresh_restarted.clone())
        .expect("reopen snapshot dir")
        .restore_from_current_snapshot()
        .await
        .expect("fresh boot restore");
    assert!(
        fresh_restarted
            .with(|j| j.state().subscription_process_id_latched)
            .await,
        "the fresh receiver keeps the latch across its own restart"
    );
}

/// #1337 durability proof at the Raft surface: a snapshot built from a
/// journal whose instances are **cold** (wholly off-heap in the spill store)
/// must stream them straight from disk — never materializing the cold set in
/// RAM — and a fresh replica installing that snapshot must recover every cold
/// instance. Deterministic: the cold spill is forced synchronously, the
/// snapshot is built and installed through the real chunked transfer, and the
/// assertions run on the installed state (no sleeps, no retries).
#[tokio::test]
async fn snapshot_streams_cold_instances_to_a_fresh_replica() {
    use nanobpmn_engine_core::Value;
    let wait_proc = ProcessBuilder::new("wc")
        .start_event("s")
        .service_task("t", "work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");

    // Source journal with a cold-spill tier wired, three instances forced
    // wholly off-heap.
    let store = Arc::new(
        nano_server_storage::varspill::VarSpillStore::open(None).expect("in-memory store"),
    );
    let mut src_journal = Journal::in_memory_partition(0);
    src_journal.set_cold_spill(Arc::clone(&store), 1, 0);
    let src = DeepthiHandle::spawn(src_journal, 0, None);
    src.with(move |j| {
        j.apply_command_at(Command::DeployProcess(wait_proc), 1)
            .expect("deploy applies")
            .1
            .blocking_wait();
    })
    .await;
    let mut cold_keys = Vec::new();
    for i in 0..3u64 {
        let key = src
            .with(move |j| {
                let mut vars = BTreeMap::new();
                vars.insert("data".to_string(), Value::Str(format!("cold-{i}")));
                let (ev, _) = j
                    .apply_command_at(
                        Command::CreateInstance {
                            process_id: "wc".into(),
                            variables: vars,
                            tags: Vec::new(),
                            business_id: None,
                            process_definition_key: None,
                            version: None,
                        },
                        10 + i,
                    )
                    .expect("create applies");
                ev.iter().find_map(|e| e.instance_key()).unwrap()
            })
            .await;
        cold_keys.push(key);
    }
    // Force every instance wholly off-heap (cold). Precondition for the test:
    // the snapshot must recover instances that are NOT resident.
    let spilled = src.with(|j| j.force_cold_spill_all()).await;
    assert_eq!(spilled, 3, "all three instances went cold");
    assert_eq!(src.with(|j| j.cold_count()).await, 3);
    for key in &cold_keys {
        let key = *key;
        assert!(
            src.with(move |j| j.instance(key).is_none()).await,
            "precondition: instance {key} is off-heap"
        );
    }

    // Build the snapshot (streams the cold set from the store, bounded memory).
    let mut src_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
    let mut builder = src_sm.get_snapshot_builder().await;
    let snap = builder.build_snapshot().await.expect("build snapshot");

    // Ship it through the real chunked receive path into a fresh replica.
    let mut reader = snap.snapshot;
    let mut bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        reader.read_to_end(&mut bytes).await.expect("read body");
    }
    let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let mut dst_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("snapshot dir"));
    let mut received = dst_sm
        .begin_receiving_snapshot()
        .await
        .expect("begin receiving");
    {
        use tokio::io::AsyncWriteExt;
        received.write_all(&bytes).await.expect("write body");
        received.flush().await.expect("flush body");
    }
    dst_sm
        .install_snapshot(&snap.meta, received)
        .await
        .expect("install snapshot");

    // Every cold instance recovered onto the fresh replica, with its payload.
    let dst_state = dst.with(|j| j.state().clone()).await;
    for key in &cold_keys {
        let inst = dst_state
            .instances
            .get(key)
            .unwrap_or_else(|| panic!("cold instance {key} recovered onto the replica"));
        assert!(
            matches!(inst.variables.get("data"), Some(Value::Str(_))),
            "cold instance {key} recovered with its variables"
        );
    }
}

/// Fail-closed Raft snapshot build (the #1331 companion to the journal's
/// fail-closed rotation): when the off-heap fold fails, `get_snapshot_builder`
/// captures `None` and `build_snapshot` must return a `StorageError` and
/// publish NOTHING — no snapshot body, no durable current-snapshot pointer.
/// Otherwise openraft would purge the covered log on a successful build,
/// permanently discarding the only copy of the omitted cold/spilled state.
#[tokio::test]
async fn build_snapshot_fails_closed_when_the_off_heap_fold_failed() {
    let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let src_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
    let snap_dir = src_sm.snapshot_dir().to_path_buf();

    // A builder whose capture is `None` — what `get_snapshot_builder` would
    // have produced had the streaming capture already been consumed.
    let mut builder = PartitionSnapshotBuilder::for_test(src_sm.clone(), None);
    let err = match builder.build_snapshot().await {
        Ok(_) => panic!("an incomplete capture must fail the snapshot build"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("already consumed"),
        "the error names the consumed capture, got: {err}"
    );

    // Nothing was published: no durable pointer, no snapshot body on disk.
    assert!(
        !snapshot_ptr_path(&snap_dir).is_file(),
        "no current-snapshot pointer may be written for a failed build"
    );
    assert!(
        std::fs::read_dir(&snap_dir)
            .map(|mut d| d.next().is_none())
            .unwrap_or(true),
        "no snapshot file may be left behind for a failed build"
    );

    // Control: a complete capture builds and publishes normally, so the
    // fail-closed guard does not break the happy path.
    let captured = src.with(|j| j.streaming_snapshot_parts()).await;
    let mut ok_builder = PartitionSnapshotBuilder::for_test(src_sm.clone(), captured);
    ok_builder
        .build_snapshot()
        .await
        .expect("a complete capture builds the snapshot");
    assert!(
        snapshot_ptr_path(&snap_dir).is_file(),
        "a complete capture publishes the durable current-snapshot pointer"
    );
}

fn unique_log_dir(tag: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nanobpmn-raftlog-{}-{tag}-{nanos}",
        std::process::id()
    ))
}

/// A rejoining node whose log was compacted must restore engine state from the
/// durable snapshot instead of deleting it. Regression for the rejoin-brick
/// bug: boot used to unconditionally delete every on-disk snapshot and rebuild
/// state by full log replay, so once the log was purged the deleted snapshot
/// was the only source for the purged prefix and the partition failed to host
/// (`expected [0, N), got [None, None)`). The durable current-snapshot pointer
/// now survives the reboot, its applied metadata is adopted, and the engine is
/// restored from it.
#[tokio::test]
async fn boot_restores_engine_from_the_durable_snapshot_instead_of_deleting_it() {
    let snap_dir = unique_log_dir("snap-reboot").join("snapshots");

    // Boot 1: a state machine over an engine that has a deployed process.
    // Simulate an applied index (as openraft's `apply` would), then snapshot —
    // which writes the `.bin` AND the durable current-snapshot pointer.
    let applied = LogId::new(crate::oraft::leader_id(1, 0), 42);
    {
        let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        src.with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy")
                .1
                .blocking_wait();
        })
        .await;
        let mut src_sm: Arc<PartitionStateMachine> = Arc::new(
            PartitionStateMachine::new(src, 0, snap_dir.clone(), None, 0).expect("state machine"),
        );
        src_sm
            .meta()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_last_applied(Some(applied));
        let mut builder = src_sm.get_snapshot_builder().await;
        let _ = builder.build_snapshot().await.expect("build snapshot");
    }

    // The durable pointer and the snapshot body it names are both on disk.
    assert!(
        snapshot_ptr_path(&snap_dir).is_file(),
        "the current-snapshot pointer is persisted"
    );

    // Boot 2: a BRAND-NEW, EMPTY engine + state machine reopens the same
    // snapshot dir (the rejoin). The old code would delete the snapshot here.
    let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    assert!(
        dst.with(|j| j.state().processes.is_empty()).await,
        "the fresh engine starts empty"
    );
    let dst_sm: Arc<PartitionStateMachine> = Arc::new(
        PartitionStateMachine::new(dst.clone(), 0, snap_dir.clone(), None, 0)
            .expect("reopen state machine"),
    );

    // The snapshot was RETAINED (not deleted) and its applied metadata adopted.
    assert!(
        read_snapshot_ptr(&snap_dir).is_some(),
        "the snapshot survived the reboot"
    );
    let (last_applied, _) = dst_sm.clone().applied_state().await.expect("applied state");
    assert_eq!(
        last_applied,
        Some(applied),
        "boot adopts the snapshot's applied index (so openraft only replays the tail)"
    );

    // Restoring seeds the fresh engine with the snapshotted state.
    dst_sm
        .restore_from_current_snapshot()
        .await
        .expect("restore from snapshot");
    assert!(
        !dst.with(|j| j.state().processes.is_empty()).await,
        "the deployed process is recovered from the snapshot, not from a (purged) log"
    );
}

/// #4059: the snapshot an INSTALL published (not a local build) is a real
/// restart recovery point: a brand-new engine over the same snapshot dir
/// adopts its applied index and reads the engine state back from its body.
#[tokio::test]
async fn an_installed_snapshot_is_read_back_after_a_restart() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = DirGuard(unique_log_dir("4059-install-restart"));
    let snap_dir = dir.0.join("snapshots");
    let open = |engine: &DeepthiHandle| {
        Arc::new(
            PartitionStateMachine::new(engine.clone(), 0, snap_dir.clone(), None, 0)
                .expect("state machine"),
        )
    };
    let applied = LogId::new(crate::oraft::leader_id(1, 0), 42);

    // The leader's snapshot at index 42, as the bytes a transfer delivers.
    let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    src.with(|j| {
        j.apply_command_at(deploy_command(), 1)
            .expect("deploy")
            .1
            .blocking_wait();
    })
    .await;
    let mut src_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
    src_sm
        .meta()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .set_last_applied(Some(applied));
    let mut builder = src_sm.get_snapshot_builder().await;
    let mut snap = builder.build_snapshot().await.expect("build snapshot");
    let mut bytes = Vec::new();
    snap.snapshot
        .read_to_end(&mut bytes)
        .await
        .expect("read snapshot body");

    // Boot 1: an empty replica receives and installs it, then stops.
    {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let mut sm = open(&engine);
        let mut received = sm
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving snapshot");
        received.write_all(&bytes).await.expect("write body");
        received.flush().await.expect("flush body");
        sm.install_snapshot(&snap.meta, received)
            .await
            .expect("install snapshot");
    }

    // Boot 2: nothing survives but the snapshot dir.
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let sm = open(&engine);
    let (last_applied, _) = sm.clone().applied_state().await.expect("applied state");
    assert_eq!(
        last_applied,
        Some(applied),
        "the installed index is adopted"
    );
    assert!(
        engine.with(|j| j.state().processes.is_empty()).await,
        "the fresh engine starts empty"
    );
    sm.restore_from_current_snapshot()
        .await
        .expect("restore from the installed snapshot");
    let expected = src.with(|j| j.state().processes.clone()).await;
    assert!(!expected.is_empty(), "the source has a deployed process");
    assert_eq!(
        engine.with(|j| j.state().processes.clone()).await,
        expected,
        "the engine state is read back from the installed snapshot"
    );
}

/// The purge-hole → snapshot-fallback boot detector (issue #111): a node that
/// rejoins after being down longer than the leader's log-retention window has
/// a committed index beyond what its local snapshot covers, and the log entries
/// needed to replay that gap have been purged. Hosting from such a log trips
/// openraft's defensive `LogIndexNotFound`, so the caller must host a fresh
/// receiver instead. This pins the exact boundary: a hole is flagged only when
/// `committed` is beyond the snapshot AND the reapply range is purged; a
/// snapshot that already covers `committed`, a retained tail that still holds
/// the range, and an empty/uncommitted dir are all NOT holes.
#[tokio::test]
async fn durable_log_purge_hole_detection_pins_the_boundary() {
    use openraft::storage::RaftLogStorage;

    fn lid(index: u64) -> LogId {
        LogId::new(crate::oraft::leader_id(1, 0), index)
    }

    // Build a durable dir with the given committed/last_purged markers (via the
    // real log store, which persists `state.json`) and, when `snap_last` is
    // Some, a durable current-snapshot pointer covering that index.
    async fn setup(committed: Option<u64>, purged: Option<u64>, snap_last: Option<u64>) -> PathBuf {
        let dir = unique_log_dir("purge-hole");
        {
            let mut store = crate::raft_logstore::RaftLogStore::open(&dir).expect("open store");
            if let Some(c) = committed {
                store
                    .save_committed(Some(lid(c)))
                    .await
                    .expect("save committed");
            }
            if let Some(p) = purged {
                // `purge` persists `state.json` with BOTH markers, so committing
                // first then purging leaves a durable (committed, last_purged).
                store.purge(lid(p)).await.expect("purge");
            }
        }
        if let Some(s) = snap_last {
            let snap_dir = dir.join("snapshots");
            std::fs::create_dir_all(&snap_dir).expect("snap dir");
            let bin = snap_dir.join("snap-test.bin");
            std::fs::write(&bin, b"x").expect("snap body");
            let stored = StoredSnapshot::new(
                SnapshotMeta {
                    last_log_id: Some(lid(s)),
                    last_membership: StoredMembership::default(),
                },
                bin,
            );
            write_snapshot_ptr(&snap_dir, &stored).expect("write snapshot ptr");
        }
        dir
    }

    // HOLE: committed=100 is beyond snapshot=10, and the reapply range (10,100]
    // is purged (last_purged=50). Hosting on-disk would trip LogIndexNotFound.
    let hole = setup(Some(100), Some(50), Some(10)).await;
    assert!(
        durable_log_has_purge_hole(&hole),
        "purged reapply range is a hole"
    );

    // HOLE: no snapshot at all, and the log is purged below the commit point.
    let no_snap = setup(Some(100), Some(50), None).await;
    assert!(
        durable_log_has_purge_hole(&no_snap),
        "no snapshot + purged log is a hole"
    );

    // NOT a hole: the snapshot already covers the committed point (reapply no-op).
    let covered = setup(Some(100), Some(50), Some(100)).await;
    assert!(
        !durable_log_has_purge_hole(&covered),
        "snapshot covers committed"
    );

    // NOT a hole: the retained tail still holds the reapply range
    // (last_purged=10 <= last_applied=10, so entries (10,100] are present).
    let retained = setup(Some(100), Some(10), Some(10)).await;
    assert!(
        !durable_log_has_purge_hole(&retained),
        "retained tail covers the range"
    );

    // NOT a hole: a fresh/empty dir with nothing committed hosts normally.
    let empty = setup(None, None, None).await;
    assert!(
        !durable_log_has_purge_hole(&empty),
        "no committed marker is not a hole"
    );
}

#[tokio::test]
async fn durable_log_survives_restart_and_replays() {
    let log_dir = unique_log_dir("restart");

    // Boot 1: deploy a process through a crash-durable Raft log, then stop the
    // node (simulating a crash) — the engine state machine is volatile, so all
    // that persists is the durable log under `log_dir`.
    {
        let part = RaftPartition::bootstrap_single_durable(
            0,
            0,
            "http://self".into(),
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            &log_dir,
        )
        .await
        .expect("bootstrap durable raft");

        let deploy_events = part.propose(deploy_command(), 1_000).await.expect("deploy");
        assert!(
            deploy_events
                .iter()
                .any(|e| matches!(e, Event::ProcessDeployed { .. })),
            "deploy applied on first boot (got {deploy_events:?})"
        );
        part.raft.shutdown().await.expect("clean shutdown");
    }

    // Boot 2: a brand-new, EMPTY engine + state machine reopens the same log
    // directory. If the durable log replays correctly, the previously deployed
    // process is known again — so creating an instance of it must succeed even
    // though nothing about the deploy lived in this process's memory.
    {
        let part = RaftPartition::bootstrap_single_durable(
            0,
            0,
            "http://self".into(),
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            &log_dir,
        )
        .await
        .expect("recover durable raft");

        let create_events = part
            .propose(
                Command::CreateInstance {
                    process_id: "p".into(),
                    variables: Default::default(),
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: None,
                    version: None,
                },
                2_000,
            )
            .await
            .expect("create after recovery");
        assert!(
            create_events
                .iter()
                .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })),
            "the deploy replayed from the durable log, so create succeeded \
             after restart (got {create_events:?})"
        );
        part.raft.shutdown().await.expect("clean shutdown");
    }

    let _ = std::fs::remove_dir_all(&log_dir);
}

// ---- #1405: an environmental (off-heap read) failure during apply must fail
// the replica CLOSED (StorageError → Raft core shutdown), never advance
// `last_applied` past a command a healthy replica applied; and a DETERMINISTIC
// rejection must NOT drop the independent later commands of the same batch. ----

/// A service-task process whose instance parks on the `demo-work` job (the
/// cold-spillable shape the #1388 journal tests use).
fn wait_process_command() -> Command {
    let proc = ProcessBuilder::new("w")
        .start_event("s")
        .service_task("t", "demo-work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid wait process");
    Command::DeployProcess(proc)
}

/// Drives `sm.apply` with one Normal entry carrying `commands` at `index`,
/// returning the outcome. This is the exact function openraft calls when a
/// committed entry reaches a replica.
#[allow(
    clippy::result_large_err,
    reason = "test helper returning openraft's StorageError verbatim; the production apply signature is fixed by the RaftStateMachine trait"
)]
async fn apply_entry(
    sm: &Arc<PartitionStateMachine>,
    index: u64,
    commands: Vec<ReplicatedCommand>,
) -> Result<Vec<ReplicatedResponse>, StorageError> {
    let entry = crate::oraft::Entry {
        log_id: LogId::new(crate::oraft::leader_id(1, 0), index),
        payload: EntryPayload::Normal(ReplicatedBatch::new(commands)),
    };
    sm.apply_entries(vec![entry]).await
}

/// #4603: an entry's journaled record carries the latest instant its commands
/// were proposed with, never the applying replica's clock, so every voter's
/// read model dates the entry's rows identically.
#[tokio::test]
async fn applied_entry_records_the_proposed_instant_on_every_replica() {
    let mut recorded = Vec::new();
    for replica in 0..2 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let (tx, rx) = std::sync::mpsc::channel();
        engine
            .with(move |j| j.set_exporter(tx, Arc::new(AtomicU64::new(0))))
            .await;
        let sm = Arc::new(PartitionStateMachine::new_temp(engine, 0).expect("snapshot dir"));
        let command = ReplicatedCommand::new;
        apply_entry(
            &sm,
            1,
            vec![
                command(wait_process_command(), 9_000),
                command(Command::create_instance("w"), 7_000),
            ],
        )
        .await
        .expect("applies");
        apply_entry(&sm, 2, vec![command(Command::create_instance("w"), 9_500)])
            .await
            .expect("applies");
        let instants: Vec<(u64, u64)> = rx
            .try_iter()
            .flat_map(|b| b.events.iter().cloned().collect::<Vec<_>>())
            .filter_map(|e| match e {
                Event::RaftEntryApplied { index, at_ms, .. } => Some((index, at_ms)),
                _ => None,
            })
            .collect();
        assert_eq!(instants, [(1, 9_000), (2, 9_500)], "replica {replica}");
        recorded.push(instants);
    }
    assert_eq!(recorded[0], recorded[1]);
}

/// `parent` calls `child`, which runs a chain of `len` pass-through
/// gateways: each instance fits a small budget the call tree exceeds.
fn budget_call_chain(len: usize) -> Vec<Command> {
    let mut child = nanobpmn_engine_core::ProcessBuilder::new("chain-child").start_event("cs");
    let mut prev = "cs".to_string();
    for i in 0..len {
        let id = format!("t{i}");
        child = child.exclusive_gateway(&id).connect(&prev, &id);
        prev = id;
    }
    let child = child.end_event("ce").connect(&prev, "ce").build().unwrap();
    let parent = nanobpmn_engine_core::ProcessBuilder::new("chain-parent")
        .start_event("ps")
        .call_activity("call", "chain-child")
        .end_event("pe")
        .connect("ps", "call")
        .connect("call", "pe")
        .build()
        .unwrap();
    vec![
        Command::DeployProcess(child),
        Command::DeployProcess(parent),
    ]
}

/// #2370 upgrade boundary, RF3 mixed membership (two HEAD members, one
/// previous-release member) replaying the same log of wire bytes: a
/// previous-release leader's per-instance entry, then a HEAD leader's
/// call-tree entry. Every member decodes each entry's bytes with its OWN
/// release's decoder. Where a member can apply an entry, it records events
/// and keys identical to every other member's; where it cannot (the
/// previous-release member on a call-tree entry), it fails closed and
/// applies nothing, never different events. The previous-release member's
/// apply is modelled by HEAD's apply path under the per-instance scope,
/// which is what the stamp selects; its decoder is the verbatim v0.15.0
/// wire shape. The two entries really differ in behaviour (per-instance
/// completes, call-tree parks), so the stamp alone decides the semantics.
#[tokio::test]
async fn budget_semantics_stamp_yields_identical_events_on_every_replica() {
    const BUDGET: u32 = 12;
    let mut legacy = ReplicatedCommand::new(Command::create_instance("chain-parent"), 3);
    legacy.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
    let mut deploys: Vec<ReplicatedCommand> = budget_call_chain(8)
        .into_iter()
        .map(|c| ReplicatedCommand::new(c, 1))
        .collect();
    for d in &mut deploys {
        d.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
    }
    let log: Vec<Vec<u8>> = [
        deploys,
        vec![legacy],
        vec![ReplicatedCommand::new(
            Command::create_instance("chain-parent"),
            4,
        )],
    ]
    .into_iter()
    .map(|items| serde_json::to_vec(&ReplicatedBatch::new(items)).unwrap())
    .collect();

    let mut replicas: Vec<Vec<Option<Vec<Vec<Event>>>>> = Vec::new();
    for previous in [false, false, true] {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| j.set_activation_budget_for_test(BUDGET))
            .await;
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        let mut out = Vec::new();
        for (index, bytes) in log.iter().enumerate() {
            if previous
                && serde_json::from_slice::<previous_release::ReplicatedBatch>(bytes).is_err()
            {
                out.push(None);
                continue;
            }
            let batch: ReplicatedBatch = serde_json::from_slice(bytes).expect("HEAD decodes");
            let applied = apply_entry(&sm, index as u64 + 1, batch.items)
                .await
                .expect("apply");
            out.push(Some(
                applied
                    .into_iter()
                    .flat_map(|r| r.items.into_iter().map(|i| Arc::unwrap_or_clone(i.events)))
                    .collect(),
            ));
        }
        replicas.push(out);
    }
    let (head, prev) = (&replicas[0], &replicas[2]);
    assert_eq!(replicas[0], replicas[1], "HEAD members agree");
    assert_eq!(
        prev[..2],
        head[..2],
        "previous release agrees on its entries"
    );
    assert!(
        prev[2].is_none(),
        "previous release fails closed on the call-tree entry"
    );
    let incident = |events: &Option<Vec<Vec<Event>>>| {
        events
            .iter()
            .flatten()
            .flatten()
            .any(|e| matches!(e, Event::IncidentRaised { .. }))
    };
    assert!(
        !incident(&head[1]),
        "the legacy entry applies per-instance budgets"
    );
    assert!(
        incident(&head[2]),
        "the stamped entry shares the call-tree budget"
    );
}

/// #2370 cross-release replica test (previous release <-> HEAD, RF3,
/// mixed membership). The previous-release member's events are NOT
/// modelled by HEAD code: they are the checked-in output of the previous
/// release's own engine (`fixtures/budget_cross_release.json`, generated by
/// `scripts/budget-cross-release/gen.sh` from the last pre-#2370 build —
/// v0.15.0 predates the activation budget altogether). The same command
/// log is replayed through every member:
///
/// - entries a previous-release leader proposed (per-instance stamp, the
///   legacy `command` key): the two HEAD members apply them through the
///   real Raft apply path and must produce events — and therefore keys —
///   identical to the previous release's;
/// - an entry a HEAD leader proposed (call-tree stamp): both HEAD members
///   agree, and the previous-release member's own decoder refuses it
///   (upgrade boundary, fail closed), so it never applies different events.
#[tokio::test]
async fn budget_semantics_cross_release_events_and_keys_match_previous_release() {
    const BUDGET: u32 = 12;
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../fixtures/budget_cross_release.json"))
            .expect("fixture");
    let previous_entries = fixture["entries"].as_array().expect("entries");
    assert_eq!(previous_entries.len(), 3);

    // The log: the previous release's commands as its leader wrote them,
    // then the same create under a HEAD leader's call-tree stamp.
    let mut log: Vec<Vec<u8>> = Vec::new();
    let mut previous_events: Vec<Option<serde_json::Value>> = Vec::new();
    for entry in previous_entries {
        let command: Command =
            serde_json::from_value(entry["command"].clone()).expect("previous command");
        let mut item = ReplicatedCommand::new(command, entry["now"].as_u64().expect("now"));
        item.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
        log.push(serde_json::to_vec(&ReplicatedBatch::new(vec![item])).unwrap());
        previous_events.push(Some(entry["events"].clone()));
    }
    let head_command: Command =
        serde_json::from_value(previous_entries[2]["command"].clone()).expect("create command");
    log.push(
        serde_json::to_vec(&ReplicatedBatch::new(vec![ReplicatedCommand::new(
            head_command,
            4,
        )]))
        .unwrap(),
    );
    // The previous-release member decodes with its own (verbatim) decoder.
    for (index, bytes) in log.iter().enumerate() {
        let decodes = serde_json::from_slice::<previous_release::ReplicatedBatch>(bytes).is_ok();
        assert_eq!(
            decodes,
            index < 3,
            "previous-release decode of entry {index}"
        );
    }
    previous_events.push(None);

    let mut head_members: Vec<Vec<serde_json::Value>> = Vec::new();
    for _ in 0..2 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| j.set_activation_budget_for_test(BUDGET))
            .await;
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        let mut out = Vec::new();
        for (index, bytes) in log.iter().enumerate() {
            let batch: ReplicatedBatch = serde_json::from_slice(bytes).expect("HEAD decodes");
            let applied = apply_entry(&sm, index as u64 + 1, batch.items)
                .await
                .expect("apply");
            let events: Vec<&Event> = applied
                .iter()
                .flat_map(|r| r.items.iter().flat_map(|i| i.events.iter()))
                .collect();
            out.push(serde_json::to_value(events).unwrap());
        }
        head_members.push(out);
    }
    assert_eq!(head_members[0], head_members[1], "HEAD members agree");
    for (index, previous) in previous_events.iter().enumerate() {
        match previous {
            Some(previous) => assert_eq!(
                &head_members[0][index], previous,
                "entry {index}: HEAD must produce the previous release's events and keys"
            ),
            None => {
                let incident = |events: &serde_json::Value| {
                    events
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|e| e.get("IncidentRaised").is_some())
                };
                assert!(
                    !incident(&head_members[0][2]) && incident(&head_members[0][index]),
                    "the stamp alone selects the semantics: the legacy create completes, \
                     the call-tree create parks"
                );
            }
        }
    }
}

fn nested_list_command(depth: usize) -> Command {
    let mut v = nanobpmn_engine_core::Value::Int(1);
    for _ in 0..depth {
        v = nanobpmn_engine_core::Value::List(vec![v]);
    }
    Command::create_instance_with(
        "p",
        std::collections::BTreeMap::from([("x".to_string(), v)]),
    )
}

/// #2390 review: a client value nested 100 lists deep is plain-JSON
/// decodable, but its tagged log encoding is not, so it must be refused
/// before `client_write` rather than at apply time.
#[test]
fn too_deep_payload_is_refused_before_the_log() {
    let mut marked = ReplicatedCommand::new(nested_list_command(100), 1);
    let json = serde_json::to_string(&marked).unwrap();
    assert!(
        serde_json::from_str::<ReplicatedCommand>(&json).is_err(),
        "the tagged entry must exceed the decoder limit (else this guard is moot)"
    );
    // Legacy (unmarked) entries propose exactly as before.
    assert!(pre_log_rejection(&marked).is_none());
    marked.enable_stored_value_bounds();
    let rejected = pre_log_rejection(&marked).expect("refused pre-log");
    assert!(rejected.events.is_empty());
    let expected = engine_error_status_for(
        marked.command.kind(),
        &nanobpmn_engine_core::EngineError::ValueTooDeep {
            max: nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH,
        },
    );
    assert_eq!(rejected.error, Some(expected));
    assert_eq!(rejected.error.as_ref().map(|e| e.0), Some(400));

    // At the bound (the leaf counts as a level) it proposes and decodes.
    let mut at_bound = ReplicatedCommand::new(
        nested_list_command(nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH - 1),
        1,
    );
    at_bound.enable_stored_value_bounds();
    assert!(pre_log_rejection(&at_bound).is_none());
    let json = serde_json::to_string(&at_bound).unwrap();
    serde_json::from_str::<ReplicatedCommand>(&json).expect("at-bound entry decodes");
}

/// #2390 wire shape of the input-bounds mark: omitted when unset (so an
/// entry is byte-identical to the previous release's), round-trips when
/// set, decodes as unset when absent, and is counted by `approx_bytes`.
/// #2277: the start-admission stamp is additive — an unstamped entry is
/// byte-identical to a legacy one, the stamp round-trips, the size
/// accounting charges exactly its bytes, and only commands that can start
/// an instance on the engine's initiative are ever stamped.
#[test]
fn start_admission_shed_stamp_wire_shape() {
    let plain = ReplicatedCommand::new(Command::TriggerTimers { now: 5 }, 1);
    let plain_json = serde_json::to_string(&plain).unwrap();
    assert!(!plain_json.contains("start_admission_shed"), "{plain_json}");
    let back: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
    assert!(!back.start_admission_shed);

    let mut stamped = plain.clone();
    stamped.shed_engine_starts();
    assert!(stamped.start_admission_shed);
    let stamped_json = serde_json::to_string(&stamped).unwrap();
    assert!(
        stamped_json.contains(r#","start_admission_shed":true"#),
        "{stamped_json}"
    );
    let back: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
    assert!(back.start_admission_shed);
    assert!(
        stamped_json.contains(r#""cluster_version":3"#),
        "{stamped_json}"
    );
    assert_eq!(
        stamped.approx_bytes() - plain.approx_bytes(),
        (stamped_json.len() - plain_json.len()) as u64
    );
    // Combined with earlier latches the version digit is charged once.
    for (ack, bounds) in [(true, false), (false, true), (true, true)] {
        let mut base = plain.clone();
        base.start_dispatch_ack = ack;
        base.stored_value_bounds = bounds;
        let mut both = base.clone();
        both.shed_engine_starts();
        let base_json = serde_json::to_string(&base).unwrap();
        let both_json = serde_json::to_string(&both).unwrap();
        assert!(both_json.contains(r#""cluster_version":3"#), "{both_json}");
        assert_eq!(
            both.approx_bytes() - base.approx_bytes(),
            (both_json.len() - base_json.len()) as u64,
            "{both_json}"
        );
        assert!(serde_json::from_str::<ReplicatedCommand>(&both_json).is_ok());
    }

    // A command that cannot start an instance keeps its legacy entry.
    let mut job = ReplicatedCommand::new(Command::complete_job(7), 1);
    job.shed_engine_starts();
    assert!(!job.start_admission_shed);
}

#[test]
fn stored_value_bounds_mark_wire_shape() {
    let plain = ReplicatedCommand::new(Command::create_instance("p"), 1);
    let plain_json = serde_json::to_string(&plain).unwrap();
    assert!(!plain_json.contains("stored_value_bounds"), "{plain_json}");
    let back: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
    assert!(!back.stored_value_bounds);
    assert_eq!(
        back.input_bounds(),
        nanobpmn_engine_core::InputBounds::Legacy
    );

    let mut marked = plain.clone();
    marked.enable_stored_value_bounds();
    let marked_json = serde_json::to_string(&marked).unwrap();
    assert!(
        marked_json.contains(r#","stored_value_bounds":true"#),
        "{marked_json}"
    );
    let back: ReplicatedCommand = serde_json::from_str(&marked_json).unwrap();
    assert!(back.stored_value_bounds);
    assert_eq!(
        back.input_bounds(),
        nanobpmn_engine_core::InputBounds::Bounded
    );
    assert_eq!(
        STORED_VALUE_BOUNDS_FIELD_BYTES,
        r#","stored_value_bounds":true"#.len() as u64
    );
    assert_eq!(
        marked.approx_bytes() - plain.approx_bytes(),
        STORED_VALUE_BOUNDS_FIELD_BYTES + STORED_VALUE_BOUNDS_CLUSTER_VERSION_FIELD_BYTES
    );
    assert_eq!(
        STORED_VALUE_BOUNDS_CLUSTER_VERSION_FIELD_BYTES,
        r#","cluster_version":2"#.len() as u64
    );
    let mut both = marked.clone();
    both.start_dispatch_ack = true;
    let mut start_only = plain.clone();
    start_only.start_dispatch_ack = true;
    assert_eq!(
        both.approx_bytes() - start_only.approx_bytes(),
        STORED_VALUE_BOUNDS_FIELD_BYTES
    );
    let both_json = serde_json::to_string(&both).unwrap();
    assert!(serde_json::from_str::<ReplicatedCommand>(&both_json).is_ok());
}

/// #2608 wire shape of the v2 mark: omitted when unset, set only on an
/// entry also marked v1, round-trips to `SharedEvalBudget`, stamps
/// cluster version 4 and is counted by `approx_bytes`.
#[test]
fn stored_value_bounds_v2_mark_wire_shape() {
    use nanobpmn_engine_core::InputBounds;
    let plain = ReplicatedCommand::new(Command::create_instance("p"), 1);
    // v2 extends v1: an entry not marked for v1 is left unmarked.
    let mut unmarked = plain.clone();
    unmarked.enable_stored_value_bounds_v2();
    assert!(!unmarked.stored_value_bounds_v2);

    let mut v1 = plain.clone();
    v1.enable_stored_value_bounds();
    let v1_json = serde_json::to_string(&v1).unwrap();
    assert!(!v1_json.contains("stored_value_bounds_v2"), "{v1_json}");
    let back: ReplicatedCommand = serde_json::from_str(&v1_json).unwrap();
    assert_eq!(back.input_bounds(), InputBounds::Bounded);

    let mut v2 = v1.clone();
    v2.enable_stored_value_bounds_v2();
    let v2_json = serde_json::to_string(&v2).unwrap();
    assert!(
        v2_json.contains(r#","stored_value_bounds_v2":true"#),
        "{v2_json}"
    );
    assert!(v2_json.contains(r#""cluster_version":4"#), "{v2_json}");
    let back: ReplicatedCommand = serde_json::from_str(&v2_json).unwrap();
    assert!(back.stored_value_bounds_v2);
    assert_eq!(back.input_bounds(), InputBounds::SharedEvalBudget);
    assert_eq!(
        STORED_VALUE_BOUNDS_V2_FIELD_BYTES,
        r#","stored_value_bounds_v2":true"#.len() as u64
    );
    assert_eq!(
        v2.approx_bytes() - v1.approx_bytes(),
        STORED_VALUE_BOUNDS_V2_FIELD_BYTES
    );
    // A v2 mark without v1 is a shape no leader writes: fail closed.
    let err = serde_json::from_str::<ReplicatedCommand>(
        r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"stored_value_bounds_v2":true,"cluster_version":4}"#,
    )
    .err()
    .map(|e| e.to_string())
    .unwrap_or_default();
    assert!(err.contains("without"), "{err}");
}

/// #2608 previous-release decoder regression: v0.18.0
/// (`SUPPORTED_CLUSTER_VERSION` = 2) applies `stored_value_bounds` entries
/// but ignores the unknown `stored_value_bounds_v2` flag, so a v2-marked
/// entry must carry a cluster version past it — the old decoder then
/// refuses the entry instead of replaying it under v1 semantics. A
/// v1-only entry keeps the version v0.18.0 accepts.
#[test]
fn bounds_v2_marked_entry_is_rejected_by_previous_release_decoder() {
    const V0_18_0_SUPPORTED_CLUSTER_VERSION: u32 = 2;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for start_dispatch_ack in [false, true] {
        let mut entry = ReplicatedCommand::new(Command::cancel_instance(1), 1);
        entry.start_dispatch_ack = start_dispatch_ack;
        entry.enable_stored_value_bounds();
        let v1 = serde_json::to_string(&entry).unwrap();
        assert!(cluster_version(&v1) <= V0_18_0_SUPPORTED_CLUSTER_VERSION);
        entry.enable_stored_value_bounds_v2();
        let v2 = serde_json::to_string(&entry).unwrap();
        assert!(
            cluster_version(&v2) > V0_18_0_SUPPORTED_CLUSTER_VERSION,
            "{v2}"
        );
        // A #2277 build (cluster version 3) also ignores the v2 flag.
        assert!(
            cluster_version(&v2) > CLUSTER_VERSION_START_ADMISSION_SHED,
            "{v2}"
        );
    }
}

/// #2277 previous-release decoder regression: a release supporting at
/// most `CLUSTER_VERSION_STORED_VALUE_BOUNDS` ignores the unknown
/// `start_admission_shed` flag, so a stamped entry must carry a cluster
/// version past it — the old decoder then refuses it on local log
/// reload instead of starting the withheld instances.
#[test]
fn shed_stamped_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = 2;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for (ack, bounds) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        entry.start_dispatch_ack = ack;
        entry.stored_value_bounds = bounds;
        let unstamped = serde_json::to_string(&entry).unwrap();
        assert!(cluster_version(&unstamped) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        entry.shed_engine_starts();
        let stamped = serde_json::to_string(&entry).unwrap();
        assert!(
            cluster_version(&stamped) > PREVIOUS_SUPPORTED_CLUSTER_VERSION,
            "{stamped}"
        );
    }
    // A stamped entry whose version does not match its flags fails closed.
    let err = serde_json::from_str::<ReplicatedCommand>(
        r#"{"command":{"TriggerTimers":{"now":1}},"now":1,"start_admission_shed":true,"cluster_version":2,"stored_value_bounds":true}"#,
    )
    .err()
    .map(|e| e.to_string())
    .unwrap_or_default();
    assert!(err.contains("does not match its latch flags"), "{err}");
}

/// #2390 previous-release decoder regression: v0.17.0 (`SUPPORTED_CLUSTER_VERSION`
/// = 1) ignores the unknown `stored_value_bounds` flag, so a marked entry
/// must carry a cluster version past it — the old decoder then refuses the
/// entry (downgrade error) instead of replaying it under legacy semantics.
/// Unmarked entries keep the previous release's wire shape.
#[test]
fn bounds_marked_entry_is_rejected_by_previous_release_decoder() {
    const V0_17_0_SUPPORTED_CLUSTER_VERSION: u32 = 1;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for start_dispatch_ack in [false, true] {
        let mut entry = ReplicatedCommand::new(Command::cancel_instance(1), 1);
        entry.start_dispatch_ack = start_dispatch_ack;
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(cluster_version(&unmarked) <= V0_17_0_SUPPORTED_CLUSTER_VERSION);
        entry.enable_stored_value_bounds();
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(
            cluster_version(&marked) > V0_17_0_SUPPORTED_CLUSTER_VERSION,
            "{marked}"
        );
    }
    // A marked entry whose stamp does not match its flags fails closed.
    let err = serde_json::from_str::<ReplicatedCommand>(
        r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"stored_value_bounds":true}"#,
    )
    .err()
    .map(|e| e.to_string())
    .unwrap_or_default();
    assert!(err.contains("does not match its latch flags"), "{err}");
}

/// #2390 cross-release replica test (previous release <-> HEAD, mixed
/// membership). The previous-release member's events are NOT modelled by
/// HEAD code: they are the checked-in output of v0.17.0's own engine
/// (`fixtures/bounds_cross_release.json`, generated by
/// `scripts/bounds-cross-release/gen.sh`), one command just above each
/// limit the budget audit added. The same log is replayed through two HEAD
/// members via the real Raft apply path:
///
/// - unmarked entries (what a leader writes before every member advertises
///   `stored-value-bounds-v1`, and everything a previous release wrote)
///   must produce events — and therefore keys — identical to the previous
///   release's;
/// - the same commands marked for the bounds: both HEAD members agree, and
///   every limit takes effect (an incident per FEEL limit, the deep
///   command value refused). Such an entry never ships to a member without
///   the capability (`a_bounds_marked_entry_requires_stored_value_bounds`).
#[tokio::test]
async fn input_bounds_cross_release_events_and_keys_match_previous_release() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../fixtures/bounds_cross_release.json"))
            .expect("fixture");
    let entries = fixture["entries"].as_array().expect("entries");
    assert_eq!(entries.len(), 10);
    let log = |marked: bool| -> Vec<ReplicatedCommand> {
        entries
            .iter()
            .map(|e| {
                let command: Command =
                    serde_json::from_value(e["command"].clone()).expect("command");
                let mut item = ReplicatedCommand::new(command, e["now"].as_u64().expect("now"));
                item.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
                item.stored_value_bounds = marked;
                item
            })
            .collect()
    };
    let mut runs: Vec<Vec<serde_json::Value>> = Vec::new();
    for marked in [false, false, true, true] {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        let mut out = Vec::new();
        for (index, item) in log(marked).into_iter().enumerate() {
            // Through the wire, as a follower receives it.
            let bytes = serde_json::to_vec(&ReplicatedBatch::new(vec![item])).unwrap();
            let batch: ReplicatedBatch = serde_json::from_slice(&bytes).expect("decodes");
            let applied = apply_entry(&sm, index as u64 + 1, batch.items)
                .await
                .expect("apply");
            let events: Vec<&Event> = applied
                .iter()
                .flat_map(|r| r.items.iter().flat_map(|i| i.events.iter()))
                .collect();
            out.push(serde_json::to_value(events).unwrap());
        }
        runs.push(out);
    }
    assert_eq!(runs[0], runs[1], "HEAD members agree on unmarked entries");
    assert_eq!(runs[2], runs[3], "HEAD members agree on marked entries");
    for (index, entry) in entries.iter().enumerate() {
        assert_eq!(
            runs[0][index], entry["events"],
            "entry {index}: an unmarked entry must produce the previous release's events and keys"
        );
    }
    let incident = |events: &serde_json::Value| {
        events
            .as_array()
            .into_iter()
            .flatten()
            .any(|e| e.get("IncidentRaised").is_some())
    };
    let marked = &runs[2];
    // Entries 5..8: the FEEL depth, dotted target and sort-step limits
    // raise an incident; the over-long clock yields null either way.
    assert!(incident(&marked[5]) && incident(&marked[6]) && incident(&marked[7]));
    assert_eq!(
        marked[8], runs[0][8],
        "clock text past the bound is null in both"
    );
    // Entry 9: the deep command value is refused, so it journals nothing.
    assert_eq!(marked[9], serde_json::json!([]));
    assert!(runs[0][5..].iter().all(|e| !incident(e)));
}

/// #2370: an entry carrying a budget stamp this build does not know (one
/// built in memory, bypassing the decode check) fails closed at apply and
/// journals nothing, instead of running under guessed semantics.
#[tokio::test]
async fn unknown_budget_semantics_fails_the_entry_closed() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
    let mut item = ReplicatedCommand::new(deploy_command(), 1);
    item.budget_semantics = BUDGET_SEMANTICS_CURRENT + 1;
    assert!(apply_entry(&sm, 1, vec![item]).await.is_err());
    assert!(
        engine
            .with(|j| j.engine().state().processes.is_empty())
            .await,
        "the failed entry journals nothing"
    );
}

/// Boots a single-partition state machine over a fresh engine backed by a
/// cold-spill store at `store_path`, returning the engine handle + SM.
async fn cold_backed_sm(
    store_path: &std::path::Path,
) -> (DeepthiHandle, Arc<PartitionStateMachine>) {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    engine
        .with({
            let store_path = store_path.to_path_buf();
            move |j| {
                let store = Arc::new(
                    nano_server_storage::varspill::VarSpillStore::open(Some(&store_path))
                        .expect("open cold-spill store"),
                );
                j.set_cold_spill(store, 1, 0);
            }
        })
        .await;
    let sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
    (engine, sm)
}

/// Deploys `wait_process_command`, creates an instance, activates its
/// `demo-work` job, then expires the activation lock (entry 4) so the instance
/// goes idle and becomes cold-spillable. Returns `(job_key, instance_key)`.
async fn setup_parked_job(sm: &Arc<PartitionStateMachine>, engine: &DeepthiHandle) -> (u64, u64) {
    let setup = [
        ReplicatedCommand::new(wait_process_command(), 1),
        ReplicatedCommand::new(Command::create_instance("w"), 2),
        ReplicatedCommand::new(Command::activate_jobs("demo-work", "w", 1, 60_000, 3), 3),
        // Release the activation lock so the parked instance goes idle and is
        // cold-spillable (a locked job keeps its instance hot).
        ReplicatedCommand::new(Command::ExpireJobs { now: 64_000 }, 64_000),
    ];
    let mut job_key = None;
    for (i, cmd) in setup.into_iter().enumerate() {
        let outcome = apply_entry(sm, (i + 1) as u64, vec![cmd])
            .await
            .expect("setup entry applies");
        if i == 2 {
            job_key = outcome[0].items[0].events.iter().find_map(|e| match e {
                Event::JobActivated { job_key, .. } => Some(*job_key),
                _ => None,
            });
        }
    }
    let job_key = job_key.expect("activation produced a job");
    let instance_key = engine
        .with(|j| j.state().instances.keys().next().copied())
        .await
        .expect("one live instance");
    (job_key, instance_key)
}

/// Corrupts `instance_key`'s cold row in the store at `store_path` so any
/// read of it fails environmentally (`EngineError::InstanceUnavailable`).
fn corrupt_cold_row(store_path: &std::path::Path, instance_key: u64) {
    let conn = rusqlite::Connection::open(store_path).expect("open store");
    assert_eq!(
        conn.execute(
            "UPDATE cold SET snapshot = 'not-json{{' WHERE key = ?1",
            [instance_key as i64],
        )
        .expect("corrupt"),
        1
    );
}

/// The core defect (#1405): a batch whose LATER command hits an unreadable
/// cold row on this replica must fail the WHOLE entry closed — `last_applied`
/// must NOT advance and the failed command must journal nothing — so a healthy
/// peer that applies the batch does not diverge from this replica.
#[tokio::test]
async fn apply_fails_closed_on_unreadable_state_instead_of_advancing_last_applied() {
    let store_dir = unique_log_dir("1405-failclosed");
    std::fs::create_dir_all(&store_dir).expect("store dir");
    let store_path = store_dir.join("replica.sqlite");
    let (engine, sm) = cold_backed_sm(&store_path).await;
    let (job_key, instance_key) = setup_parked_job(&sm, &engine).await;

    // Spill the instance cold, then corrupt its row so the CompleteJob read
    // fails environmentally on THIS replica.
    engine
        .with(|j| assert_eq!(j.force_cold_spill_all(), 1, "spilled cold"))
        .await;
    corrupt_cold_row(&store_path, instance_key);

    // A batch [deploy, complete_job]: the deploy succeeds, the completion hits
    // the unreadable row. The whole entry must abort closed at index 5.
    let batch = vec![
        ReplicatedCommand::new(deploy_command(), 5),
        ReplicatedCommand::new(Command::complete_job(job_key), 6),
    ];
    let refused = apply_entry(&sm, 5, batch).await;
    assert!(refused.is_err(), "the impaired replica fails closed");
    let (applied, _) = sm.clone().applied_state().await.expect("applied_state");
    assert_eq!(
        applied.map(|l| l.index),
        Some(4),
        "last_applied stays at the pre-batch index (4), never advanced past the \
         command a healthy replica applied"
    );

    let _ = std::fs::remove_dir_all(&store_dir);
}

/// Finding #2 (data loss): a batch mixing a DETERMINISTIC rejection with an
/// independent later valid command must apply the valid command — the
/// rejection is per-command, not a batch abort. `[CompleteJob(unknown),
/// DeployProcess(valid)]` must still deploy.
#[tokio::test]
async fn deterministic_rejection_does_not_drop_later_independent_commands() {
    let store_dir = unique_log_dir("1405-detrej");
    std::fs::create_dir_all(&store_dir).expect("store dir");
    let store_path = store_dir.join("replica.sqlite");
    let (engine, sm) = cold_backed_sm(&store_path).await;

    // Entry 1: [CompleteJob(unknown key) -> deterministic JobNotFound,
    //           DeployProcess(valid) -> must still apply].
    let batch = vec![
        ReplicatedCommand::new(Command::complete_job(999_999), 1),
        ReplicatedCommand::new(deploy_command(), 2),
    ];
    let outcome = apply_entry(&sm, 1, batch)
        .await
        .expect("the entry applies (no environmental failure)");
    let items = &outcome[0].items;
    assert_eq!(items.len(), 2, "both commands get a per-command outcome");
    assert!(
        items[0].error.is_some(),
        "the unknown-job completion is a per-command rejection (got {:?})",
        items[0]
    );
    assert!(
        items[1].error.is_none() && !items[1].events.is_empty(),
        "the independent valid deploy is NOT dropped by the earlier rejection \
         (got {:?})",
        items[1]
    );
    // The deploy actually landed in replicated state.
    let procs = engine.with(|j| j.state().processes.len()).await;
    assert_eq!(
        procs, 1,
        "the valid deploy was applied, not silently dropped"
    );
    // And the entry was consumed (last_applied advanced) — deterministic
    // rejections keep replicas in lockstep.
    let (applied, _) = sm.clone().applied_state().await.expect("applied_state");
    assert_eq!(applied.map(|l| l.index), Some(1));

    let _ = std::fs::remove_dir_all(&store_dir);
}

/// Spawns an engine over the durable SEGMENTED journal rooted at `dir`
/// (replaying whatever it already holds).
fn durable_engine(dir: &std::path::Path) -> DeepthiHandle {
    let (journal, _) = Journal::open_segmented(dir).expect("open segmented journal");
    DeepthiHandle::spawn(journal, 0, None)
}

/// Attaches the cold-spill store at `store_path` to `engine`.
async fn attach_cold(engine: &DeepthiHandle, store_path: &std::path::Path) {
    let store_path = store_path.to_path_buf();
    engine
        .with(move |j| {
            let store = Arc::new(
                nano_server_storage::varspill::VarSpillStore::open(Some(&store_path))
                    .expect("open cold-spill store"),
            );
            j.set_cold_spill(store, 1, 0);
        })
        .await;
}

/// Deterministically shuts a durable engine down: swaps its journal out of
/// the actor and drops it HERE, which joins the journal's writer thread
/// (`Journal::drop`). On return every acked write is on disk and no writer
/// still holds the journal open — so a reopen can never race the old
/// writer (the detached actor thread drops only the in-memory stand-in).
async fn shutdown_engine(engine: DeepthiHandle) {
    let journal = engine
        .with(|j| std::mem::replace(j, Journal::in_memory_partition(0)))
        .await;
    drop(engine);
    drop(journal);
}

/// The commands of the entry the impaired replica fails closed on: a
/// DETERMINISTIC rejection, a NON-IDEMPOTENT create, then the completion
/// that hits the unreadable cold row.
fn failing_entry(job_key: u64) -> Vec<ReplicatedCommand> {
    vec![
        ReplicatedCommand::new(Command::complete_job(999_999), 5),
        ReplicatedCommand::new(Command::create_instance("w"), 6),
        ReplicatedCommand::new(Command::complete_job(job_key), 7),
    ]
}

/// Crash/restart proof (#1405): an impaired replica fails closed on a
/// committed entry `[CompleteJob(unknown), CreateInstance, CompleteJob(
/// unreadable)]` whose NON-IDEMPOTENT create already ran against live
/// state. Entry-level atomicity means the journal saw NONE of it: reopening
/// the real disk-backed journal shows zero instances from the entry and an
/// applied index still at the previous entry. Re-applying after the store
/// heals yields exactly one new instance, byte-identical to a clean replica
/// — with the deterministic rejection ahead of the create in the same
/// entry (the old per-command-ordinal drift shape).
#[tokio::test]
async fn failed_closed_entry_journals_nothing_and_reapplies_exactly_once() {
    let store_dir = unique_log_dir("1405-restart");
    std::fs::create_dir_all(&store_dir).expect("store dir");
    let store_path = store_dir.join("replica.sqlite");
    let journal_dir = store_dir.join("journal");

    // Phase 1: the impaired replica fails closed on entry 5.
    let (job_key, instance_key) = {
        let engine = durable_engine(&journal_dir);
        attach_cold(&engine, &store_path).await;
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        let (job_key, instance_key) = setup_parked_job(&sm, &engine).await;
        engine
            .with(|j| assert_eq!(j.force_cold_spill_all(), 1, "spilled cold"))
            .await;
        corrupt_cold_row(&store_path, instance_key);
        assert!(apply_entry(&sm, 5, failing_entry(job_key)).await.is_err());
        let (applied, _) = sm.clone().applied_state().await.expect("applied_state");
        assert_eq!(applied.map(|l| l.index), Some(4));
        drop(sm);
        shutdown_engine(engine).await;
        (job_key, instance_key)
    };

    // Phase 2: RESTART over the same durable journal. NOTHING of entry 5
    // is journaled: no instance from its create, applied index still 4.
    let engine2 = durable_engine(&journal_dir);
    let keys: Vec<u64> = engine2
        .with(|j| j.state().instances.keys().copied().collect())
        .await;
    assert_eq!(
        keys,
        vec![instance_key],
        "only the setup instance: the failed-closed entry's create was never journaled"
    );
    assert_eq!(
        engine2.with(|j| j.raft_applied().map(|(i, _)| i)).await,
        Some(4),
        "the journal's applied-entry record still names entry 4"
    );

    heal_cold_row(&store_path, instance_key);
    attach_cold(&engine2, &store_path).await;
    let sm2: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine2.clone(), 0).expect("sm"));
    sm2.seed_last_applied_from_journal()
        .await
        .expect("seed from journal");
    let (seeded, _) = sm2.clone().applied_state().await.expect("applied_state");
    assert_eq!(seeded.map(|l| l.index), Some(4), "seeded from the journal");

    let recovered = apply_entry(&sm2, 5, failing_entry(job_key))
        .await
        .expect("the healed replica re-applies the entry");
    let items = &recovered[0].items;
    assert!(
        items[0].error.is_some(),
        "the unknown-job rejection replicates"
    );
    assert!(
        items[1].error.is_none() && items[2].error.is_none(),
        "create + completion apply after recovery (got {items:?})"
    );
    let created = items
        .iter()
        .flat_map(|i| i.events.iter())
        .filter(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
        .count();
    assert_eq!(created, 1, "the create executed exactly once");

    // Parity with a CLEAN replica that applied the same entry first time.
    let clean_dir = unique_log_dir("1405-restart-clean");
    std::fs::create_dir_all(&clean_dir).expect("clean store dir");
    let (clean_engine, clean_sm) = cold_backed_sm(&clean_dir.join("replica.sqlite")).await;
    let (clean_job, _) = setup_parked_job(&clean_sm, &clean_engine).await;
    assert_eq!(clean_job, job_key, "same key sequence on the clean replica");
    let clean = apply_entry(&clean_sm, 5, failing_entry(job_key))
        .await
        .expect("clean replica applies the entry");
    assert!(clean[0].items[1].error.is_none() && clean[0].items[2].error.is_none());

    let recovered_snapshot = engine2.with(|j| j.engine().snapshot()).await;
    let clean_snapshot = clean_engine.with(|j| j.engine().snapshot()).await;
    assert_eq!(
        recovered_snapshot.state, clean_snapshot.state,
        "recovered replica is byte-identical to the clean replica"
    );

    drop(sm2);
    shutdown_engine(engine2).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    let _ = std::fs::remove_dir_all(&clean_dir);
}

/// Heals `instance_key`'s cold row at `store_path` with the bytes a
/// healthy replica holds after [`setup_parked_job`].
fn heal_cold_row(store_path: &std::path::Path, instance_key: u64) {
    let snap = {
        let mut e = nanobpmn_engine_core::Engine::with_partition(0);
        let _ = e.apply_command_at(wait_process_command(), 1).expect("d");
        let _ = e
            .apply_command_at(Command::create_instance("w"), 2)
            .expect("c");
        let _ = e
            .apply_command_at(Command::activate_jobs("demo-work", "w", 1, 60_000, 3), 3)
            .expect("a");
        let _ = e
            .apply_command_at(Command::ExpireJobs { now: 64_000 }, 64_000)
            .expect("x");
        e.snapshot_instance(instance_key)
            .expect("instance snapshot")
    };
    let store =
        nano_server_storage::varspill::VarSpillStore::open(Some(store_path)).expect("reopen store");
    store.put_cold(instance_key, &snap).expect("heal the row");
}

/// Fencing after an abort (#1405): once an entry fails closed, the live
/// engine holds its partial, non-durable effects, so even after the cold
/// read CLEARS a periodic checkpoint must not persist them. Abort → heal →
/// checkpoint tick → restart: the journal-rebuilt replica holds no trace of
/// the refused entry, so re-applying it creates exactly once.
#[tokio::test]
async fn aborted_entry_fences_checkpoints_until_rebuilt() {
    let store_dir = unique_log_dir("1405-fence");
    std::fs::create_dir_all(&store_dir).expect("store dir");
    let store_path = store_dir.join("replica.sqlite");
    let journal_dir = store_dir.join("journal");
    let job_key = {
        let engine = durable_engine(&journal_dir);
        attach_cold(&engine, &store_path).await;
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        let (job_key, instance_key) = setup_parked_job(&sm, &engine).await;
        engine
            .with(|j| assert_eq!(j.force_cold_spill_all(), 1, "spilled cold"))
            .await;
        corrupt_cold_row(&store_path, instance_key);
        assert!(apply_entry(&sm, 5, failing_entry(job_key)).await.is_err());
        // The cold read clears, then the periodic checkpoint ticks.
        heal_cold_row(&store_path, instance_key);
        assert!(engine.with(|j| j.is_fenced()).await, "fenced after abort");
        assert!(
            engine.with(|j| j.snapshot_and_rotate()).await.is_none(),
            "a checkpoint of the aborted prefix is refused"
        );
        assert!(
            engine
                .with(|j| j.snapshot_and_rotate_lean())
                .await
                .is_none()
        );
        assert!(engine.with(|j| j.try_engine_snapshot()).await.is_none());
        // The streaming capture paths (production non-lean checkpoint loop
        // and the Raft snapshot builder) are fenced too.
        assert!(
            engine
                .with(|j| j.streaming_snapshot_and_rotate())
                .await
                .is_none(),
            "a streaming checkpoint of the aborted prefix is refused"
        );
        assert!(
            engine
                .with(|j| j.streaming_snapshot_parts())
                .await
                .is_none(),
            "a Raft snapshot capture of the aborted prefix is refused"
        );
        let mut builder = sm.clone().get_snapshot_builder().await;
        assert!(
            builder.build_snapshot().await.is_err(),
            "the Raft snapshot builder fails closed while fenced"
        );
        // Leader-local soft activation bypasses `apply_command_at`; it too
        // must hand out no work from the aborted prefix.
        assert!(
            engine
                .with(|j| j.select_activatable_job_keys("demo-work", 10, u64::MAX / 2, false))
                .await
                .is_empty()
        );
        assert!(
            engine
                .with(|j| j.activate_jobs_with_fetch("demo-work", "x", 10, 1, 1, Vec::new()))
                .await
                .is_empty()
        );
        assert!(
            engine
                .with(move |j| j.resident_activated_job(job_key))
                .await
                .is_none()
        );
        assert!(
            engine
                .with(|j| j.apply_command_at(Command::create_instance("w"), 9))
                .await
                .is_err_and(|e| e.is_environmental()),
            "no further mutation while fenced"
        );
        drop(sm);
        shutdown_engine(engine).await;
        job_key
    };
    let engine = durable_engine(&journal_dir);
    assert_eq!(
        engine.with(|j| j.state().instances.len()).await,
        1,
        "only the setup instance: nothing of the refused entry was checkpointed"
    );
    attach_cold(&engine, &store_path).await;
    let sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
    sm.seed_last_applied_from_journal().await.expect("seed");
    let out = apply_entry(&sm, 5, failing_entry(job_key))
        .await
        .expect("re-apply after rebuild");
    let created = out[0]
        .items
        .iter()
        .flat_map(|i| i.events.iter())
        .filter(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
        .count();
    assert_eq!(created, 1);
    assert_eq!(
        engine.with(|j| j.state().instances.len()).await,
        2,
        "no duplicate"
    );
    drop(sm);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&store_dir);
}

/// #2241 review: the repair probe takes the partition's LOG dir (the one
/// `bootstrap_member` is given) and must find the snapshot the state
/// machine wrote under its `snapshots/` subdirectory — probing the log dir
/// itself saw every real compaction as "missing" and fenced the owner.
#[tokio::test]
async fn durable_snapshot_index_probes_the_log_dirs_snapshot_subdir() {
    let dir = unique_log_dir("2241-durable-snap");
    let snap_dir = dir.join("snapshots");
    assert_eq!(durable_snapshot_index(&dir), None);
    let engine = durable_engine(&dir.join("journal"));
    let mut sm = Arc::new(
        PartitionStateMachine::new(engine.clone(), 0, snap_dir.clone(), None, 0).expect("sm"),
    );
    apply_entry(
        &sm,
        1,
        vec![ReplicatedCommand::new(wait_process_command(), 1)],
    )
    .await
    .expect("1");
    let mut builder = sm.get_snapshot_builder().await;
    let _ = builder.build_snapshot().await.expect("snapshot at 1");
    drop(builder);
    drop(sm);
    shutdown_engine(engine).await;
    assert_eq!(durable_snapshot_index(&dir), Some(1));
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4303 review: the hand-off target probe discards ONLY a positively
/// unseeded directory; unreadable, corrupt or ambiguous state is an error,
/// never "unseeded" (the infallible `durable_snapshot_index` folds all of
/// these into `None`).
#[test]
fn handoff_target_probe_fails_closed_on_unclassifiable_state() {
    let dir = unique_log_dir("4303-probe");
    // Missing and empty directories are unseeded.
    assert_eq!(
        probe_handoff_target_dir(&dir).expect("missing"),
        HandoffTargetDir::Unseeded
    );
    std::fs::create_dir_all(dir.join("snapshots")).expect("mkdir");
    std::fs::write(dir.join("vote.json"), b"").expect("vote");
    std::fs::write(
        dir.join("state.json"),
        br#"{"last_purged":null,"committed":null}"#,
    )
    .expect("state");
    assert_eq!(
        probe_handoff_target_dir(&dir).expect("empty"),
        HandoffTargetDir::Unseeded
    );
    // A commit marker without a published snapshot is ambiguous.
    std::fs::write(
        dir.join("state.json"),
        br#"{"last_purged":null,"committed":{"leader_id":{"term":1,"node_id":1},"index":3}}"#,
    )
    .expect("state");
    assert!(probe_handoff_target_dir(&dir).is_err());
    std::fs::write(dir.join("state.json"), b"{not json").expect("state");
    assert!(probe_handoff_target_dir(&dir).is_err());
    // A purge marker is recorded history too, even with no commit.
    std::fs::write(
        dir.join("state.json"),
        br#"{"last_purged":{"leader_id":{"term":1,"node_id":1},"index":2},"committed":null}"#,
    )
    .expect("state");
    assert!(probe_handoff_target_dir(&dir).is_err());
    // Valid JSON that is not an object is unclassifiable.
    for non_object in [&b"[]"[..], b"null", b"1", b"\"x\""] {
        std::fs::write(dir.join("state.json"), non_object).expect("state");
        assert!(probe_handoff_target_dir(&dir).is_err());
    }
    std::fs::remove_file(dir.join("state.json")).expect("rm");
    // Replicated entries without a published snapshot are ambiguous.
    std::fs::write(dir.join("seg-00000000000000000001.ndjson"), b"{}\n").expect("seg");
    assert!(probe_handoff_target_dir(&dir).is_err());
    std::fs::remove_file(dir.join("seg-00000000000000000001.ndjson")).expect("rm");
    // A malformed pointer is corrupt, not unseeded.
    let ptr = dir.join("snapshots").join("current-snapshot.json");
    std::fs::write(&ptr, b"garbage").expect("ptr");
    assert!(probe_handoff_target_dir(&dir).is_err());
    assert_eq!(
        durable_snapshot_index(&dir),
        None,
        "the infallible probe folds it"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4303 review: a published pointer whose body is present classifies as
/// seeded at its index; the same pointer naming a missing body is an error.
#[tokio::test]
async fn handoff_target_probe_classifies_a_published_snapshot() {
    let dir = unique_log_dir("4303-probe-seeded");
    let snap_dir = dir.join("snapshots");
    let engine = durable_engine(&dir.join("journal"));
    let mut sm = Arc::new(
        PartitionStateMachine::new(engine.clone(), 0, snap_dir.clone(), None, 0).expect("sm"),
    );
    apply_entry(
        &sm,
        1,
        vec![ReplicatedCommand::new(wait_process_command(), 1)],
    )
    .await
    .expect("1");
    let mut builder = sm.get_snapshot_builder().await;
    let _ = builder.build_snapshot().await.expect("snapshot at 1");
    drop(builder);
    drop(sm);
    shutdown_engine(engine).await;
    assert_eq!(
        probe_handoff_target_dir(&dir).expect("seeded"),
        HandoffTargetDir::Seeded(1)
    );
    for entry in std::fs::read_dir(&snap_dir).expect("ls") {
        let path = entry.expect("entry").path();
        if path.extension().is_some_and(|e| e == "bin") {
            std::fs::remove_file(path).expect("rm body");
        }
    }
    assert!(
        probe_handoff_target_dir(&dir).is_err(),
        "a pointer naming a missing body"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Boot-state selection (#1405): a durable journal AHEAD of the Raft
/// snapshot must win. Restoring the older snapshot over the journal-rebuilt
/// engine would discard the journaled suffix and make openraft re-execute
/// it — a duplicate `ProcessInstanceCreated` and shifted key counters.
#[tokio::test]
async fn boot_prefers_a_journal_ahead_of_an_older_snapshot() {
    let dir = unique_log_dir("1405-boot-newest");
    let journal_dir = dir.join("journal");
    let snap_dir = dir.join("snapshots");
    let new_sm = |engine: &DeepthiHandle| -> Arc<PartitionStateMachine> {
        Arc::new(
            PartitionStateMachine::new(engine.clone(), 0, snap_dir.clone(), None, 0).expect("sm"),
        )
    };
    let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
    let before = {
        let engine = durable_engine(&journal_dir);
        let mut sm = new_sm(&engine);
        apply_entry(&sm, 1, one(wait_process_command(), 1))
            .await
            .expect("1");
        apply_entry(&sm, 2, one(Command::create_instance("w"), 2))
            .await
            .expect("2");
        let mut builder = sm.get_snapshot_builder().await;
        let _ = builder.build_snapshot().await.expect("snapshot at 2");
        apply_entry(&sm, 3, one(Command::create_instance("w"), 3))
            .await
            .expect("3");
        let state = engine.with(|j| j.engine().snapshot().state).await;
        drop(sm);
        shutdown_engine(engine).await;
        state
    };
    let engine = durable_engine(&journal_dir);
    let sm = new_sm(&engine);
    let (adopted, _) = sm.clone().applied_state().await.expect("applied");
    assert_eq!(adopted.map(|l| l.index), Some(2), "the snapshot is older");
    sm.restore_newest_boot_state().await.expect("boot state");
    let (applied, _) = sm.clone().applied_state().await.expect("applied");
    assert_eq!(
        applied.map(|l| l.index),
        Some(3),
        "the journal's index wins"
    );
    let after = engine.with(|j| j.engine().snapshot().state).await;
    assert_eq!(
        after, before,
        "journal state kept: no suffix lost, no counter shift"
    );
    drop(sm);
    shutdown_engine(engine).await;

    // The converse: a snapshot strictly AHEAD of the journal is restored.
    let fresh = unique_log_dir("1405-boot-snapshot-ahead").join("journal");
    let engine = durable_engine(&fresh);
    let sm = new_sm(&engine);
    sm.restore_newest_boot_state().await.expect("boot state");
    assert_eq!(engine.with(|j| j.state().instances.len()).await, 1);
    let (applied, _) = sm.clone().applied_state().await.expect("applied");
    assert_eq!(applied.map(|l| l.index), Some(2), "the snapshot's index");
    drop(sm);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(fresh.parent().expect("parent"));
}

/// Adopting a NEWER Raft snapshot over an older journal must make that
/// snapshot the journal's recovery base (#1405). Otherwise, once a later
/// entry is journaled (with a newer applied-entry record), the next restart
/// prefers the journal — which never held the snapshot's state — and loses
/// everything only the snapshot carried. Restart must yield snapshot +
/// suffix, identical to a peer that applied every entry.
#[tokio::test]
async fn adopted_snapshot_becomes_the_journal_recovery_base() {
    let dir = unique_log_dir("1405-adopt-base");
    let snap_dir = dir.join("snapshots");
    let new_sm = |engine: &DeepthiHandle, snaps: &std::path::Path| {
        Arc::new(
            PartitionStateMachine::new(engine.clone(), 0, snaps.to_path_buf(), None, 0)
                .expect("sm"),
        )
    };
    let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
    // The reference peer: entries 1..=3, a snapshot at 3, then entry 4.
    let expected = {
        let engine = durable_engine(&dir.join("peer"));
        let mut sm = new_sm(&engine, &snap_dir);
        apply_entry(&sm, 1, one(wait_process_command(), 1))
            .await
            .expect("1");
        for i in 2..=3 {
            apply_entry(&sm, i, one(Command::create_instance("w"), i))
                .await
                .expect("create");
        }
        let mut builder = sm.get_snapshot_builder().await;
        let _ = builder.build_snapshot().await.expect("snapshot at 3");
        apply_entry(&sm, 4, one(Command::create_instance("w"), 4))
            .await
            .expect("4");
        let state = engine.with(|j| j.engine().snapshot().state).await;
        drop(sm);
        shutdown_engine(engine).await;
        state
    };
    // A replica whose journal only reached entry 1 (its own snapshots
    // elsewhere), then boots over the shared NEWER snapshot at 3.
    let journal_dir = dir.join("replica");
    {
        let engine = durable_engine(&journal_dir);
        let sm = new_sm(&engine, &dir.join("own-snapshots"));
        apply_entry(&sm, 1, one(wait_process_command(), 1))
            .await
            .expect("1");
        drop(sm);
        shutdown_engine(engine).await;
    }
    {
        let engine = durable_engine(&journal_dir);
        let sm = new_sm(&engine, &snap_dir);
        sm.restore_newest_boot_state()
            .await
            .expect("adopt snapshot");
        let (applied, _) = sm.clone().applied_state().await.expect("applied");
        assert_eq!(applied.map(|l| l.index), Some(3), "snapshot adopted");
        apply_entry(&sm, 4, one(Command::create_instance("w"), 4))
            .await
            .expect("4");
        drop(sm);
        shutdown_engine(engine).await;
    }
    // Restart: the journal (now at 4) wins and must hold the snapshot base.
    let engine = durable_engine(&journal_dir);
    let sm = new_sm(&engine, &snap_dir);
    sm.restore_newest_boot_state().await.expect("boot state");
    let (applied, _) = sm.clone().applied_state().await.expect("applied");
    assert_eq!(applied.map(|l| l.index), Some(4), "the journal wins");
    let after = engine.with(|j| j.engine().snapshot().state).await;
    assert_eq!(after, expected, "snapshot + suffix, nothing lost");
    drop(sm);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A RUNTIME snapshot install (openraft's `install_snapshot`, a lagging
/// replica catching up) must make the installed state the journal's recovery
/// base exactly like boot-time adoption (#1405) — both go through the one
/// `adopt_engine_snapshot` routine. Otherwise: journal at entry 1, install a
/// snapshot at 3, journal entry 4, restart -> the journal (now at 4) wins but
/// only holds entries 1 and 4, silently losing every snapshot-only instance.
#[tokio::test]
async fn runtime_installed_snapshot_becomes_the_journal_recovery_base() {
    let dir = unique_log_dir("1405-install-base");
    let new_sm = |engine: &DeepthiHandle, snaps: &std::path::Path| {
        Arc::new(
            PartitionStateMachine::new(engine.clone(), 0, snaps.to_path_buf(), None, 0)
                .expect("sm"),
        )
    };
    let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
    // The reference peer: entries 1..=3, a snapshot at 3, then entry 4.
    let peer = durable_engine(&dir.join("peer"));
    let mut peer_sm = new_sm(&peer, &dir.join("peer-snapshots"));
    apply_entry(&peer_sm, 1, one(wait_process_command(), 1))
        .await
        .expect("1");
    for i in 2..=3 {
        apply_entry(&peer_sm, i, one(Command::create_instance("w"), i))
            .await
            .expect("create");
    }
    let mut builder = peer_sm.get_snapshot_builder().await;
    let snap = builder.build_snapshot().await.expect("snapshot at 3");
    let mut bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        let mut reader = snap.snapshot;
        reader.read_to_end(&mut bytes).await.expect("read body");
    }
    apply_entry(&peer_sm, 4, one(Command::create_instance("w"), 4))
        .await
        .expect("4");
    let expected = peer.with(|j| j.engine().snapshot().state).await;
    drop(peer_sm);
    shutdown_engine(peer).await;

    // A replica whose journal reached only entry 1 installs the snapshot at
    // runtime, then journals entry 4.
    let journal_dir = dir.join("replica");
    let snaps = dir.join("replica-snapshots");
    {
        let engine = durable_engine(&journal_dir);
        let mut sm = new_sm(&engine, &snaps);
        apply_entry(&sm, 1, one(wait_process_command(), 1))
            .await
            .expect("1");
        let mut received = sm
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving");
        {
            use tokio::io::AsyncWriteExt;
            received.write_all(&bytes).await.expect("write body");
            received.flush().await.expect("flush body");
        }
        sm.install_snapshot(&snap.meta, received)
            .await
            .expect("install snapshot");
        apply_entry(&sm, 4, one(Command::create_instance("w"), 4))
            .await
            .expect("4");
        drop(sm);
        shutdown_engine(engine).await;
    }
    // Crash-restart: the journal (at 4) wins and must hold the installed base.
    let engine = durable_engine(&journal_dir);
    let sm = new_sm(&engine, &snaps);
    sm.restore_newest_boot_state().await.expect("boot state");
    let (applied, _) = sm.clone().applied_state().await.expect("applied");
    assert_eq!(applied.map(|l| l.index), Some(4), "the journal wins");
    let after = engine.with(|j| j.engine().snapshot().state).await;
    assert_eq!(after, expected, "installed snapshot + suffix, nothing lost");
    drop(sm);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A LEGACY snapshot body (pre-#1405: decodes with `raft_applied = None`)
/// adopted at runtime and interrupted BEFORE the Raft snapshot pointer is
/// published must still boot at the snapshot's applied index: the
/// checkpointed base derives its applied record from the snapshot's Raft
/// meta. Otherwise the restart keeps the adopted engine state but seeds
/// `last_applied = None`, and openraft re-executes the committed creates.
#[tokio::test]
async fn legacy_snapshot_adoption_interrupted_before_pointer_keeps_applied_index() {
    let dir = unique_log_dir("1405-legacy-adopt");
    let new_sm = |engine: &DeepthiHandle, snaps: &std::path::Path| {
        Arc::new(
            PartitionStateMachine::new(engine.clone(), 0, snaps.to_path_buf(), None, 0)
                .expect("sm"),
        )
    };
    let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
    let peer = durable_engine(&dir.join("peer"));
    let mut peer_sm = new_sm(&peer, &dir.join("peer-snapshots"));
    apply_entry(&peer_sm, 1, one(wait_process_command(), 1))
        .await
        .expect("1");
    for i in 2..=3 {
        apply_entry(&peer_sm, i, one(Command::create_instance("w"), i))
            .await
            .expect("create");
    }
    let mut builder = peer_sm.get_snapshot_builder().await;
    let snap = builder.build_snapshot().await.expect("snapshot at 3");
    let mut bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        let mut reader = snap.snapshot;
        reader.read_to_end(&mut bytes).await.expect("read body");
    }
    let expected = peer.with(|j| j.engine().snapshot().state).await;
    drop(peer_sm);
    shutdown_engine(peer).await;
    let mut legacy =
        nano_server_storage::snapstream::read_streaming_engine_snapshot_from(&bytes[..])
            .expect("decode body");
    legacy.raft_applied = None;

    let journal_dir = dir.join("replica");
    let snaps = dir.join("replica-snapshots");
    {
        let engine = durable_engine(&journal_dir);
        let sm = new_sm(&engine, &snaps);
        apply_entry(&sm, 1, one(wait_process_command(), 1))
            .await
            .expect("1");
        // Adopt + checkpoint, then "crash" before the pointer is published.
        sm.adopt_engine_snapshot(legacy, &snap.meta)
            .await
            .expect("adopt");
        drop(sm);
        shutdown_engine(engine).await;
    }
    let engine = durable_engine(&journal_dir);
    let sm = new_sm(&engine, &snaps);
    sm.restore_newest_boot_state().await.expect("boot state");
    let (applied, _) = sm.clone().applied_state().await.expect("applied");
    assert_eq!(
        applied.map(|l| l.index),
        Some(3),
        "the adopted base carries the snapshot's applied index"
    );
    let after = engine.with(|j| j.engine().snapshot().state).await;
    assert_eq!(after, expected, "adopted state survives the crash");
    drop(sm);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1405: snapshot adoption must hold the journal checkpoint permit from
/// BEFORE the engine restore through the base publication. Otherwise a
/// periodic checkpoint could capture the adopted state (overwriting its
/// variables) before adoption publishes the rebase floor. Barrier: the test
/// holds the permit; adoption must not touch the engine until it is freed.
#[tokio::test]
async fn adoption_holds_checkpoint_permit_across_restore_and_publication() {
    let dir = unique_log_dir("1405-adopt-permit");
    let new_sm = |engine: &DeepthiHandle, snaps: &std::path::Path| {
        Arc::new(
            PartitionStateMachine::new(engine.clone(), 0, snaps.to_path_buf(), None, 0)
                .expect("sm"),
        )
    };
    let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
    let peer = durable_engine(&dir.join("peer"));
    let mut peer_sm = new_sm(&peer, &dir.join("peer-snapshots"));
    apply_entry(&peer_sm, 1, one(wait_process_command(), 1))
        .await
        .expect("1");
    for i in 2..=3 {
        apply_entry(&peer_sm, i, one(Command::create_instance("w"), i))
            .await
            .expect("create");
    }
    let mut builder = peer_sm.get_snapshot_builder().await;
    let snap = builder.build_snapshot().await.expect("snapshot at 3");
    let mut bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        let mut reader = snap.snapshot;
        reader.read_to_end(&mut bytes).await.expect("read body");
    }
    let expected = peer.with(|j| j.engine().snapshot().state).await;
    drop(peer_sm);
    shutdown_engine(peer).await;
    let captured = nano_server_storage::snapstream::read_streaming_engine_snapshot_from(&bytes[..])
        .expect("decode body");

    let engine = durable_engine(&dir.join("replica"));
    let sm = new_sm(&engine, &dir.join("replica-snapshots"));
    apply_entry(&sm, 1, one(wait_process_command(), 1))
        .await
        .expect("1");
    let before = engine.with(|j| j.engine().snapshot().state).await;
    let seg = engine
        .with(|j| j.seg_shared())
        .await
        .expect("segmented journal");
    let held = seg.try_checkpoint_permit().expect("gate free");
    let meta = snap.meta.clone();
    let adopting = tokio::spawn({
        let sm = Arc::clone(&sm);
        async move { sm.adopt_engine_snapshot(captured, &meta).await }
    });
    // Deterministic barrier: adoption signals just before it waits on the
    // permit. Had it restored the engine first, the state check below
    // would observe the adopted state.
    sm.adoption_permit_waiting().notified().await;
    assert!(!adopting.is_finished(), "adoption waits for the permit");
    assert_eq!(
        engine.with(|j| j.engine().snapshot().state).await,
        before,
        "the engine is not restored while another checkpoint holds the permit"
    );
    drop(held);
    adopting.await.expect("join").expect("adopt");
    assert_eq!(engine.with(|j| j.engine().snapshot().state).await, expected);
    assert!(
        seg.try_checkpoint_permit().is_some(),
        "the permit is released after publication"
    );
    drop(sm);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4569: an adoption reads the journal's retained history off the engine
/// thread, so the partition answers however long that takes. Barrier: a cold
/// archive file that is a FIFO, which blocks its reader until the test closes
/// it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_answers_while_an_adoption_reads_the_retained_history() {
    let dir = unique_log_dir("4569-adopt-responsive");
    let engine = durable_engine(&dir.join("replica"));
    let sm = Arc::new(
        PartitionStateMachine::new(engine.clone(), 0, dir.join("snapshots"), None, 0).expect("sm"),
    );
    apply_entry(
        &sm,
        1,
        vec![ReplicatedCommand::new(wait_process_command(), 1)],
    )
    .await
    .expect("1");
    let captured = engine.with(|j| j.engine_snapshot()).await;
    let seg = engine
        .with(|j| j.seg_shared())
        .await
        .expect("segmented journal");
    let fifo = seg
        .dir
        .join("journal.cold.00000000000000000000.00000000000000000001.jsonl.z");
    let made = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("mkfifo");
    assert!(made.success());

    let meta = SnapshotMeta {
        last_log_id: Some(LogId::new(crate::oraft::leader_id(1, 0), 1)),
        ..Default::default()
    };
    let adopting = tokio::spawn({
        let sm = Arc::clone(&sm);
        async move { sm.adopt_engine_snapshot(captured, &meta).await }
    });
    // Opening the write end returns once the adoption has opened the file.
    let writer = tokio::task::spawn_blocking(move || {
        std::fs::OpenOptions::new()
            .write(true)
            .open(&fifo)
            .expect("open the FIFO")
    })
    .await
    .expect("join");
    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        engine.with(|j| j.raft_applied()),
    )
    .await;
    assert!(!adopting.is_finished(), "the history is still being read");
    drop(writer);
    adopting.await.expect("join").expect("adopt");
    assert!(
        answered.is_ok(),
        "the engine must answer while the history is read"
    );
    drop(sm);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The round-robin start-dispatch cursor is the one engine field not
/// derived from events, so a replica seeding `last_applied` from its
/// journal (skipping command re-execution) must restore it from the
/// journaled `RaftEntryApplied` record (#1405). Otherwise the restarted
/// replica would route the next message start to a different partition
/// than a peer that never restarted.
#[tokio::test]
async fn restarted_replica_routes_round_robin_starts_like_its_peer() {
    let dir = unique_log_dir("1405-rr");
    let snaps = dir.join("snapshots");
    let new_sm = |engine: &DeepthiHandle| {
        Arc::new(PartitionStateMachine::new(engine.clone(), 0, snaps.clone(), None, 0).expect("sm"))
    };
    let boot = |path: std::path::PathBuf| async move {
        let engine = durable_engine(&path);
        engine.with(|j| j.set_num_partitions(4)).await;
        engine
    };
    let deploy = Command::DeployProcess(
        ProcessBuilder::new("m")
            .message_start_event("s", "go")
            .end_event("e")
            .connect("s", "e")
            .build()
            .expect("valid message-start process"),
    );
    let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
    let start = || Command::correlate_message("go", "");
    let journal_dir = dir.join("journal");
    // Both replicas apply entries 1..=3 (a deploy + two round-robin starts).
    let peer = boot(dir.join("peer")).await;
    let peer_sm = new_sm(&peer);
    let replica = boot(journal_dir.clone()).await;
    let replica_sm = new_sm(&replica);
    for sm in [&peer_sm, &replica_sm] {
        apply_entry(sm, 1, one(deploy.clone(), 1)).await.expect("1");
        apply_entry(sm, 2, one(start(), 2)).await.expect("2");
        apply_entry(sm, 3, one(start(), 3)).await.expect("3");
    }
    let rr = peer.with(|j| j.engine().start_dispatch_rr()).await;
    assert_eq!(rr, 2, "two round-robin starts advanced the cursor");
    // The replica restarts and seeds `last_applied` from its journal.
    drop(replica_sm);
    shutdown_engine(replica).await;
    let replica = boot(journal_dir).await;
    let replica_sm = new_sm(&replica);
    replica_sm
        .restore_newest_boot_state()
        .await
        .expect("boot state");
    let (applied, _) = replica_sm.clone().applied_state().await.expect("applied");
    assert_eq!(applied.map(|l| l.index), Some(3), "seeded from the journal");
    assert_eq!(
        replica.with(|j| j.engine().start_dispatch_rr()).await,
        rr,
        "cursor restored from the applied-entry record"
    );
    // The next start routes identically on both.
    apply_entry(&peer_sm, 4, one(start(), 4)).await.expect("4");
    apply_entry(&replica_sm, 4, one(start(), 4))
        .await
        .expect("4");
    assert_eq!(
        replica.with(|j| j.engine().snapshot()).await.state,
        peer.with(|j| j.engine().snapshot()).await.state,
    );
    assert_eq!(
        replica.with(|j| j.engine().start_dispatch_rr()).await,
        peer.with(|j| j.engine().start_dispatch_rr()).await,
    );
    // Audit (#1405): the key generator is the other scalar not stored as
    // state; it is derived from the replayed keys and must match too.
    assert_eq!(
        replica.with(|j| j.engine().snapshot().next_local).await,
        peer.with(|j| j.engine().snapshot().next_local).await,
    );
    drop(peer_sm);
    drop(replica_sm);
    shutdown_engine(peer).await;
    shutdown_engine(replica).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A torn final frame drops the WHOLE entry (#1405): a crash mid-append of
/// a two-command entry can never keep the first command without the
/// second, nor the events without the applied-entry record.
#[tokio::test]
async fn torn_final_frame_drops_the_whole_entry() {
    let dir = unique_log_dir("1405-torn");
    let journal_dir = dir.join("journal");
    {
        let engine = durable_engine(&journal_dir);
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        apply_entry(
            &sm,
            1,
            vec![ReplicatedCommand::new(wait_process_command(), 1)],
        )
        .await
        .expect("entry 1");
        let two_creates = (0..2)
            .map(|i| ReplicatedCommand::new(Command::create_instance("w"), 2 + i))
            .collect();
        apply_entry(&sm, 2, two_creates).await.expect("entry 2");
        drop(sm);
        shutdown_engine(engine).await;
    }
    // Sanity: intact, the journal holds both creates of entry 2.
    {
        let engine = durable_engine(&journal_dir);
        assert_eq!(engine.with(|j| j.state().instances.len()).await, 2);
        shutdown_engine(engine).await;
    }
    // Tear the tail of entry 2's frame (a crash mid-append).
    let active = journal_dir.join(nano_server_storage::seglog::ACTIVE_NAME);
    let len = std::fs::metadata(&active).expect("active segment").len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&active)
        .expect("open active")
        .set_len(len - 3)
        .expect("truncate");

    let engine = durable_engine(&journal_dir);
    assert_eq!(
        engine.with(|j| j.state().processes.len()).await,
        1,
        "entry 1 survives"
    );
    assert_eq!(
        engine.with(|j| j.state().instances.len()).await,
        0,
        "NEITHER create of the torn entry survives — all or nothing"
    );
    assert_eq!(
        engine.with(|j| j.raft_applied().map(|(i, _)| i)).await,
        Some(1),
        "the applied-entry record of the torn entry is gone with it"
    );
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Bootstrap without a Raft snapshot must NOT re-apply entries the durable
/// journal already holds (#1405): before the fix `last_applied` started at
/// `None`, so openraft re-applied the whole committed log on top of the
/// journal-rebuilt engine and every non-idempotent create ran twice.
#[tokio::test]
async fn bootstrap_without_snapshot_does_not_reapply_journaled_entries() {
    let dir = unique_log_dir("1405-bootstrap");
    let journal_dir = dir.join("journal");
    let log_dir = dir.join("raftlog");
    {
        let engine = durable_engine(&journal_dir);
        let part = RaftPartition::bootstrap_single_durable(
            0,
            0,
            "http://self".into(),
            engine.clone(),
            &log_dir,
        )
        .await
        .expect("bootstrap durable raft");
        part.propose(wait_process_command(), 1)
            .await
            .expect("deploy");
        part.propose(Command::create_instance("w"), 2)
            .await
            .expect("create");
        part.raft.shutdown().await.expect("clean shutdown");
        drop(part);
        shutdown_engine(engine).await;
    }
    assert!(
        read_snapshot_ptr(&snapshot_dir_of(&log_dir)).is_none(),
        "no Raft snapshot: the bootstrap path under test"
    );

    let engine = durable_engine(&journal_dir);
    assert_eq!(engine.with(|j| j.state().instances.len()).await, 1);
    let journaled = engine
        .with(|j| j.raft_applied().map(|(i, _)| i))
        .await
        .expect("the journal recorded its last applied entry");
    let part = RaftPartition::bootstrap_single_durable(
        0,
        0,
        "http://self".into(),
        engine.clone(),
        &log_dir,
    )
    .await
    .expect("recover durable raft");
    assert!(
        part.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|l| l.index)
            >= Some(journaled),
        "last_applied seeded from the journal"
    );
    assert_eq!(
        engine.with(|j| j.state().instances.len()).await,
        1,
        "the journaled create was NOT re-applied on bootstrap"
    );
    part.raft.shutdown().await.expect("clean shutdown");
    drop(part);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The opaque replication state journaled in `RaftEntryApplied` decodes back
/// to the exact log id the seed relies on (#1405).
#[test]
fn journaled_raft_state_round_trips() {
    let log_id = LogId::new(crate::oraft::leader_id(3, 1), 17);
    let json = journaled_raft_state(log_id, &StoredMembership::default(), None).expect("encode");
    let back: JournaledRaftState = serde_json::from_str(&json).expect("decode");
    assert_eq!(back.log_id(), log_id);
}

/// #1664: the chain digest rides ADDITIVELY in the journaled raft state —
/// a pre-#1664 record (no `digest`) still decodes, and a digest-free
/// record serializes exactly as before.
#[test]
fn journaled_raft_state_digest_is_additive() {
    let log_id = LogId::new(crate::oraft::leader_id(3, 1), 17);
    let legacy = journaled_raft_state(log_id, &StoredMembership::default(), None).expect("e");
    assert!(
        !legacy.contains("digest"),
        "no digest -> legacy shape: {legacy}"
    );
    let d = nano_server_storage::digest::next_entry_digest(None, 17, 0, &[]);
    let json = journaled_raft_state(log_id, &StoredMembership::default(), Some(d)).expect("e");
    let back: JournaledRaftState = serde_json::from_str(&json).expect("decode");
    assert_eq!(back.digest(), Some(d));
    assert_eq!(entry_digest_of(&json), Some(d));
}

/// #1664: the leader's digest claim rides ADDITIVELY in the replicated
/// batch — a pre-#1664 batch (no `digest`) decodes as `None` (never
/// compared), and a claim round-trips.
#[test]
fn replicated_batch_digest_claim_is_additive() {
    let legacy: ReplicatedBatch = serde_json::from_str(r#"{"items":[]}"#).expect("decode");
    assert_eq!(legacy.digest, None);
    let claim = DigestClaim {
        index: 9,
        chain: nano_server_storage::digest::next_entry_digest(None, 9, 0, &[]).chain,
    };
    let json = serde_json::to_string(&ReplicatedBatch::new(vec![]).with_digest(Some(claim)))
        .expect("encode");
    let back: ReplicatedBatch = serde_json::from_str(&json).expect("decode");
    assert_eq!(back.digest, Some(claim));
    assert!(!legacy.digest_cutover);
    let cut = serde_json::to_string(&ReplicatedBatch::new(vec![]).with_digest_cutover(true))
        .expect("encode");
    let back: ReplicatedBatch = serde_json::from_str(&cut).expect("decode");
    assert!(back.digest_cutover);
    let plain = serde_json::to_string(&ReplicatedBatch::new(vec![])).expect("encode");
    assert!(
        !plain.contains("digest"),
        "no claim -> legacy shape: {plain}"
    );
}

/// #1664: the ledger reports a divergence ONLY for a recorded, comparable
/// chain that differs — an unknown index (snapshot restore, learner
/// catch-up, an evicted window) or an incomparable chain (a different
/// base, e.g. a pre-#1664 replica that re-based) is never a false positive.
#[test]
fn digest_ledger_flags_only_real_divergence() {
    use nano_server_storage::digest::next_entry_digest;
    let ledger = DigestLedger::default();
    let a = next_entry_digest(None, 5, 0, &[]).chain;
    ledger.record(5, a);
    let same = DigestClaim { index: 5, chain: a };
    assert_eq!(ledger.check(&same), None, "equal chains agree");
    let mut other = a;
    other.hash[0] ^= 1;
    assert_eq!(
        ledger.check(&DigestClaim {
            index: 5,
            chain: other
        }),
        Some(a)
    );
    assert_eq!(
        ledger.check(&DigestClaim {
            index: 4,
            chain: other
        }),
        None,
        "unknown index"
    );
    let rebased = next_entry_digest(None, 3, 0, &[]).chain;
    assert_eq!(
        ledger.check(&DigestClaim {
            index: 5,
            chain: rebased
        }),
        None,
        "other base"
    );
    // A Blank entry keeps the chain; a gap does not invent one.
    ledger.record_unchanged(6);
    assert_eq!(
        ledger.latest_claim(),
        Some(DigestClaim { index: 6, chain: a })
    );
    ledger.record_unchanged(8);
    assert_eq!(ledger.latest_claim().map(|c| c.index), Some(6));
    // The window is bounded.
    for i in 10..(10 + DIGEST_WINDOW as u64 + 5) {
        ledger.record(i, a);
    }
    assert_eq!(
        ledger.check(&DigestClaim {
            index: 5,
            chain: other
        }),
        None,
        "evicted"
    );
    ledger.reset();
    assert_eq!(ledger.latest_claim(), None);
}

/// Polls `cond` until it holds or `timeout_ms` elapses.
async fn wait_until(timeout_ms: u64, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    loop {
        if cond() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// #2700: a command proposed inside a caller scope records that caller
/// once, as its lead `CallerAttributed` record, on the leader AND every
/// follower (the caller rides the replicated envelope, so replicas never
/// substitute their own identity), and the record reaches each replica's
/// exporter. A command proposed outside any scope (engine work) records
/// no caller.
#[tokio::test]
async fn rf3_leader_and_followers_record_the_same_caller() {
    use nanobpmn_engine_core::CallerClaims;

    use crate::raft_net::LocalCluster;

    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let mut parts = Vec::new();
    let mut exports = Vec::new();
    for id in 0u64..3 {
        let mut journal = Journal::in_memory_partition(0);
        let (tx, rx) = std::sync::mpsc::channel();
        journal.set_exporter(tx, Arc::new(std::sync::atomic::AtomicU64::new(0)));
        exports.push(rx);
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(journal, 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "node 0 should win the initial election"
    );

    let mut alice = CallerClaims::user("oidc:corp:alice");
    alice.user_groups_claims = vec!["ops".into()];
    let scoped = crate::caller::scope(
        Some(alice.clone()),
        parts[0].propose(deploy_command(), 1_000),
    )
    .await
    .expect("deploy");
    assert!(
        matches!(scoped.first(), Some(Event::CallerAttributed { caller, command, .. })
            if *caller == alice && command == "deploy_process"),
        "the caller is the command's lead record (got {scoped:?})"
    );
    let unscoped = parts[0]
        .propose(Command::create_instance("p"), 1_001)
        .await
        .expect("create");
    assert!(
        !unscoped
            .iter()
            .any(|e| matches!(e, Event::CallerAttributed { .. })),
        "engine work outside a scope records no caller"
    );

    let idx = last_log_index(&parts[0]);
    for p in &parts {
        assert!(applied_at_least(p, idx).await, "every replica applies both");
    }
    for (node, rx) in exports.iter().enumerate() {
        let mut exported = Vec::new();
        while let Ok(batch) = rx.recv_timeout(std::time::Duration::from_secs(3)) {
            exported.extend(batch.events.iter().cloned());
            if exported
                .iter()
                .any(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
            {
                break;
            }
        }
        let callers: Vec<_> = exported
            .iter()
            .filter_map(|e| match e {
                Event::CallerAttributed { caller, .. } => Some(caller.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            callers,
            vec![alice.clone()],
            "node {node} exports exactly the leader's caller once"
        );
    }
}

#[tokio::test]
async fn three_voters_replicate_and_commit() {
    use crate::raft_net::LocalCluster;

    // An in-process transport routes RPCs straight into the peers' Raft
    // instances, so this is a genuine 3-voter group (real elections, real
    // AppendEntries, real quorum), just without the network bytes.
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());

    let mut parts = Vec::new();
    for id in 0u64..3 {
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }

    // Form the group once, then let node 0 win the initial election.
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "node 0 should win the initial election"
    );

    // Propose on the leader: with RF=3 this commits only once a quorum (2 of
    // 3) has the entry, exercising the network end to end.
    let deploy_events = parts[0]
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    assert!(
        deploy_events
            .iter()
            .any(|e| matches!(e, Event::ProcessDeployed { .. })),
        "the deploy committed via quorum and applied (got {deploy_events:?})"
    );

    let target = parts[0]
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .map(|l| l.index)
        .unwrap_or(0);
    assert!(target >= 1, "leader applied at least the deploy entry");

    // Every follower converges to the same applied index — proof the entry
    // replicated to and applied on all three voters.
    for (id, p) in parts.iter().enumerate() {
        let raft = &p.raft;
        let applied = wait_until(3_000, || {
            raft.metrics()
                .borrow_watched()
                .last_applied
                .map(|l| l.index)
                .unwrap_or(0)
                >= target
        })
        .await;
        assert!(applied, "node {id} did not apply up to index {target}");
    }

    for p in parts {
        p.raft.shutdown().await.expect("clean shutdown");
    }
}

/// An in-process transport whose LOCAL member runs an older binary
/// (#2585): every peer advertises every capability, this node none.
struct LocalLacks {
    inner: crate::raft_net::LocalCluster,
    local: bool,
}

impl RaftTransport for LocalLacks {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        self.inner.send(target, partition, req)
    }

    fn local_supports(&self, _feature: &'static str) -> bool {
        self.local
    }
}

/// #2585: a capability gate counts the local member. A leader whose own
/// binary lacks the feature never opens it, however upgraded its peers
/// are — else it stamps entries its upgraded followers then require of
/// it, and they cut it off on every partition.
#[tokio::test]
async fn capability_gates_count_the_local_member() {
    use nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK as F;
    for local in [false, true] {
        let cluster = crate::raft_net::LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(LocalLacks {
            inner: cluster.clone(),
            local,
        });
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                transport.clone(),
                None,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert_eq!(
            all_members_support(&parts[0].raft, transport.as_ref(), F).await,
            local,
            "group gate with local support {local}"
        );
        assert_eq!(
            cluster_capability_gate(&parts[0].raft, transport.as_ref(), F).await,
            local,
            "cluster gate with local support {local}"
        );
        for p in parts {
            p.raft.shutdown().await.expect("clean shutdown");
        }
    }
}

/// An in-process transport whose member `legacy` runs an OLDER binary that
/// does not advertise the digest capability (#1664 mixed-version test).
struct MixedVersion {
    inner: crate::raft_net::LocalCluster,
    legacy: NodeId,
}

impl RaftTransport for MixedVersion {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        self.inner.send(target, partition, req)
    }

    fn peer_supports<'a>(
        &'a self,
        target: NodeId,
        _feature: &'static str,
    ) -> futures_util::future::BoxFuture<'a, bool> {
        let ok = target != self.legacy;
        Box::pin(async move { ok })
    }
}

/// An in-process transport whose member `legacy` lacks only `feature`
/// (it advertises every other capability), so one rolling-upgrade gate
/// is isolated while the others stay marked.
struct LacksFeature {
    inner: crate::raft_net::LocalCluster,
    legacy: NodeId,
    feature: &'static str,
}

impl RaftTransport for LacksFeature {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        self.inner.send(target, partition, req)
    }

    fn peer_supports<'a>(
        &'a self,
        target: NodeId,
        feature: &'static str,
    ) -> futures_util::future::BoxFuture<'a, bool> {
        let ok = target != self.legacy || feature != self.feature;
        Box::pin(async move { ok })
    }
}

/// Boots a 3-voter p0 group (node 0 leader) over `transport`, perturbs
/// follower 2's chain, proposes past the next digest point and reports
/// whether follower 2 fail-stopped on a divergence.
async fn perturbed_follower_fail_stops(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> bool {
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    parts[0]
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    wait_all_applied(&parts).await;
    parts[2]
        .sm_engine()
        .with(|j| j.perturb_chain_for_test())
        .await;
    for t in 2..5 {
        parts[0]
            .propose(deploy_command(), t * 1_000)
            .await
            .expect("deploy");
    }
    let stopped = wait_until(1_500, || parts[2].divergence().is_some()).await;
    assert!(parts[0].divergence().is_none() && parts[1].divergence().is_none());
    for p in parts {
        p.raft.shutdown().await.ok();
    }
    stopped
}

/// #1664 review (rolling upgrade): with an OLD member in the group the
/// leader stamps no digest claim, so a mixed-version cluster never
/// compares and never false-positive fail-stops — even a follower whose
/// chain really differs. Control: the same injection in an all-new group
/// IS detected (proving the gate, not the injection, is what suppresses).
#[tokio::test]
async fn a_mixed_version_group_never_compares_digests() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
        inner: cluster.clone(),
        legacy: 1,
    });
    assert!(
        !perturbed_follower_fail_stops(cluster, mixed).await,
        "a mixed-version group must never compare digests"
    );
    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    assert!(
        perturbed_follower_fail_stops(cluster, all_new).await,
        "an all-new group detects the divergence"
    );
}

/// Boots a 3-voter p0 group (node 0 leader) over `transport`, suspends an
/// instance, proposes a SUSPENDED-terminating cancel (#1863) and returns
/// whether the cancel was applied plus every replica's resulting instance
/// state (after the applied-index barrier).
async fn cancel_suspended_on_group(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> (bool, Vec<nanobpmn_engine_core::ProcessInstanceState>) {
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let proc = ProcessBuilder::new("suspend_cancel")
        .start_event("s")
        .service_task("t", "work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    parts[0]
        .propose(Command::DeployProcess(proc), 1_000)
        .await
        .expect("deploy");
    let created = parts[0]
        .propose(Command::create_instance("suspend_cancel"), 2_000)
        .await
        .expect("create");
    let key = created
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("instance created");
    parts[0]
        .propose(Command::suspend_instance(key), 3_000)
        .await
        .expect("suspend");
    let applied = parts[0]
        .propose_result(Command::cancel_instance_including_suspended(key), 4_000)
        .await
        .expect("replicated")
        .error
        .is_none();
    // A later entry so every replica has applied past the cancel.
    parts[0]
        .propose(deploy_command(), 5_000)
        .await
        .expect("deploy");
    wait_all_applied(&parts).await;
    let mut states = Vec::new();
    for p in &parts {
        states.push(
            p.sm_engine()
                .with(move |j| j.engine().instance(key).expect("instance").state)
                .await,
        );
    }
    for p in parts {
        p.raft.shutdown().await.ok();
    }
    (applied, states)
}

/// #1863 rolling-upgrade gate: while one member does not advertise
/// `cancel-suspended-instance-v1`, the leader downgrades the cancel to
/// the old behaviour (a SUSPENDED root is rejected and stays SUSPENDED)
/// on EVERY replica; once all advertise it the root terminates on every
/// replica. Every replica applies the same replicated entry, so the
/// verdict is replay-deterministic in both phases.
#[tokio::test]
async fn cancel_of_a_suspended_root_is_gated_on_every_member_advertising() {
    use nanobpmn_engine_core::ProcessInstanceState as S;

    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
        inner: cluster.clone(),
        legacy: 1,
    });
    let (applied, states) = cancel_suspended_on_group(cluster, mixed).await;
    assert!(
        !applied,
        "a mixed group keeps the old (rejecting) behaviour"
    );
    assert_eq!(states, vec![S::Suspended; 3]);

    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let (applied, states) = cancel_suspended_on_group(cluster, all_new).await;
    assert!(applied, "an all-new group terminates the SUSPENDED root");
    assert_eq!(states, vec![S::Terminated; 3]);
}

/// Boots a 3-voter group for engine partition 0 of a 2-partition cluster
/// over `transport`, buffers a TTL message on it (the message partition),
/// then routes in the canonical `OpenMessageSubscription` of an instance
/// living on partition 1. Returns, per replica (after the applied-index
/// barrier), whether that subscription is awaiting an ack-paced delivery
/// and whether the buffered message is reserved for the instance (#1949).
async fn remote_open_on_group(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> Vec<(bool, bool)> {
    use nanobpmn_engine_core::{MessageSubscriptionKind, compose_key, subscription_partition};
    const N: u64 = 2;
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let mut journal = Journal::in_memory_partition(0);
        journal.set_num_partitions(N);
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(journal, 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let order = ('a'..='z')
        .map(|c| c.to_string())
        .find(|k| subscription_partition(k, N) == 0)
        .expect("some key hashes to partition 0");
    parts[0]
        .propose(
            Command::CorrelateMessage {
                synchronous_correlation: false,
                message_name: "m".into(),
                correlation_key: order.clone(),
                variables: Default::default(),
                business_id: None,
                message_key: None,
                time_to_live: Some(60_000),
                message_id: None,
                deadline: None,
            },
            1_000,
        )
        .await
        .expect("buffer");
    let subscription_key = compose_key(1, 10);
    let instance_key = compose_key(1, 11);
    parts[0]
        .propose(
            Command::OpenMessageSubscription {
                subscription_key,
                instance_key,
                element_instance_key: compose_key(1, 12),
                element_id: "catch".into(),
                message_name: "m".into(),
                correlation_key: order,
                kind: MessageSubscriptionKind::IntermediateCatch,
                delivery_key: compose_key(1, 13),
                start_message_key: None,
                process_id: None,
            },
            2_000,
        )
        .await
        .expect("routed open");
    // A later entry so every replica has applied past the open.
    parts[0]
        .propose(deploy_command(), 3_000)
        .await
        .expect("deploy");
    wait_all_applied(&parts).await;
    let mut seen = Vec::new();
    for p in &parts {
        seen.push(
            p.sm_engine()
                .with(move |j| {
                    let state = j.engine().state();
                    let awaiting = state
                        .message_subscriptions
                        .get(&subscription_key)
                        .is_some_and(|s| s.awaiting_ack.is_some());
                    let reserved = state
                        .buffered_messages
                        .values()
                        .any(|m| m.correlated_instances.contains(&instance_key));
                    (awaiting, reserved)
                })
                .await,
        );
    }
    for p in parts {
        p.raft.shutdown().await.ok();
    }
    seen
}

/// #1949 rolling-upgrade gate: while one member does not advertise
/// `message-correlation-ack-v1` (e.g. it still runs the local-only
/// `message-buffering-v1` binary), the leader keeps the local-only
/// behaviour on EVERY replica — a routed open of a remote instance takes
/// nothing from the buffer, exactly as the legacy member applies it — so
/// leader and followers never diverge. Once every member advertises it,
/// every replica delivers ack-paced, identically.
#[tokio::test]
async fn remote_buffered_delivery_is_gated_on_every_member_advertising() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
        inner: cluster.clone(),
        legacy: 1,
    });
    assert_eq!(
        remote_open_on_group(cluster, mixed).await,
        vec![(false, false); 3],
        "a mixed group keeps the local-only behaviour on every replica"
    );

    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    assert_eq!(
        remote_open_on_group(cluster, all_new).await,
        vec![(true, true); 3],
        "an all-new group delivers ack-paced on every replica"
    );
}

/// Boots a 3-voter p0 group (node 0 leader) over `transport`, deploys an
/// event-based gateway racing two timers and starts an instance on it.
/// Returns, per replica (after the applied-index barrier), whether the
/// `event-gateway-runtime-v1` latch is recorded and how many instances
/// run the legacy #1676 race (#2004).
async fn event_gateway_runtime_on_group(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> Vec<(bool, usize)> {
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let def = nanobpmn_engine_core::ProcessBuilder::new("evt")
        .start_event("start")
        .event_based_gateway("gw")
        .timer_intermediate_catch_event("t1", 5_000)
        .timer_intermediate_catch_event("t2", 9_000)
        .end_event("e1")
        .end_event("e2")
        .connect("start", "gw")
        .connect("gw", "t1")
        .connect("gw", "t2")
        .connect("t1", "e1")
        .connect("t2", "e2")
        .build()
        .expect("valid event-gateway process");
    parts[0]
        .propose(Command::DeployProcess(def), 1_000)
        .await
        .expect("deploy");
    parts[0]
        .propose(Command::create_instance("evt"), 2_000)
        .await
        .expect("create");
    // A later entry so every replica has applied past the create.
    parts[0]
        .propose(deploy_command(), 3_000)
        .await
        .expect("deploy");
    wait_all_applied(&parts).await;
    let mut seen = Vec::new();
    for p in &parts {
        seen.push(
            p.sm_engine()
                .with(move |j| {
                    let state = j.engine().state();
                    (
                        state.event_gateway_runtime_latched,
                        state.legacy_event_gateway_race_instances().len(),
                    )
                })
                .await,
        );
    }
    for p in parts {
        p.raft.shutdown().await.ok();
    }
    seen
}

/// #2004 rolling-upgrade gate: while one member does not advertise
/// `event-gateway-runtime-v1`, every replica keeps the legacy race and
/// none records the latch; once every member advertises it, every replica
/// records the latch and runs the gateway-owned path, identically.
#[tokio::test]
async fn event_gateway_runtime_is_gated_on_every_member_advertising() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
        inner: cluster.clone(),
        legacy: 1,
    });
    assert_eq!(
        event_gateway_runtime_on_group(cluster, mixed).await,
        vec![(false, 1); 3],
        "a mixed group keeps the legacy race on every replica"
    );

    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    assert_eq!(
        event_gateway_runtime_on_group(cluster, all_new).await,
        vec![(true, 0); 3],
        "an all-new group latches on every replica"
    );

    let cluster = LocalCluster::default();
    let elsewhere: Arc<dyn RaftTransport> = Arc::new(LegacyElsewhere {
        inner: cluster.clone(),
    });
    assert_eq!(
        event_gateway_runtime_on_group(cluster, elsewhere).await,
        vec![(false, 1); 3],
        "a legacy member elsewhere in the cluster keeps the legacy race"
    );
}

/// #1986: `capability_gate_open` is the batcher's own stamping predicate,
/// so on an IDLE group a single activation entry (a no-op `TriggerTimers`)
/// records exactly the latches whose gate it reports open, on every
/// replica — including when the group-level and cluster-level answers
/// disagree (a legacy member elsewhere in the cluster). A gate reported
/// open whose entry went unstamped would make the server tick re-propose
/// forever; a gate reported closed that stamps would leave a latch late.
/// The #2004 event-gateway latch is NOT recorded by an idle entry even
/// with its gate open (it latches on a gateway activation), which is why
/// the tick's `CapabilityLatches` excludes it.
#[tokio::test]
async fn capability_gate_open_matches_what_an_idle_activation_entry_latches() {
    use nano_falcon_protocol::cluster_join as cj;

    use crate::raft_net::LocalCluster;
    let new_cluster = LocalCluster::default();
    let mixed_cluster = LocalCluster::default();
    let elsewhere_cluster = LocalCluster::default();
    let cases: Vec<(&str, LocalCluster, Arc<dyn RaftTransport>, bool)> = vec![
        ("all new", new_cluster.clone(), Arc::new(new_cluster), true),
        (
            "mixed group",
            mixed_cluster.clone(),
            Arc::new(MixedVersion {
                inner: mixed_cluster,
                legacy: 1,
            }),
            false,
        ),
        (
            "legacy elsewhere",
            elsewhere_cluster.clone(),
            Arc::new(LegacyElsewhere {
                inner: elsewhere_cluster,
            }),
            false,
        ),
    ];
    for (name, cluster, transport, expect_open) in cases {
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                transport.clone(),
                None,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0]
                .raft
                .metrics()
                .borrow_watched()
                .current_leader
                == Some(0))
            .await
        );
        let gates = [
            parts[0]
                .capability_gate_open(cj::FEATURE_MESSAGE_CORRELATION_ACK)
                .await,
            parts[0]
                .capability_gate_open(cj::FEATURE_MESSAGE_CORRELATION_ACK_V2)
                .await,
            parts[0]
                .capability_gate_open(cj::FEATURE_ADHOC_CONTAINER_OUTPUTS)
                .await,
        ];
        assert_eq!(gates, [expect_open; 3], "{name}: gate verdicts");
        assert_eq!(
            parts[0]
                .capability_gate_open(cj::FEATURE_EVENT_GATEWAY_RUNTIME)
                .await,
            expect_open,
            "{name}: event-gateway gate verdict"
        );
        // The idle activation entry — no client command at all.
        parts[0]
            .propose(Command::TriggerTimers { now: 1_000 }, 1_000)
            .await
            .expect("activation entry");
        wait_all_applied(&parts).await;
        for p in &parts {
            let latched = p
                .sm_engine()
                .with(|j| {
                    let s = j.engine().state();
                    [
                        s.remote_buffered_delivery_latched,
                        s.message_correlation_ack_v2_latched,
                        s.adhoc_container_outputs_latched,
                        s.event_gateway_runtime_latched,
                    ]
                })
                .await;
            assert_eq!(
                latched,
                [gates[0], gates[1], gates[2], false],
                "{name}: replica latches match the gate verdict; the #2004 \
                 event-gateway latch is never recorded by an idle entry, so \
                 the server tick must not try to activate it"
            );
        }
        for p in parts {
            p.raft.shutdown().await.ok();
        }
    }
}

/// A transport whose group members are all upgraded, but some OTHER
/// cluster member (outside this group) is not (#1949 cluster-wide gate).
struct LegacyElsewhere {
    inner: crate::raft_net::LocalCluster,
}

impl RaftTransport for LegacyElsewhere {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        self.inner.send(target, partition, req)
    }

    fn cluster_supports<'a>(
        &'a self,
        _feature: &'static str,
    ) -> futures_util::future::BoxFuture<'a, bool> {
        Box::pin(async { false })
    }
}

/// #1949 / ADR 0066: the gate is CLUSTER-wide — a remote delivery is
/// acked and resumed by another partition's group, so a legacy member
/// anywhere in the cluster keeps the local-only behaviour even when every
/// member of this group is upgraded.
#[tokio::test]
async fn remote_buffered_delivery_is_gated_on_every_cluster_member() {
    let cluster = crate::raft_net::LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(LegacyElsewhere {
        inner: cluster.clone(),
    });
    assert_eq!(
        remote_open_on_group(cluster, transport).await,
        vec![(false, false); 3],
        "a legacy member outside the group keeps every replica local-only"
    );
}

/// A transport that records every policy-bearing item it replicates
/// (whether it carries the #3455 stamp) and whose cluster-wide and
/// per-peer capability answers can be flipped mid-test, modelling a
/// voter that becomes unreachable or rolls back to an older binary.
struct PolicyStampRecorder {
    inner: crate::raft_net::LocalCluster,
    peers_ready: Arc<AtomicBool>,
    /// One `(log index, stamp)` per policy entry, deduplicated by index
    /// (a retried AppendEntries re-carries the same entry).
    stamps: Arc<std::sync::Mutex<Vec<(u64, bool)>>>,
}

impl RaftTransport for PolicyStampRecorder {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        // Only the replication to node 1 is recorded, so each entry is
        // seen once (heartbeats and retries carry no new policy entry
        // beyond a duplicate of the same stamp).
        if target == 1
            && let crate::raft_net::RaftRpcRequest::AppendEntries(ae) = &req
        {
            let mut stamps = self.stamps.lock().unwrap_or_else(|e| e.into_inner());
            for entry in &ae.entries {
                if let EntryPayload::Normal(batch) = &entry.payload {
                    for item in &batch.items {
                        if item.command.carries_enforcement_policy()
                            && !stamps.iter().any(|(i, _)| *i == entry.log_id.index)
                        {
                            stamps.push((entry.log_id.index, item.enforcement_policy_fenced));
                        }
                    }
                }
            }
        }
        self.inner.send(target, partition, req)
    }

    fn cluster_supports<'a>(
        &'a self,
        _feature: &'static str,
    ) -> futures_util::future::BoxFuture<'a, bool> {
        let ready = self.peers_ready.load(Ordering::SeqCst);
        Box::pin(async move { ready })
    }

    fn peer_supports<'a>(
        &'a self,
        _target: NodeId,
        _feature: &'static str,
    ) -> futures_util::future::BoxFuture<'a, bool> {
        let ready = self.peers_ready.load(Ordering::SeqCst);
        Box::pin(async move { ready })
    }
}

/// #3597 review: the #3455 policy stamp is derived from the replicated
/// fence STATE, never from current peer readiness. Mixed-version roll on
/// an RF3 group: (1) every peer advertises the capabilities but the fence
/// is not applied yet → the legacy stamp a v0.24.1 voter reads; (2) after
/// the fence applies → the #3455 stamp; (3) a voter then turns
/// unreachable/legacy (readiness closes) → the stamp stays, it does not
/// revert; and every replica applied the fence, so a new leader stamps
/// alike.
#[tokio::test]
async fn policy_stamp_follows_the_applied_fence_not_peer_readiness() {
    use nanobpmn_engine_core::identity::{IdentityCommand, authz::AuthorizationPolicy};
    let cluster = crate::raft_net::LocalCluster::default();
    let peers_ready = Arc::new(AtomicBool::new(true));
    let stamps = Arc::new(std::sync::Mutex::new(Vec::new()));
    let transport: Arc<dyn RaftTransport> = Arc::new(PolicyStampRecorder {
        inner: cluster.clone(),
        peers_ready: peers_ready.clone(),
        stamps: stamps.clone(),
    });
    let mut parts = Vec::new();
    let mut engines = Vec::new();
    for id in 0u64..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let p = RaftPartition::bootstrap_member(id, 0, engine.clone(), transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
        engines.push(engine);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let policy = |enabled: bool| Command::Identity {
        command: IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: enabled,
            multi_tenancy_checks_enabled: false,
        }),
        local_users_enabled: false,
        stamp_revisions: false,
    };
    // `propose()` returns once a quorum commits, which in RF3 can be
    // nodes 0 and 2 before node 1's replication is recorded: wait
    // (bounded) for the `n`-th policy entry's record, never read the
    // last observation, which may be the previous proposal's stamp.
    let nth_stamp = |n: usize| {
        let stamps = stamps.clone();
        async move {
            let recorded = wait_until(3_000, || {
                stamps.lock().unwrap_or_else(|e| e.into_inner()).len() >= n
            })
            .await;
            assert!(recorded, "policy entry {n} was replicated to node 1");
            stamps.lock().unwrap_or_else(|e| e.into_inner())[n - 1].1
        }
    };
    // (1) Every peer ready, fence not applied: legacy stamp.
    parts[0].propose(policy(true), 1_000).await.expect("policy");
    assert!(
        engines[0]
            .with(|j| j.engine().enforcement_policy_required())
            .await,
        "precondition: the policy is in force"
    );
    assert!(
        !nth_stamp(1).await,
        "readiness alone must not select the #3455 stamp before the fence"
    );
    // (2) The fence applies on every replica; the next policy entry is
    // stamped past v0.24.1.
    parts[0]
        .propose(Command::FenceEnforcementPolicy, 2_000)
        .await
        .expect("fence");
    for engine in &engines {
        let mut fenced = false;
        for _ in 0..300 {
            fenced = engine
                .with(|j| j.engine().enforcement_policy_fenced())
                .await;
            if fenced {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(fenced, "every replica applies the fence");
    }
    parts[0].propose(policy(true), 3_000).await.expect("policy");
    assert!(nth_stamp(2).await, "fenced: the #3455 stamp");
    // (3) A voter turns unreachable / legacy: the stamp does not revert.
    peers_ready.store(false, Ordering::SeqCst);
    parts[0].propose(policy(true), 4_000).await.expect("policy");
    assert!(
        nth_stamp(3).await,
        "the stamp follows the committed fence, not current readiness"
    );
    for p in parts {
        p.raft.shutdown().await.ok();
    }
}

/// #1863: the `terminate_suspended` flag is additive on the wire — an
/// unset flag serializes exactly as a pre-#1863 cancel, and a legacy
/// entry (no field) decodes as the old behaviour.
#[test]
fn cancel_instance_terminate_suspended_is_additive_on_the_wire() {
    let legacy = serde_json::to_string(&Command::cancel_instance(7)).unwrap();
    assert!(!legacy.contains("terminate_suspended"));
    let decoded: Command = serde_json::from_str(&legacy).unwrap();
    assert_eq!(decoded, Command::cancel_instance(7));
    let flagged = serde_json::to_string(&Command::cancel_instance_including_suspended(7)).unwrap();
    let decoded: Command = serde_json::from_str(&flagged).unwrap();
    assert_eq!(decoded, Command::cancel_instance_including_suspended(7));
    let mut item = ReplicatedCommand::new(Command::cancel_instance_including_suspended(7), 1);
    assert!(item.terminates_suspended());
    item.strip_terminate_suspended();
    assert_eq!(item.command, Command::cancel_instance(7));
}

/// A transport whose member `legacy` runs an OLD binary until `upgraded`
/// flips (#1692 rolling-upgrade test).
struct RollingUpgrade {
    inner: crate::raft_net::LocalCluster,
    legacy: NodeId,
    upgraded: Arc<std::sync::atomic::AtomicBool>,
}

impl RaftTransport for RollingUpgrade {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        self.inner.send(target, partition, req)
    }

    fn peer_supports<'a>(
        &'a self,
        target: NodeId,
        _feature: &'static str,
    ) -> futures_util::future::BoxFuture<'a, bool> {
        let ok = target != self.legacy || self.upgraded.load(Ordering::SeqCst);
        Box::pin(async move { ok })
    }
}

/// #1692: after a rolling upgrade old -> new, a replica that was upgraded
/// in place (its chain re-based at a later index than its peers', so its
/// chain is incomparable with the leader's) is brought onto the common
/// base by the replicated cutover entry — so an injected divergence on it
/// IS detected, with no snapshot resync.
#[tokio::test]
async fn a_rolling_upgrade_cutover_restores_divergence_detection() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let upgraded = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let transport: Arc<dyn RaftTransport> = Arc::new(RollingUpgrade {
        inner: cluster.clone(),
        legacy: 2,
        upgraded: upgraded.clone(),
    });
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    // Mixed-version phase: node 2 is old (no claims are stamped).
    for t in 1..3 {
        parts[0]
            .propose(deploy_command(), t * 1_000)
            .await
            .expect("deploy");
    }
    wait_all_applied(&parts).await;
    // Node 2 is upgraded in place: it starts hashing from its next entry,
    // a different base than the leader's genesis-based chain.
    parts[2].sm_engine().with(|j| j.drop_chain_for_test()).await;
    upgraded.store(true, Ordering::SeqCst);
    for t in 3..6 {
        parts[0]
            .propose(deploy_command(), t * 1_000)
            .await
            .expect("deploy");
    }
    wait_all_applied(&parts).await;
    let leader = parts[0].digest_claim().expect("leader chain");
    let follower = parts[2].digest_claim().expect("follower chain");
    assert_eq!(leader.index, follower.index);
    assert_eq!(
        leader.chain, follower.chain,
        "after the cutover every replica shares one comparable chain"
    );
    // An injected divergence on the upgraded replica IS detected.
    parts[2]
        .sm_engine()
        .with(|j| j.perturb_chain_for_test())
        .await;
    for t in 6..9 {
        parts[0]
            .propose(deploy_command(), t * 1_000)
            .await
            .expect("deploy");
    }
    let stopped = wait_until(1_500, || parts[2].divergence().is_some()).await;
    assert!(parts[0].divergence().is_none() && parts[1].divergence().is_none());
    for p in parts {
        p.raft.shutdown().await.ok();
    }
    assert!(stopped, "the upgraded replica's divergence is detected");
}

/// A transport whose member `legacy` runs the pre-cutover #1688 binary: it
/// advertises the digest capability but NOT the cutover capability until
/// `upgraded` flips (#1715 review — leader-first upgrade).
struct PreCutover {
    inner: crate::raft_net::LocalCluster,
    legacy: NodeId,
    upgraded: Arc<std::sync::atomic::AtomicBool>,
}

impl RaftTransport for PreCutover {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        self.inner.send(target, partition, req)
    }

    fn peer_supports<'a>(
        &'a self,
        target: NodeId,
        feature: &'static str,
    ) -> futures_util::future::BoxFuture<'a, bool> {
        let upgraded = self.upgraded.load(Ordering::SeqCst);
        let ok = match feature {
            // The #1688 binary advertises the digest capability…
            nano_falcon_protocol::cluster_join::FEATURE_REPLICA_DIGEST => true,
            // …but not the cutover one until it is itself upgraded.
            nano_falcon_protocol::cluster_join::FEATURE_REPLICA_DIGEST_CUTOVER => {
                target != self.legacy || upgraded
            }
            _ => true,
        };
        Box::pin(async move { ok })
    }
}

/// #1715 review: a leader upgraded FIRST must not emit its cutover while a
/// follower still runs the pre-cutover #1688 binary (which advertises the
/// digest capability but ignores the marker) — otherwise the leader
/// re-bases alone, the follower's chain stays incomparable, and the
/// leader's `cutover_done` latch prevents another cutover after the
/// follower upgrades. The cutover waits for the follower; once the whole
/// group is cutover-capable, the next entry re-bases every chain onto one
/// comparable base.
#[tokio::test]
async fn cutover_waits_for_pre_cutover_followers_then_rebases_all() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let upgraded = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let transport: Arc<dyn RaftTransport> = Arc::new(PreCutover {
        inner: cluster.clone(),
        legacy: 2,
        upgraded: upgraded.clone(),
    });
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    // Leader-first upgrade: node 2 still runs #1688. Entries replicate
    // (the marker is additive, so the old follower decodes and ignores
    // it), but NO cutover may be stamped while it cannot apply one.
    for t in 1..4 {
        parts[0]
            .propose(deploy_command(), t * 1_000)
            .await
            .expect("deploy");
    }
    wait_all_applied(&parts).await;
    // The follower upgrades in place: its chain re-bases at its next
    // entry, incomparable with the leader's genesis-based chain — exactly
    // the state a leader-first cutover would have left it in permanently.
    parts[2].sm_engine().with(|j| j.drop_chain_for_test()).await;
    upgraded.store(true, Ordering::SeqCst);
    for t in 4..7 {
        parts[0]
            .propose(deploy_command(), t * 1_000)
            .await
            .expect("deploy");
    }
    wait_all_applied(&parts).await;
    let leader = parts[0].digest_claim().expect("leader chain");
    let follower = parts[2].digest_claim().expect("follower chain");
    assert_eq!(leader.index, follower.index);
    assert_eq!(
        leader.chain, follower.chain,
        "the cutover fired only once every member could apply it, so all chains share one base"
    );
    for p in parts {
        p.raft.shutdown().await.ok();
    }
}

/// #1715 review: a learner that joins (and was upgraded) while the
/// leader's batcher is IDLE never saw the last cutover, so its chain
/// re-bases at its own first entry and stays incomparable — and with no
/// submission flowing, the closed-gate re-arm never fires. The membership
/// change itself must re-arm the cutover, so the next proposal after the
/// join re-bases every replica onto one comparable chain.
#[tokio::test]
async fn an_idle_join_re_arms_the_cutover_on_membership_change() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    // The initial cutover commits over the {0,1,2} membership…
    for t in 1..3 {
        parts[0]
            .propose(deploy_command(), t * 1_000)
            .await
            .expect("deploy");
    }
    wait_all_applied(&parts).await;
    // …then an upgraded learner joins while NO submission flows.
    let learner = RaftPartition::bootstrap_member(
        3,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport.clone(),
        None,
    )
    .await
    .expect("boot learner");
    cluster.register(0, 3, learner.raft.clone());
    parts[0]
        .add_learner(3, BasicNode::new("local-3"))
        .await
        .expect("add learner");
    parts.push(learner);
    wait_all_applied(&parts).await;
    // The learner was born of the post-cutover log, so its chain starts
    // at its own first applied entry — a different base than the group's
    // cutover base. (The log-replication path journals no digest records,
    // so nothing re-bases it onto the group's chain.)
    parts[3].sm_engine().with(|j| j.drop_chain_for_test()).await;
    // The membership change re-armed the cutover: the FIRST proposal
    // after the join (no seed write — the membership entry alone does not
    // refresh the applied signature) must re-base every replica.
    parts[0]
        .propose(deploy_command(), 3_000)
        .await
        .expect("deploy after join");
    wait_all_applied(&parts).await;
    let leader = parts[0].digest_claim().expect("leader chain");
    let joined = parts[3].digest_claim().expect("learner chain");
    assert_eq!(leader.index, joined.index);
    assert_eq!(
        leader.chain, joined.chain,
        "the post-join cutover re-based the learner onto the common chain"
    );
    for p in parts {
        p.raft.shutdown().await.ok();
    }
}

/// #1715 review: a learner that joins while the cutover capability check
/// is suspended was never checked, so the latch must record the CHECKED
/// membership — which then differs from the applied (expanded) one and
/// re-arms the next proposal — never the post-write membership.
/// #1715 review: an idle join leaves the applied signature stale, so the
/// re-arm must also compare the live (checked) membership.
#[test]
fn cutover_rearms_on_live_membership_even_with_stale_applied_signature() {
    let old: BTreeSet<NodeId> = [0, 1, 2].into_iter().collect();
    let live: BTreeSet<NodeId> = [0, 1, 2, 3].into_iter().collect();
    assert_eq!(
        rearm_on_membership_change(Some(old.clone()), Some(&old), &live),
        None
    );
    assert_eq!(
        rearm_on_membership_change(Some(old.clone()), Some(&live), &old),
        None
    );
    assert_eq!(
        rearm_on_membership_change(Some(old.clone()), Some(&old), &old),
        Some(old.clone())
    );
    assert_eq!(rearm_on_membership_change(None, Some(&old), &live), None);
}

#[test]
fn cutover_latch_records_the_checked_membership_not_a_concurrent_join() {
    let checked: BTreeSet<NodeId> = [0, 1, 2].into_iter().collect();
    let applied_after_join: BTreeSet<NodeId> = [0, 1, 2, 3].into_iter().collect();
    let latch = next_cutover_latch(None, true, true, checked.clone());
    assert_eq!(latch.as_ref(), Some(&checked));
    assert_ne!(
        latch.as_ref(),
        Some(&applied_after_join),
        "the joiner was never capability-checked; the latch must re-arm for it"
    );
    // A closed gate or a failed write never latches.
    assert_eq!(next_cutover_latch(None, false, true, checked.clone()), None);
    assert_eq!(next_cutover_latch(None, true, false, checked.clone()), None);
    // An existing latch survives an open gate unchanged.
    assert_eq!(
        next_cutover_latch(Some(checked.clone()), true, true, applied_after_join),
        Some(checked)
    );
}

/// How long a member may go without applying anything before
/// [`wait_all_applied`] calls it stalled.
const APPLY_STALL: std::time::Duration = std::time::Duration::from_secs(3);

/// Waits until `applied` reaches `target`; `false` once it has not advanced for
/// [`APPLY_STALL`].
///
/// The bound is on a stall, not on the whole catch-up: a quorum commits without
/// the slowest voter, so how far that voter trails when a load ends (and how
/// long it needs to catch up) depends only on the machine.
async fn applied_up_to(target: u64, applied: impl Fn() -> u64) -> bool {
    let mut best = applied();
    let mut advanced_at = tokio::time::Instant::now();
    while best < target {
        if advanced_at.elapsed() >= APPLY_STALL {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let now = applied();
        if now > best {
            best = now;
            advanced_at = tokio::time::Instant::now();
        }
    }
    true
}

/// A voter that trails but keeps applying is not a failure, however long the
/// whole catch-up takes; one that stops short of the target is.
#[tokio::test(start_paused = true)]
async fn applied_barrier_tells_a_slow_member_from_a_stalled_one() {
    let start = tokio::time::Instant::now();
    // One entry every 2 s: 20 s in total, never APPLY_STALL without progress.
    assert!(applied_up_to(10, || start.elapsed().as_secs() / 2).await);

    let start = tokio::time::Instant::now();
    assert!(!applied_up_to(10, || (start.elapsed().as_secs() / 2).min(4)).await);
    // The last entry landed at 8 s.
    assert!(start.elapsed() < std::time::Duration::from_secs(8) + APPLY_STALL * 2);
}

/// `meta` as the chunked transfer (0.9 wire) carries it.
fn transfer_meta(meta: SnapshotMeta) -> openraft_legacy::network_v1::SnapshotMeta<RaftConfig> {
    openraft_legacy::network_v1::SnapshotMeta::new(meta, "transfer".into())
}

/// Waits until every member has applied up to the leader's (node 0's)
/// current `last_applied` — the applied-index barrier a test needs before
/// touching a FOLLOWER's state (`propose` only waits for the leader).
async fn wait_all_applied(parts: &[RaftPartition]) {
    // The leader's committed index, read through the core rather than its
    // metrics: openraft 0.10 answers a client write before it publishes the
    // matching `last_applied` metric, so a metrics read here can miss the
    // last proposal and let a lagging follower pass the wait (#3401).
    let (read_log_id, _) = parts[0].read_log_id().await.expect("leader read index");
    let target = read_log_id.map_or(0, |id| id.index);
    let applied_index = |p: &RaftPartition| {
        let applied = p.raft.metrics().borrow_watched().last_applied;
        applied.map_or(0, |id| id.index)
    };
    for (id, p) in parts.iter().enumerate() {
        // Lagging, cut off or fail-stopped look alike without the group's state.
        assert!(
            applied_up_to(target, || applied_index(p)).await,
            "node {id} stalled before applying up to index {target}: {:#?}",
            parts
                .iter()
                .map(|p| (p.divergence(), p.raft.metrics().borrow_watched().clone()))
                .collect::<Vec<_>>()
        );
    }
}

/// #1447: an off-heap orphan discovered inside replicated state-machine
/// application (one replica lost the spill row, the others still have it)
/// is surfaced as a durable `VariablesLost` incident proposed by the Raft
/// LEADER with a replicated timestamp — every replica applies the identical
/// incident (same key, same `created_at`) and the journals stay identical.
#[tokio::test]
async fn orphan_detected_in_apply_is_leader_proposed_with_replicated_timestamp() {
    use crate::raft_net::LocalCluster;

    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());

    // Three voters of partition 0, each with its OWN file-backed spill
    // store (spill state is replica-local by construction).
    let mut parts = Vec::new();
    let mut engines = Vec::new();
    let mut store_paths = Vec::new();
    for id in 0u64..3 {
        let store_dir = unique_log_dir(&format!("1447-spill-{id}"));
        std::fs::create_dir_all(&store_dir).expect("store dir");
        let store_path = store_dir.join("var-spill.sqlite");
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with({
                let store_path = store_path.clone();
                move |j| {
                    let store = Arc::new(
                        nano_server_storage::varspill::VarSpillStore::open(Some(&store_path))
                            .expect("open spill store"),
                    );
                    // Budget 0: every spill check sheds, so the instance is
                    // spilled after the forced scan below.
                    j.set_spill(store, 0);
                    j.set_replicated_apply(true);
                }
            })
            .await;
        engines.push(engine.clone());
        store_paths.push(store_path);
        let p = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }

    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "node 0 wins the initial election"
    );

    // Deploy a service-task process and create one instance with a payload,
    // replicated to every voter.
    parts[0]
        .propose(wait_process_command(), 1_000)
        .await
        .expect("deploy");
    let mut vars = std::collections::BTreeMap::new();
    vars.insert(
        "data".to_string(),
        nanobpmn_engine_core::Value::Str("payload-0".to_string()),
    );
    let create_events = parts[0]
        .propose(
            Command::CreateInstance {
                process_id: "w".into(),
                variables: vars,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: None,
                version: None,
            },
            2_000,
        )
        .await
        .expect("create");
    let instance_key = create_events
        .iter()
        .find_map(|e| e.instance_key())
        .expect("create minted an instance key");
    // Applied-index barrier: `propose` returns once the LEADER applied, so
    // wait for every follower to apply the create before touching its
    // replica-local spill state (#1447 review).
    wait_all_applied(&parts).await;

    // Spill the instance's variables on EVERY replica (a purely local
    // memory-reclamation op, so driving it per-replica is faithful), then
    // drop the row on node 1 ONLY: its store is now definitively missing
    // the payload the other two replicas hold.
    for (id, engine) in engines.iter().enumerate() {
        engine
            .with(move |j| {
                j.force_spill_scan();
                assert!(
                    j.engine().is_variables_spilled(instance_key),
                    "replica {id} spilled the instance"
                );
            })
            .await;
    }
    // The reopen blocks for ~1 s; run it off the (current-thread) test
    // runtime so the leader keeps heartbeating. openraft 0.10 refuses
    // writes once a leader's quorum ack is older than its lease
    // (`LeaseExpired`), so a starved heartbeat fails the next propose.
    let node1_store = store_paths[1].clone();
    tokio::task::spawn_blocking(move || {
        let store = nano_server_storage::varspill::VarSpillStore::open(Some(&node1_store))
            .expect("reopen node 1 store");
        store.forget(&[instance_key]).expect("drop node 1's row");
    })
    .await
    .expect("drop node 1's row off the runtime");

    // Replicated activation: node 1 discovers the orphan mid-apply and
    // hands it to the leader-propose channel; the command itself must
    // apply identically on every replica (no inline incident).
    parts[0]
        .propose(
            Command::activate_jobs("demo-work", "w", 1, 60_000, 3),
            3_000,
        )
        .await
        .expect("activate");
    // Applied-index barrier: node 1 must have applied the activation
    // before its observation is inspected (#1447 review).
    wait_all_applied(&parts).await;

    // Precondition: node 1 (the orphan replica) OBSERVED the loss during
    // the replicated apply (its spill row is definitively absent).
    let quarantined_on_node1 = engines[1].with(|j| j.quarantined_orphans()).await;
    assert_eq!(
        quarantined_on_node1,
        vec![instance_key],
        "node 1 observed the orphan during the replicated apply"
    );

    // The orphan was detected on a FOLLOWER and parked in its backlog
    // (only the leader proposes). Fail the leader over to node 1: node 0
    // steps down, node 1 wins the triggered election, its watcher flips
    // the orphan-leadership flag, and the promotion drain hands the parked
    // key to its own batcher — which proposes the quarantine through the
    // log.
    //
    // Node 2 refuses the triggered vote while node 0's leader lease still runs,
    // and then either survivor could stand first. Only node 1 may: the parked
    // key is in its backlog.
    parts[2].raft.runtime_config().elect(false);
    parts[0].raft.shutdown().await.expect("node 0 steps down");
    parts[1]
        .raft
        .trigger()
        .elect(false)
        .await
        .expect("trigger node 1 election");
    assert!(
        wait_until(3_000, || parts[1]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(1))
        .await,
        "node 1 wins the triggered election"
    );

    // The leader's drainer re-proposes the orphan as a
    // `QuarantineOffheapOrphan` carrying the leader's replicated `now`;
    // every LIVE replica applies the identical incident (the downed former
    // leader catches up from the new leader when it rejoins).
    let mut incidents_per_replica = Vec::new();
    let mut converged = false;
    for _ in 0..300 {
        incidents_per_replica.clear();
        for engine in engines.iter().skip(1) {
            let incidents = engine
                .with(move |j| {
                    j.incidents()
                        .into_iter()
                        .filter(|i| i.kind == nanobpmn_engine_core::IncidentKind::VariablesLost)
                        .map(|i| {
                            (
                                i.key,
                                i.instance_key,
                                i.created_at,
                                i.state,
                                i.reason.clone(),
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .await;
            incidents_per_replica.push(incidents);
        }
        if incidents_per_replica.iter().all(|v| v.len() == 1) {
            converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        converged,
        "exactly one replicated VariablesLost incident on every replica \
         (got {incidents_per_replica:?})"
    );
    let first = &incidents_per_replica[0][0];
    assert_eq!(first.1, instance_key, "incident pinned to the orphan");
    assert_eq!(
        first.3,
        nanobpmn_engine_core::IncidentState::Active,
        "the replicated incident is active"
    );
    for (id, incidents) in incidents_per_replica.iter().enumerate() {
        assert_eq!(
            &incidents[0],
            first,
            "replica {} applied the identical incident (key + replicated timestamp)",
            id + 1
        );
    }

    // The incident journals are identical across the replicas that applied
    // the proposal (the downed former leader replays the same entry from
    // the new leader when it rejoins): the orphan replica minted nothing
    // locally.
    let mut journals = Vec::new();
    for engine in engines.iter().skip(1) {
        let events = engine
            .with(|j| {
                j.state()
                    .incidents
                    .values()
                    .map(|i| (i.key, i.instance_key, i.created_at))
                    .collect::<Vec<_>>()
            })
            .await;
        journals.push(events);
    }
    assert!(
        journals.windows(2).all(|w| w[0] == w[1]),
        "identical incident journals across replicas (got {journals:?})"
    );
    // The stamped quarantine carries no repair (#1574): it raises the
    // incident and records the replicated tombstone identically on every
    // live replica, and leaves each replica's off-heap reference alone.
    let mut tombstones = Vec::new();
    for engine in engines.iter().skip(1) {
        tombstones.push(
            engine
                .with(move |j| j.state().variables_lost_quarantined.clone())
                .await,
        );
    }
    assert!(
        tombstones.windows(2).all(|w| w[0] == w[1]) && tombstones[0].contains_key(&instance_key),
        "identical replicated tombstones (got {tombstones:?})"
    );

    for (id, p) in parts.into_iter().enumerate() {
        if id == 0 {
            continue; // already shut down (the failover above)
        }
        p.raft.shutdown().await.expect("clean shutdown");
    }
    for path in &store_paths {
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}

/// #4517: no replica reaps an ended instance when it applies the ending entry.
/// Any of them may lead next and serve the snapshot the projecting member
/// catches up from. The retirement mark reaps it once it is projected, which
/// keeps a follower's hot state bounded.
#[tokio::test]
async fn every_replica_keeps_an_ended_instance_until_it_is_projected() {
    use crate::raft_net::LocalCluster;

    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());

    // Three voters of partition 0, led by node 0.
    let mut parts = Vec::new();
    let mut engines = Vec::new();
    for id in 0u64..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engines.push(engine.clone());
        let p = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }

    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "node 0 wins the initial election"
    );

    // Deploy, then create an instance of the `p` process (start -> end, no
    // wait state) so it runs straight to a terminal ProcessInstanceCompleted
    // in the same replicated command on every voter.
    parts[0]
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    parts[0]
        .propose(
            Command::CreateInstance {
                process_id: "p".into(),
                variables: Default::default(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: None,
                version: None,
            },
            2_000,
        )
        .await
        .expect("create");

    let ended = |engine: DeepthiHandle| async move {
        engine
            .with(|j| {
                let applied = j.engine().raft_applied().map_or(0, |(index, _)| *index);
                (j.engine().state().instances.len(), applied)
            })
            .await
    };
    let (_, index) = ended(engines[0].clone()).await;
    for engine in &engines {
        let mut applied = false;
        for _ in 0..300 {
            if ended(engine.clone()).await.1 >= index {
                applied = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(applied, "every replica applies the ending entry");
        assert_eq!(ended(engine.clone()).await.0, 1, "the ended instance stays");
    }
    for engine in &engines[1..] {
        let reaped = engine
            .with(move |j| {
                let low_water = j.retirement_low_water();
                let early = j.retire_projected(Some(index - 1), low_water, 100);
                (early, j.retire_projected(Some(index), low_water, 100))
            })
            .await;
        assert_eq!(reaped, (0, 1), "reaped exactly once it is projected");
    }

    for p in parts {
        p.raft.shutdown().await.expect("clean shutdown");
    }
}

#[test]
fn clamp_log_range_rejects_degenerate_ranges() {
    use std::ops::Bound;
    // Normal half-open range -> inclusive equivalent.
    assert_eq!(clamp_log_range(&(5u64..9)), Some(5..=8));
    // Inclusive range passes through.
    assert_eq!(clamp_log_range(&(5u64..=8)), Some(5..=8));
    // Unbounded ends map to the full domain.
    assert_eq!(clamp_log_range(&(..)), Some(u64::MIN..=u64::MAX));
    assert_eq!(clamp_log_range(&(3u64..)), Some(3..=u64::MAX));
    // Single-element half-open range.
    assert_eq!(clamp_log_range(&(7u64..8)), Some(7..=7));
    // Empty half-open range (start == end) -> None, never panics.
    assert_eq!(clamp_log_range(&(5u64..5)), None);
    // Inverted range (the openraft rejoin/snapshot-race case) -> None.
    // Built from values (not literals) to mirror openraft's computed
    // `(last_applied, committed]` window.
    let (hi, lo) = (9u64, 5u64);
    assert_eq!(clamp_log_range(&(hi..lo)), None);
    assert_eq!(
        clamp_log_range(&(Bound::Included(9u64), Bound::Excluded(5u64))),
        None
    );
    // Exclusive end of 0 is empty, not an underflow panic.
    assert_eq!(clamp_log_range(&(0u64..0)), None);
}

/// Failure-injection regression (#1357): a poisoned `PartitionStateMachine`
/// mutex — a panic while the `inner` / `current_snapshot` guard is held
/// mid-mutation — must not wedge the partition. Every acquisition recovers the
/// guard (`unwrap_or_else(|e| e.into_inner())`) instead of panicking on the
/// consensus hot path. Poison each mutex separately, assert the poisoning
/// actually took, then drive the applied-state read and snapshot
/// publication/retrieval paths across both recovered mutexes, verifying the
/// applied log id and membership match the snapshot metadata — including
/// after a fresh state machine restores from the durable pointer on disk.
/// With the previous panicking acquisitions each exercise below would fail
/// with a `PoisonError`; with the recovery behaviour they pass.
#[tokio::test]
async fn state_machine_survives_poisoned_inner_and_snapshot_locks() {
    let lid = |index: u64| LogId::new(crate::oraft::leader_id(1, 0), index);
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    engine
        .with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy")
                .1
                .blocking_wait();
        })
        .await;
    let sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
    let snap_dir = sm.snapshot_dir().to_path_buf();

    // Seed a membership so the applied-state tuple covers both fields.
    let membership = StoredMembership::new(
        Some(lid(2)),
        crate::oraft::Membership::new_with_defaults(vec![BTreeSet::from([0u64])], []),
    );
    sm.meta()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .set_last_membership(membership.clone());

    // Poison `inner` (a panic while the guard is held) and prove it took.
    {
        let inner: &Mutex<SmMeta> = sm.meta();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _g = inner.lock();
                panic!("poison state-machine meta");
            }))
            .is_err(),
            "the injected panic must fire while the meta guard is held"
        );
        assert!(
            inner.lock().is_err(),
            "the meta mutex must be poisoned by the injected panic"
        );
    }

    // Applied-state reads recover the poisoned guard and serve the metadata.
    let (last_applied, last_membership) = sm.clone().applied_state().await.expect("applied_state");
    assert_eq!(last_applied, None);
    assert_eq!(last_membership, membership);

    // Poison `current_snapshot` too, and prove it took.
    {
        let current: &Mutex<Option<StoredSnapshot>> = sm.current_snapshot();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _g = current.lock();
                panic!("poison current snapshot");
            }))
            .is_err(),
            "the injected panic must fire while the snapshot guard is held"
        );
        assert!(
            current.lock().is_err(),
            "the snapshot mutex must be poisoned by the injected panic"
        );
    }

    // Snapshot publication writes through BOTH recovered mutexes: the build
    // captures `inner` (applied metadata) and publishes into
    // `current_snapshot`.
    let applied = lid(42);
    sm.meta()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .set_last_applied(Some(applied));
    let mut builder = sm.clone().get_snapshot_builder().await;
    let snap = builder
        .build_snapshot()
        .await
        .expect("snapshot build recovers the poisoned snapshot mutex");
    assert_eq!(snap.meta.last_log_id, Some(applied));
    assert_eq!(snap.meta.last_membership, membership);

    // Snapshot retrieval recovers the same poisoned mutex and serves the
    // publication, with metadata matching the applied state.
    let current = sm
        .clone()
        .get_current_snapshot()
        .await
        .expect("get_current_snapshot")
        .expect("a snapshot was published");
    assert_eq!(current.meta, snap.meta);
    let (last_applied, last_membership) = sm.clone().applied_state().await.expect("applied_state");
    assert_eq!(last_applied, Some(applied));
    assert_eq!(last_membership, snap.meta.last_membership);

    // After restoration from disk (a fresh state machine over the same
    // snapshot dir, i.e. the reboot path), the applied log id and membership
    // still match the snapshot metadata.
    let restored: Arc<PartitionStateMachine> = Arc::new(
        PartitionStateMachine::new(engine, 0, snap_dir, None, 0).expect("reopen state machine"),
    );
    let (restored_applied, restored_membership) = restored
        .clone()
        .applied_state()
        .await
        .expect("applied_state");
    assert_eq!(restored_applied, Some(applied));
    assert_eq!(restored_membership, snap.meta.last_membership);
}

#[tokio::test]
async fn try_get_log_entries_never_panics_on_inverted_range() {
    // Regression for the node-rejoin crash: openraft can request an
    // inverted `(last_applied, committed]` window during a promoted
    // group's snapshot-send race. `BTreeMap::range` would panic and, under
    // the fatal-panic build, abort the whole node. The guard must instead
    // return no entries.
    let mut store = MemLogStore::default();
    // Values, not literals, so this mirrors openraft's computed window
    // (and isn't a compile-time reversed-range lint).
    let (hi, lo) = (9u64, 5u64);
    let inverted = store
        .try_get_log_entries(hi..lo)
        .await
        .expect("inverted range returns Ok, not a panic");
    assert!(inverted.is_empty());
    let same = 5u64;
    let empty = store
        .try_get_log_entries(same..same)
        .await
        .expect("empty range returns Ok");
    assert!(empty.is_empty());
}

/// #1473 (defect 2): a snapshot build that is STILL IN FLIGHT (parked on the
/// build semaphore) when its member is retired must never publish into the
/// snapshot dir the successor reopens. Barrier-driven, not sleep-based.
#[tokio::test]
async fn a_build_in_flight_during_retire_never_publishes() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    engine
        .with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy")
                .1
                .blocking_wait();
        })
        .await;
    let sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
    let snap_dir = sm.snapshot_dir().to_path_buf();

    // Hold every build permit so the build parks after its capture.
    let permits = snapshot_build_sem()
        .acquire_many(snapshot_build_concurrency().max(1))
        .await
        .expect("hold every build permit");
    let mut builder = Arc::clone(&sm).get_snapshot_builder().await;
    assert!(builder.has_capture(), "a live member captures");
    let build = tokio::spawn(async move { builder.build_snapshot().await });

    // Retire: the parked build holds no lifecycle guard, so the exclusive
    // lock is granted at once and the member's epoch ends.
    drop(engine.lifecycle_exclusive().await);

    // Release the build: it re-enters the lifecycle lock, is refused, and
    // fails before any file I/O.
    drop(permits);
    let result = build.await.expect("the build task ran");
    assert!(
        result.is_err(),
        "a build resumed after retirement must fail"
    );
    assert!(
        !snapshot_ptr_path(&snap_dir).is_file(),
        "a retired build must never write the durable snapshot pointer"
    );
    let leftovers: Vec<_> = std::fs::read_dir(&snap_dir)
        .map(|d| d.flatten().map(|e| e.file_name()).collect())
        .unwrap_or_default();
    assert!(
        leftovers.is_empty(),
        "a retired build writes no artifact, found {leftovers:?}"
    );
    let _ = std::fs::remove_dir_all(&snap_dir);
}

/// A live process other than this one, killed and reaped on drop, so a failed
/// assertion leaves no zombie. Our own child, because a `/proc` mounted with
/// `hidepid` hides those of other users.
#[cfg(target_os = "linux")]
struct LiveProcess(std::process::Child);

#[cfg(target_os = "linux")]
impl LiveProcess {
    fn spawn() -> Self {
        // `cat` runs until its stdin closes.
        let child = std::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .spawn()
            .expect("spawn a live process");
        Self(child)
    }
}

#[cfg(target_os = "linux")]
impl Drop for LiveProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// #5134: the boot sweep removes the staging dirs of dead processes only, and
/// counts them for its one log line.
#[cfg(target_os = "linux")]
#[test]
fn the_orphan_sweep_counts_what_it_removes_and_spares_live_processes() {
    let temp = tempfile::tempdir().expect("temp dir");
    let make = |name: String| {
        let path = temp.path().join(name);
        std::fs::create_dir(&path).expect("create dir");
        path
    };
    // Above Linux's largest pid (2^22): no live process has these.
    for pid in 4_000_000_000_u32..4_000_000_070 {
        let dir = make(format!("{RAFT_SNAPSHOT_DIR_PREFIX}{pid}-p0-1-0"));
        std::fs::write(dir.join("snap.tmp"), b"partial").expect("write partial");
    }
    let me = std::process::id();
    let other = LiveProcess::spawn();
    let live = other.0.id();
    let kept = [
        make(format!("{RAFT_SNAPSHOT_DIR_PREFIX}{me}-p0-1-0")),
        make(format!("{RAFT_SNAPSHOT_DIR_PREFIX}{live}-p0-1-0")),
        make("unrelated-4000000000-p0".to_string()),
    ];

    let swept = sweep_orphaned_snapshot_dirs_in(temp.path(), |path| std::fs::remove_dir_all(path));
    assert_eq!((swept.removed, swept.failed), (70, 0), "{swept:?}");
    assert!(swept.first_failure.is_none(), "{swept:?}");
    assert!(kept.iter().all(|p| p.is_dir()), "a live dir was removed");
    let left = std::fs::read_dir(temp.path()).expect("list").count();
    assert_eq!(left, kept.len());

    let again = sweep_orphaned_snapshot_dirs_in(temp.path(), |path| std::fs::remove_dir_all(path));
    assert_eq!((again.removed, again.failed), (0, 0), "{again:?}");
}

/// #5134: a dir the boot sweep cannot remove does not stop it. It counts the
/// failures, keeps the first, and ignores a dir another process swept first.
#[cfg(target_os = "linux")]
#[test]
fn the_orphan_sweep_carries_on_after_a_failed_removal_and_keeps_the_first() {
    use std::io::ErrorKind;

    let temp = tempfile::tempdir().expect("temp dir");
    // Above Linux's largest pid (2^22): no live process has these.
    let mut orphans: Vec<_> = (4_000_000_000_u32..4_000_000_008)
        .map(|pid| {
            let name = format!("{RAFT_SNAPSHOT_DIR_PREFIX}{pid}-p0-1-0");
            let path = temp.path().join(name);
            std::fs::create_dir(&path).expect("create dir");
            path
        })
        .collect();

    // `read_dir` order is unspecified, so outcomes go by attempt, not by path.
    let attempts = std::cell::RefCell::new(Vec::new());
    let swept = sweep_orphaned_snapshot_dirs_in(temp.path(), |path| {
        let attempt = attempts.borrow().len();
        attempts.borrow_mut().push(path.to_path_buf());
        match attempt {
            1 => Err(ErrorKind::NotFound.into()),
            2 | 4 => Err(ErrorKind::PermissionDenied.into()),
            _ => std::fs::remove_dir_all(path),
        }
    });

    let attempts = attempts.into_inner();
    let mut attempted = attempts.clone();
    attempted.sort();
    orphans.sort();
    assert_eq!(attempted, orphans, "every orphan is attempted once");

    let really_removed = orphans.iter().filter(|p| !p.exists()).count();
    assert_eq!(really_removed, 5);
    assert_eq!(
        (swept.removed, swept.failed),
        (really_removed, 2),
        "{swept:?}"
    );
    let (path, error) = swept.first_failure.expect("a first failure");
    assert_eq!(
        (path, error.kind()),
        (attempts[2].clone(), ErrorKind::PermissionDenied)
    );
}

/// #1473 (defect 3): retiring a volatile member reclaims its temp snapshot
/// staging dir; a durable member's snapshot dir is never touched.
#[tokio::test]
async fn retire_reclaims_a_volatile_snapshot_dir_but_never_a_durable_one() {
    // Volatile member: temp-anchored snapshot dir.
    let volatile_engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let volatile = RaftPartition::bootstrap_single(0, 0, "127.0.0.1:0".into(), volatile_engine)
        .await
        .expect("boot a volatile single voter");
    assert!(volatile.has_volatile_snapshot_dir());
    let volatile_dir = volatile.snapshot_dir().to_path_buf();
    assert!(volatile_dir.is_dir(), "the volatile staging dir exists");
    volatile.retire().await.expect("retire the volatile member");
    assert!(volatile.is_retired());
    assert!(
        !volatile_dir.exists(),
        "retiring a volatile member reclaims its staging dir"
    );

    // Durable member: snapshot dir anchors under the log dir.
    let log_dir = unique_log_dir("retire-durable");
    let durable_engine = DeepthiHandle::spawn(Journal::in_memory_partition(1), 1, None);
    let durable = RaftPartition::bootstrap_single_durable(
        1,
        1,
        "127.0.0.1:0".into(),
        durable_engine,
        &log_dir,
    )
    .await
    .expect("boot a durable single voter");
    assert!(!durable.has_volatile_snapshot_dir());
    let durable_snap_dir = durable.snapshot_dir().to_path_buf();
    durable.retire().await.expect("retire the durable member");
    assert!(durable.is_retired());
    assert!(
        durable.log_is_closed(),
        "no log flush may outlive the retirement: a rebuild replaces the directory (#4684)"
    );
    assert!(
        durable_snap_dir.exists(),
        "a durable snapshot dir is a recovery point — never reclaimed on retire"
    );
    let _ = std::fs::remove_dir_all(&log_dir);
}

/// #1473 (defect 3, bound): N rebuilds leave at most one live volatile
/// snapshot directory — each retire reclaims the predecessor's staging dir.
#[tokio::test]
async fn repeated_rebuilds_leave_at_most_one_volatile_snapshot_dir() {
    fn live_volatile_dirs(partition_id: u64) -> usize {
        let prefix = format!(
            "{RAFT_SNAPSHOT_DIR_PREFIX}{}-p{partition_id}-",
            std::process::id()
        );
        std::fs::read_dir(std::env::temp_dir())
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|e| {
                        e.file_name()
                            .to_str()
                            .is_some_and(|n| n.starts_with(&prefix))
                            && e.file_type().map(|t| t.is_dir()).unwrap_or(false)
                    })
                    .count()
            })
            .unwrap_or(0)
    }

    let partition_id = 7;
    let engine = DeepthiHandle::spawn(
        Journal::in_memory_partition(partition_id),
        partition_id,
        None,
    );
    // Boot + retire the same member repeatedly (each rebuild allocates a
    // fresh temp staging dir). After every retire the predecessor's dir is
    // reclaimed, so at most the CURRENT member's dir survives.
    let mut member =
        RaftPartition::bootstrap_single(0, partition_id, "127.0.0.1:0".into(), engine.clone())
            .await
            .expect("boot the initial volatile member");
    for round in 0..4 {
        member.retire().await.expect("retire the member");
        assert!(
            live_volatile_dirs(partition_id) <= 1,
            "after retire #{round} at most one volatile dir may survive, found {}",
            live_volatile_dirs(partition_id)
        );
        member =
            RaftPartition::bootstrap_single(0, partition_id, "127.0.0.1:0".into(), engine.clone())
                .await
                .expect("boot the successor volatile member");
    }
    member.retire().await.expect("retire the last member");
    assert_eq!(
        live_volatile_dirs(partition_id),
        0,
        "retiring the last member reclaims its staging dir too"
    );
}

/// #1473 DEFECT-CLASS GUARD: every engine-touching state-machine operation
/// (apply, snapshot capture/build, receive, install) that runs or resumes
/// after its member was retired is refused BEFORE it touches the engine or
/// the snapshot dir — including an install whose receive began before the
/// retirement (the "passed the fence, then parked" interleaving). One lock,
/// one epoch: no operation needs a bespoke fence.
#[tokio::test]
async fn every_state_machine_operation_is_refused_after_retirement() {
    // A source with a deployed definition, to produce a real snapshot.
    let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    src.with(|j| {
        j.apply_command_at(deploy_command(), 1)
            .expect("deploy")
            .1
            .blocking_wait();
    })
    .await;
    let src_sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(src, 0).expect("src dir"));
    let mut src_builder = Arc::clone(&src_sm).get_snapshot_builder().await;
    let snap = src_builder.build_snapshot().await.expect("source snapshot");
    let mut bytes = Vec::new();
    {
        use tokio::io::AsyncReadExt;
        let mut reader = snap.snapshot;
        reader.read_to_end(&mut bytes).await.expect("read snapshot");
    }

    // The member under test: begin receiving BEFORE retirement.
    let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let mut sm: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("dst dir"));
    let mut received = sm.begin_receiving_snapshot().await.expect("begin receive");
    {
        use tokio::io::AsyncWriteExt;
        received.write_all(&bytes).await.expect("write body");
        received.flush().await.expect("flush body");
    }

    // Retire the member (the exclusive lifecycle lock ends its epoch).
    drop(dst.lifecycle_exclusive().await);

    // install: refused before deserialization/adoption — engine untouched.
    let install = sm.install_snapshot(&snap.meta, received).await;
    assert!(install.is_err(), "a retired member must refuse an install");
    let processes = dst.with(|j| j.state().processes.len()).await;
    assert_eq!(
        processes, 0,
        "a refused install never adopts into the engine"
    );
    assert!(!snapshot_ptr_path(sm.snapshot_dir()).is_file());

    // receive: refused.
    assert!(sm.begin_receiving_snapshot().await.is_err());

    // apply: refused, engine untouched.
    let applied = apply_entry(&sm, 1, vec![ReplicatedCommand::new(deploy_command(), 1)]).await;
    assert!(applied.is_err(), "a retired member must refuse an apply");
    let processes = dst.with(|j| j.state().processes.len()).await;
    assert_eq!(processes, 0, "a refused apply never reaches the engine");

    // capture/build: no capture, so the build fails before file I/O.
    let mut builder = Arc::clone(&sm).get_snapshot_builder().await;
    assert!(!builder.has_capture(), "a retired member captures nothing");
    assert!(builder.build_snapshot().await.is_err());
    assert!(!snapshot_ptr_path(sm.snapshot_dir()).is_file());

    // A SUCCESSOR bound to the new epoch on the same engine is admitted.
    let successor: Arc<PartitionStateMachine> =
        Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("successor dir"));
    apply_entry(
        &successor,
        1,
        vec![ReplicatedCommand::new(deploy_command(), 1)],
    )
    .await
    .expect("the successor applies");
    for dir in [
        src_sm.snapshot_dir(),
        sm.snapshot_dir(),
        successor.snapshot_dir(),
    ] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// #1473 (review): a member that REOPENS a durable snapshot dir continues in
/// a strictly newer generation, so a late predecessor build/install can never
/// collide with (or be mistaken for) the successor's artifact on the shared
/// dir. The generation is derived from the durable pointer's file name.
#[test]
fn a_reopened_snapshot_dir_continues_in_a_newer_generation() {
    assert_eq!(snapshot_generation_of("snap-1.bin"), 0);
    assert_eq!(snapshot_generation_of("snap-g1-1.bin"), 1);
    assert_eq!(snapshot_generation_of("snap-installed-g3-2.bin"), 2 + 1);
    assert_eq!(snapshot_generation_of("snap-g41-7.bin"), 41);
    // An unrecognized shape is generation 0 (pre-#1473), never a panic.
    assert_eq!(snapshot_generation_of("unrelated.bin"), 0);
}

/// #1473 DEFECT-CLASS GUARD (drain): retirement waits for every in-flight
/// shared holder of the engine lifecycle lock (a parked apply / build /
/// install) and fails CLOSED past its bound, so a rebuild never proceeds
/// over predecessor work still touching the engine. Once the holder leaves,
/// retirement succeeds.
#[tokio::test]
async fn retire_drains_in_flight_work_and_fails_closed_past_the_bound() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let member = RaftPartition::bootstrap_single(0, 0, "127.0.0.1:0".into(), engine.clone())
        .await
        .expect("boot a volatile single voter");
    // Simulate a parked apply/install: hold the member's epoch shared.
    let in_flight = engine
        .lifecycle_enter(engine.lifecycle_epoch())
        .await
        .expect("the live member's epoch is admitted");
    let blocked = member
        .retire_within(std::time::Duration::from_millis(50))
        .await;
    assert!(
        blocked.is_err(),
        "retire must fail closed while work is in flight"
    );
    drop(in_flight);
    let exclusive = member
        .retire_within(std::time::Duration::from_secs(5))
        .await
        .expect("retire succeeds once the in-flight work drained");
    assert!(member.is_retired());
    // While the rebuild holds the exclusive guard, epoch-agnostic fan-out
    // (lifecycle_shared) cannot interleave with its engine resolution.
    let fan_out = tokio::time::timeout(
        std::time::Duration::from_millis(50),
        engine.lifecycle_shared(),
    )
    .await;
    assert!(fan_out.is_err(), "fan-out must wait for the rebuild's swap");
    drop(exclusive);
    let _fan_out =
        tokio::time::timeout(std::time::Duration::from_secs(5), engine.lifecycle_shared())
            .await
            .expect("fan-out proceeds after the swap");
}

/// #4497 (review): the chunk writes of a snapshot being received run on the
/// inbound RPC's task, outside the engine lifecycle lock. A crash must wait for
/// a chunk write already under way and refuse every later one, so nothing
/// writes into the durable directory after `crash` returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_drains_a_paused_snapshot_chunk_write_and_refuses_later_ones() {
    use openraft_legacy::network_v1::ChunkedSnapshotReceiver;
    use tokio::io::AsyncWriteExt;

    let raft_dir = unique_log_dir("4497-receive-crash");
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let member =
        RaftPartition::bootstrap_single_durable(0, 0, "n0".to_string(), engine.clone(), &raft_dir)
            .await
            .expect("boot a durable member");
    // A sole voter would elect itself between the two chunks and refuse the second.
    member.raft.runtime_config().elect(false);

    // A real first chunk through openraft's receive path: the stream stays
    // open (`done: false`) and its handle outlives the RPC.
    let chunk = |offset: u64, data: &[u8]| openraft_legacy::network_v1::InstallSnapshotRequest {
        vote: Vote::new_committed(99, 9),
        meta: openraft_legacy::network_v1::SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
            snapshot_id: "4497".into(),
        },
        offset,
        data: data.to_vec(),
        done: false,
    };
    member
        .raft
        .install_snapshot(chunk(0, b"first"))
        .await
        .expect("the first chunk is received");
    let incoming = std::fs::read_dir(member.snapshot_dir())
        .expect("snapshot dir")
        .flatten()
        .map(|e| e.path())
        .find(|p| p.to_string_lossy().contains("incoming-"))
        .expect("the receive opened its incoming file");
    // The chunk is acknowledged before it lands; pausing the gate ahead of it
    // would park the next RPC on it.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while std::fs::read(&incoming).expect("read the partial") != b"first" {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first chunk lands");
    // A handle a paused RPC task still holds across the crash.
    let held_path = member.snapshot_dir().join("incoming-held.tmp");
    let mut held = SnapshotFile::receiving(
        std::fs::File::create(&held_path).expect("create the held body"),
        held_path.clone(),
        InFlightSnapshot::register(&Arc::default(), &held_path),
        &member.snapshot_gate(),
    );
    held.write_all(b"live").await.expect("a live member writes");
    held.flush().await.expect("a live member writes");

    // Pause a chunk write inside the member's gate; the RPC's next chunk is
    // acknowledged meanwhile.
    let (entered_tx, entered) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let handle = held.handle();
    let paused = std::thread::spawn(move || {
        handle.with(|_| {
            entered_tx.send(()).expect("signal");
            released.recv().expect("release");
            Ok(())
        })
    });
    entered.recv().expect("the write is under way");
    member
        .raft
        .install_snapshot(chunk(5, b"second"))
        .await
        .expect("the second chunk is acknowledged");

    let member = Arc::new(member);
    let crash = tokio::spawn({
        let member = Arc::clone(&member);
        async move { member.crash().await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        !crash.is_finished(),
        "crash must wait for the chunk write already under way"
    );
    release.send(()).expect("release the paused write");
    paused.join().expect("join").expect("a started write lands");
    crash.await.expect("join").expect("a joined crash");

    // The queued chunk either landed before the crash returned or never will.
    let at_crash = std::fs::read(&incoming).expect("read the partial");
    assert!(
        at_crash == b"first" || at_crash == b"firstsecond",
        "{at_crash:?}"
    );
    // The resumed RPC's handle can no longer write.
    let resumed = async {
        held.write_all(b"late").await?;
        held.flush().await
    };
    assert!(resumed.await.is_err(), "a late chunk write is refused");
    assert_eq!(std::fs::read(&held_path).expect("read"), b"live");
    assert_eq!(std::fs::read(&incoming).expect("read"), at_crash);

    drop(member);
    shutdown_engine(engine).await;
    let _ = std::fs::remove_dir_all(&raft_dir);
}

/// The receive body honours the seek/overwrite contract openraft's chunked
/// receive relies on, including a write larger than one gated chunk.
#[tokio::test]
async fn a_received_body_writes_at_the_sought_offset() {
    use tokio::io::{AsyncSeekExt, AsyncWriteExt};

    let dir = unique_log_dir("4497-gated-body");
    std::fs::create_dir_all(&dir).expect("dir");
    let path = dir.join("incoming-1.tmp");
    let mut body = SnapshotFile::receiving(
        std::fs::File::create(&path).expect("create"),
        path.clone(),
        InFlightSnapshot::register(&Arc::default(), &path),
        &super::halt::SnapshotGate::default(),
    );
    let mut expected: Vec<u8> = (0..5 * 1024 * 1024_u32).map(|i| (i % 251) as u8).collect();
    body.write_all(&expected).await.expect("write");
    // A re-sent chunk at an earlier offset, with the last write outstanding.
    assert_eq!(
        body.seek(std::io::SeekFrom::Start(7)).await.expect("seek"),
        7
    );
    body.write_all(b"again").await.expect("rewrite");
    expected[7..12].copy_from_slice(b"again");
    // No flush: `into_parts` itself waits for the acknowledged write.
    let (file, _, _in_flight) = body.into_parts().await.expect("into parts");
    drop(file);
    assert!(std::fs::read(&path).expect("read") == expected);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A served body reads like the plain file across seeks, including one made
/// with bytes read ahead and one relative to them.
#[tokio::test]
async fn a_served_body_reads_at_the_sought_offset() {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};

    let dir = unique_log_dir("4828-gated-read");
    std::fs::create_dir_all(&dir).expect("dir");
    let path = dir.join("snap-1.bin");
    let expected: Vec<u8> = (0..5 * 1024 * 1024_u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(&path, &expected).expect("write");
    let file = tokio::fs::File::open(&path).await.expect("open");
    let gate = super::halt::SnapshotGate::default();
    let mut body = SnapshotFile::open(file, path, &gate).await;
    let mut all = Vec::new();
    body.read_to_end(&mut all).await.expect("read");
    assert!(all == expected);

    let from = std::io::SeekFrom::Start(100);
    assert_eq!(body.seek(from).await.expect("seek"), 100);
    // A cancelled read: its bytes are read ahead of the reader.
    let mut buf = [0u8; 64];
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut lost = tokio::io::ReadBuf::new(&mut buf);
    let polled = tokio::io::AsyncRead::poll_read(Pin::new(&mut body), &mut cx, &mut lost);
    if polled.is_pending() {
        assert_eq!(body.stream_position().await.expect("position"), 100);
        let by = std::io::SeekFrom::Current(10);
        assert_eq!(body.seek(by).await.expect("seek"), 110);
    } else {
        let to = std::io::SeekFrom::Start(110);
        body.seek(to).await.expect("seek");
    }
    let mut next = [0u8; 20];
    body.read_exact(&mut next).await.expect("read");
    assert_eq!(next, expected[110..130]);
    gate.close();
    assert!(body.read_u8().await.is_err(), "closed with its member");
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1473 (review): `begin_receiving_snapshot` holds the member's
/// epoch-checked lifecycle guard across its orphan sweep AND the
/// `truncate(true)` file open — not a bare `is_retired()` probe — so a
/// predecessor receive parked in that open cannot truncate the successor's
/// incoming snapshot on the shared dir (both members derive
/// `incoming-<pid>-<seq>.tmp` from the same partition + process id, and
/// each member's `recv_idx` restarts at 0, so the names collide).
///
/// The interleaving this guards, deterministically: a receive is parked
/// INSIDE the state machine's receive (an in-flight shared guard held by a
/// detached task — the same shape as openraft's sm worker, which
/// `Raft::shutdown` does NOT join) → retirement's exclusive acquisition
/// must wait for it (it cannot construct the successor over the parked
/// open) → the receive completes → retirement drains and retires the epoch
/// → the successor's receive on the same dir is admitted under the new
/// epoch, its file intact.
#[tokio::test]
async fn receive_holds_the_lifecycle_guard_through_the_sweep_and_file_open() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let member = RaftPartition::bootstrap_single(0, 0, "127.0.0.1:0".into(), engine.clone())
        .await
        .expect("boot a volatile single voter");
    // A predecessor state machine on a DURABLE-style dir (survives retire).
    let dir = unique_log_dir("1473-recv");
    std::fs::create_dir_all(&dir).expect("recv dir");
    let predecessor: Arc<PartitionStateMachine> = Arc::new(
        PartitionStateMachine::new(engine.clone(), 0, dir.clone(), None, 0)
            .expect("predecessor sm"),
    );

    // Park a receive INSIDE the sweep+open on a detached task (the sm-worker
    // shape): it takes the member's shared lifecycle guard — exactly what
    // `begin_receiving_snapshot` now holds across the sweep + file open —
    // and keeps it held open-ended, modelling the predecessor suspended in
    // its file open. A barrier reports it parked.
    let (opened_tx, opened_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let parked = {
        let sm = Arc::clone(&predecessor);
        tokio::spawn(async move {
            let sm = sm;
            // Hold the shared guard across the receive's sweep + file open,
            // as the #1473 fix does, and keep it held past the open.
            let _guard = sm.enter_lifecycle().await.expect("live epoch admitted");
            let _file = sm
                .begin_receiving_snapshot()
                .await
                .expect("receive opens its incoming file");
            let _ = opened_tx.send(());
            let _ = release_rx.await;
        })
    };
    opened_rx
        .await
        .expect("the receive parked with its file open");

    // While that receive's guard is in flight, retirement's exclusive
    // acquisition cannot complete — the rebuild's successor construction is
    // never interleaved with the parked open.
    let blocked = member
        .retire_within(std::time::Duration::from_millis(50))
        .await;
    assert!(
        blocked.is_err(),
        "retirement must wait for a receive parked in its file open"
    );

    // Complete the parked receive; retirement now drains and retires.
    let _ = release_tx.send(());
    parked.await.expect("the parked receive finished");
    let exclusive = member
        .retire_within(std::time::Duration::from_secs(5))
        .await
        .expect("retire succeeds once the parked receive left");
    assert!(member.is_retired());
    drop(exclusive);

    // A SUCCESSOR bound to the new epoch receives into the same dir without
    // any predecessor open still able to truncate its file.
    let successor: Arc<PartitionStateMachine> = Arc::new(
        PartitionStateMachine::new(engine.clone(), 0, dir.clone(), None, 0)
            .expect("successor sm on the predecessor's durable dir"),
    );
    let incoming = successor
        .begin_receiving_snapshot()
        .await
        .expect("the successor receives under the new epoch");
    let incoming_path = incoming.path().to_path_buf();
    assert!(
        incoming_path.starts_with(&dir),
        "the successor's incoming file lives in the shared dir"
    );
    assert!(
        incoming_path.is_file(),
        "no predecessor open truncated the successor's incoming snapshot"
    );
    drop(incoming);
    // And the RETIRED predecessor is refused before it touches the dir.
    assert!(predecessor.begin_receiving_snapshot().await.is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1880: a 3-voter partition under the benchmark's load shape —
/// concurrent creates carrying a 10 KB variable payload proposed to the
/// leader, interleaved with leader-local (soft) activations and replicated
/// completions — must never trip the replica-divergence fail-stop: every
/// replica applies the same committed entries to the same state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_voters_stay_convergent_under_concurrent_create_complete_load() {
    use nanobpmn_engine_core::Value;

    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let store_dir = unique_log_dir(&format!("1880-spill-{id}"));
        std::fs::create_dir_all(&store_dir).expect("store dir");
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(move |j| {
                let spill = Arc::new(
                    nano_server_storage::varspill::VarSpillStore::open(Some(
                        &store_dir.join("var-spill.sqlite"),
                    ))
                    .expect("open spill store"),
                );
                // One store per node backs both tiers, as in production.
                j.set_spill(Arc::clone(&spill), 0);
                j.set_cold_spill(spill, 1, 0);
                j.set_replicated_apply(true);
            })
            .await;
        let p = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let parts = Arc::new(parts);
    let leader = &parts[0];
    leader
        .propose(
            Command::DeployProcess(
                ProcessBuilder::new("bench")
                    .start_event("s")
                    .service_task("t", "work")
                    .end_event("e")
                    .connect("s", "t")
                    .connect("t", "e")
                    .build()
                    .expect("valid process"),
            ),
            1_000,
        )
        .await
        .expect("deploy");
    leader
        .propose(Command::SetLenientCompletion { lenient: true }, 1_001)
        .await
        .expect("lenient");
    let payload = "x".repeat(10 * 1024);
    let clock = Arc::new(AtomicU64::new(2_000));
    let creates_per_producer = 60u64;
    let producers = 25u64;
    let mut tasks = Vec::new();
    for _ in 0..producers {
        let parts = Arc::clone(&parts);
        let clock = Arc::clone(&clock);
        let payload = payload.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..creates_per_producer {
                let mut vars = BTreeMap::new();
                vars.insert("payload".to_string(), Value::Str(payload.clone()));
                let now = clock.fetch_add(1, Ordering::Relaxed);
                parts[0]
                    .propose(Command::create_instance_with("bench", vars), now)
                    .await
                    .expect("create");
            }
        }));
    }
    let total = producers * creates_per_producer;
    let completed = Arc::new(AtomicU64::new(0));
    for w in 0..10u64 {
        let parts = Arc::clone(&parts);
        let clock = Arc::clone(&clock);
        let completed = Arc::clone(&completed);
        tasks.push(tokio::spawn(async move {
            while completed.load(Ordering::Relaxed) < total {
                let now = clock.fetch_add(1, Ordering::Relaxed);
                let jobs = parts[0]
                    .sm_engine()
                    .with(move |j| {
                        j.activate_jobs_with_fetch(
                            "work",
                            format!("w{w}"),
                            8,
                            60_000,
                            now,
                            Vec::new(),
                        )
                    })
                    .await;
                if jobs.is_empty() {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                    continue;
                }
                for job in jobs {
                    let now = clock.fetch_add(1, Ordering::Relaxed);
                    let item = parts[0]
                        .propose_result(
                            Command::complete_job_with(
                                job.key,
                                BTreeMap::from([
                                    ("payload".to_string(), Value::Str("done".into())),
                                    ("w".to_string(), Value::Int(w as i64)),
                                ]),
                            ),
                            now,
                        )
                        .await
                        .expect("complete");
                    if item.error.is_none() {
                        completed.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }
    // Compaction churn: every node snapshots (and the leader purges its
    // log) mid-load, so lagging followers resync through snapshot installs.
    let compacting = Arc::new(AtomicBool::new(true));
    let compactor = {
        let parts = Arc::clone(&parts);
        let compacting = Arc::clone(&compacting);
        tokio::spawn(async move {
            while compacting.load(Ordering::Relaxed) {
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                for p in parts.iter() {
                    let _ = p.raft.trigger().snapshot().await;
                }
                // The leader's background tick sheds hot RAM (leader-local).
                parts[0]
                    .sm_engine()
                    .with(|j| {
                        j.maybe_var_spill_pressure();
                        j.maybe_cold_spill();
                    })
                    .await;
                let applied = parts[0].raft.metrics().borrow_watched().snapshot;
                if let Some(applied) = applied {
                    let _ = parts[0].raft.trigger().purge_log(applied.index).await;
                }
            }
        })
    };
    // Bounded: a fail-stopped follower pair loses quorum, which would
    // otherwise park `propose` (and the completion pollers) forever
    // instead of reporting the regression.
    tokio::time::timeout(std::time::Duration::from_secs(180), async {
        for t in tasks {
            t.await.expect("load task");
        }
    })
    .await
    .expect("load phase timed out (quorum lost — a replica fail-stopped?)");
    compacting.store(false, Ordering::Relaxed);
    compactor.await.expect("compactor");
    wait_all_applied(&parts).await;
    // Matching applied indices do not prove the snapshots succeeded: a
    // snapshot storage error shuts the core down after its last apply.
    // Force one more snapshot on every voter and wait (bounded) for its
    // publication at the final applied index, then check core health.
    for (id, p) in parts.iter().enumerate() {
        let target = p
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|l| l.index);
        // A trigger landing while a build is in flight is a no-op, so
        // re-trigger until the publication reaches the target.
        let mut published = false;
        for _ in 0..60 {
            p.raft.trigger().snapshot().await.expect("trigger snapshot");
            let raft = &p.raft;
            if wait_until(500, || {
                raft.metrics().borrow_watched().snapshot.map(|l| l.index) >= target
            })
            .await
            {
                published = true;
                break;
            }
        }
        assert!(
            published,
            "node {id} did not publish a snapshot at {target:?}: {:?}",
            p.raft.metrics().borrow_watched()
        );
        assert!(
            p.raft.metrics().borrow_watched().running_state.is_ok(),
            "node {id} Raft core shut down: {:?}",
            p.raft.metrics().borrow_watched().running_state
        );
    }
    for (id, p) in parts.iter().enumerate() {
        assert_eq!(p.divergence(), None, "node {id} diverged");
    }
    let claims: Vec<_> = parts.iter().map(|p| p.digest_claim()).collect();
    assert!(claims[0].is_some(), "the leader recorded a chain");
    assert_eq!(claims[0], claims[1], "follower 1 chain differs");
    assert_eq!(claims[0], claims[2], "follower 2 chain differs");
    for p in parts.iter() {
        p.raft.shutdown().await.ok();
    }
}

// --- #2387: the multi-entry staging protocol across an RF=3 group ---
//
// Defect class: a staged install unit spans several Raft entries, so the
// staging buffer is replicated state that must survive every lifecycle
// event of a replica — a leader lost mid-stage, a follower rebuilt from a
// snapshot taken mid-stage, a node restarted mid-stage — and end
// byte-identical on every replica, the unit published whole or not at
// all.

/// A process-deployment record for the staged-unit tests.
fn staged_record(id: &str, key: u64) -> Event {
    Event::ProcessDeployed {
        deployment_key: key,
        process_definition_key: key,
        version: 1,
        process: ProcessBuilder::new(id)
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .expect("valid process"),
    }
}

fn staged_install(id: &str, key: u64, stage: nanobpmn_engine_core::InstallStage) -> Command {
    Command::InstallDeployment {
        events: vec![staged_record(id, key)],
        stage,
        fragment: None,
    }
}

/// The replica's whole engine state, serialized: replicas are compared
/// byte for byte.
async fn state_bytes(engine: &DeepthiHandle) -> Vec<u8> {
    engine
        .with(|j| serde_json::to_vec(&j.engine().snapshot().state).expect("state encodes"))
        .await
}

/// `(staged record count, published?)` per id, read from `engine`.
async fn staged_view(engine: &DeepthiHandle, ids: &[&'static str]) -> (usize, Vec<bool>) {
    let ids = ids.to_vec();
    engine
        .with(move |j| {
            let state = j.engine().state();
            (
                state.staged_deployment_install.len(),
                ids.iter()
                    .map(|id| state.latest_active_process(id).is_some())
                    .collect(),
            )
        })
        .await
}

/// Waits until `part` has applied at least `index`.
async fn applied_at_least(part: &RaftPartition, index: u64) -> bool {
    wait_until(10_000, || {
        part.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .is_some_and(|l| l.index >= index)
    })
    .await
}

fn last_log_index(part: &RaftPartition) -> u64 {
    part.raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap_or(0)
}

/// Boots `voters` in-process members of partition 0 over `cluster`
/// (node 0 elected leader); returns the partitions and their engines.
async fn boot_staging_group(
    cluster: &crate::raft_net::LocalCluster,
    voters: u64,
) -> (Vec<RaftPartition>, Vec<DeepthiHandle>) {
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let (mut parts, mut engines) = (Vec::new(), Vec::new());
    for id in 0..voters {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let p = RaftPartition::bootstrap_member(id, 0, engine.clone(), transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
        engines.push(engine);
    }
    let mut members = BTreeMap::new();
    for id in 0..voters {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "node 0 should win the initial election"
    );
    (parts, engines)
}

/// Stages `Begin` + `Continue` of unit `unit` (records `a`, `b`) through
/// `leader` and waits until every part applied them.
async fn stage_two_batches(leader: &RaftPartition, parts: &[&RaftPartition], unit: u64) {
    use nanobpmn_engine_core::InstallStage as S;
    leader
        .propose(staged_install("a", 11, S::Begin { unit }), 1_000)
        .await
        .expect("begin");
    leader
        .propose(staged_install("b", 12, S::Continue { unit, seq: 1 }), 1_001)
        .await
        .expect("continue");
    let idx = last_log_index(leader);
    for (n, p) in parts.iter().enumerate() {
        assert!(applied_at_least(p, idx).await, "part {n} applies the stage");
    }
}

/// Asserts every engine holds byte-identical state.
async fn assert_byte_identical(engines: &[&DeepthiHandle], what: &str) {
    let reference = state_bytes(engines[0]).await;
    for (n, e) in engines.iter().enumerate().skip(1) {
        assert!(
            state_bytes(e).await == reference,
            "{what}: replica {n} state differs byte-wise from replica 0"
        );
    }
}

/// #2387: the leader dies mid-stage (`Begin`, `Continue` committed, no
/// `Commit`). The new leader either COMPLETES the unit (the retried
/// `Commit`) or DISCARDS it (a fresh reconcile pass `Begin`s a new unit),
/// and both survivors end byte-identical, the unit published whole or
/// not at all.
async fn leader_killed_mid_stage(complete: bool) {
    use nanobpmn_engine_core::InstallStage as S;
    let cluster = crate::raft_net::LocalCluster::default();
    let (parts, engines) = boot_staging_group(&cluster, 3).await;
    stage_two_batches(&parts[0], &[&parts[0], &parts[1], &parts[2]], 7).await;
    for e in &engines {
        assert_eq!(staged_view(e, &["a", "b"]).await, (2, vec![false, false]));
    }
    assert_byte_identical(&[&engines[0], &engines[1], &engines[2]], "mid-stage").await;

    parts[0].raft.shutdown().await.ok();
    assert!(
        wait_until(10_000, || matches!(
            parts[1].raft.metrics().borrow_watched().current_leader,
            Some(1) | Some(2)
        ))
        .await,
        "the survivors elect a new leader"
    );
    let new_leader = parts[1]
        .raft
        .metrics()
        .borrow_watched()
        .current_leader
        .and_then(|id| usize::try_from(id).ok())
        .expect("new leader");
    let leader = &parts[new_leader];
    if complete {
        leader
            .propose(
                staged_install("c", 13, S::Commit { unit: 7, seq: 2 }),
                1_002,
            )
            .await
            .expect("commit");
    } else {
        leader
            .propose(staged_install("d", 14, S::Begin { unit: 8 }), 1_002)
            .await
            .expect("fresh begin");
        leader
            .propose(
                staged_install("e", 15, S::Commit { unit: 8, seq: 1 }),
                1_003,
            )
            .await
            .expect("fresh commit");
        // The stale unit's late Commit publishes nothing.
        leader
            .propose(
                staged_install("c", 13, S::Commit { unit: 7, seq: 2 }),
                1_004,
            )
            .await
            .expect("stale commit applies (as a no-op)");
    }
    let idx = last_log_index(leader);
    for p in [&parts[1], &parts[2]] {
        assert!(
            applied_at_least(p, idx).await,
            "survivor applies the outcome"
        );
    }
    let ids = ["a", "b", "c", "d", "e"];
    let want = if complete {
        vec![true, true, true, false, false]
    } else {
        vec![false, false, false, true, true]
    };
    for e in [&engines[1], &engines[2]] {
        assert_eq!(staged_view(e, &ids).await, (0, want.clone()));
    }
    assert_byte_identical(&[&engines[1], &engines[2]], "after failover").await;
    for p in &parts[1..] {
        p.raft.shutdown().await.ok();
    }
}

/// #2578: a chunked signal broadcast survives a leader change. The
/// continuation is replicated engine state, so the new leader resumes the
/// chain where the killed one left it: every subscriber at broadcast time
/// receives the signal exactly once, a duplicate proposal of the finished
/// chain is a no-op, and the survivors end byte-identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_chunked_broadcast_resumes_exactly_once_after_failover() {
    const CAP: usize = 3;
    const SUBSCRIBERS: usize = 8;
    let cluster = crate::raft_net::LocalCluster::default();
    let (parts, engines) = boot_staging_group(&cluster, 3).await;
    for e in &engines {
        e.with(|j| j.set_fanout_cap_ceiling_for_test(CAP)).await;
    }
    let process = ProcessBuilder::new("await-signal")
        .start_event("s")
        .signal_intermediate_catch_event("await", "all-clear")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid process");
    let leader = &parts[0];
    leader
        .propose(Command::DeployProcess(process), 1_000)
        .await
        .expect("deploy");
    for n in 0..SUBSCRIBERS {
        leader
            .propose(Command::create_instance("await-signal"), 1_001 + n as u64)
            .await
            .expect("create");
    }
    let correlated = |events: &[Event]| {
        events
            .iter()
            .filter(|e| matches!(e, Event::SignalCorrelated { .. }))
            .count()
    };
    let first = leader
        .propose(
            Command::BroadcastSignal {
                signal_name: "all-clear".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            },
            2_000,
        )
        .await
        .expect("broadcast");
    assert_eq!(correlated(&first), CAP, "the first chunk is capped");
    let pending = |e: &DeepthiHandle| {
        let e = e.clone();
        async move { e.with(|j| j.engine().pending_fanout_keys()).await }
    };
    let keys = pending(&engines[0]).await;
    assert_eq!(keys.len(), 1, "the continuation is recorded");
    let second = leader
        .propose(Command::ContinueFanout { key: keys[0] }, 2_001)
        .await
        .expect("second chunk");
    assert_eq!(correlated(&second), CAP);
    let idx = last_log_index(leader);
    for p in &parts {
        assert!(
            applied_at_least(p, idx).await,
            "every replica applies chunk 2"
        );
    }

    parts[0].raft.shutdown().await.ok();
    assert!(
        wait_until(10_000, || matches!(
            parts[1].raft.metrics().borrow_watched().current_leader,
            Some(1) | Some(2)
        ))
        .await,
        "the survivors elect a new leader"
    );
    let new_leader = parts[1]
        .raft
        .metrics()
        .borrow_watched()
        .current_leader
        .and_then(|id| usize::try_from(id).ok())
        .expect("new leader");
    let leader = &parts[new_leader];
    // The new leader's tick reads the replicated continuation.
    assert_eq!(pending(&engines[new_leader]).await, keys);
    let mut total = correlated(&first) + correlated(&second);
    let mut now = 3_000;
    while let Some(key) = pending(&engines[new_leader]).await.first().copied() {
        let events = leader
            .propose(Command::ContinueFanout { key }, now)
            .await
            .expect("next chunk");
        assert!(correlated(&events) <= CAP);
        total += correlated(&events);
        now += 1;
    }
    assert_eq!(total, SUBSCRIBERS, "every subscriber got the signal once");
    let dup = leader
        .propose(Command::ContinueFanout { key: keys[0] }, now)
        .await
        .expect("duplicate proposal applies as a no-op");
    assert!(dup.is_empty(), "a finished chain never repeats: {dup:?}");
    let idx = last_log_index(leader);
    for p in [&parts[1], &parts[2]] {
        assert!(applied_at_least(p, idx).await, "survivor applies the chain");
    }
    for e in [&engines[1], &engines[2]] {
        let completed = e
            .with(|j| {
                j.engine()
                    .state()
                    .instances
                    .values()
                    .filter(|i| i.state == nanobpmn_engine_core::ProcessInstanceState::Completed)
                    .count()
            })
            .await;
        assert_eq!(completed, SUBSCRIBERS);
        assert!(pending(e).await.is_empty());
    }
    assert_byte_identical(&[&engines[1], &engines[2]], "after failover").await;
    for p in &parts[1..] {
        p.raft.shutdown().await.ok();
    }
}

/// #2578 mixed-version fence: while any member lacks
/// `fanout-bounds-v1` the leader marks nothing, so every replica applies
/// a signal broadcast unbounded (the previous release's semantics: all
/// subscribers in ONE entry, no continuation recorded). Control: the same
/// broadcast in an all-new group is chunked, proving the capability gate
/// (not the test ceiling) selects the semantics.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_version_group_keeps_unbounded_fanout() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
        inner: cluster.clone(),
        legacy: 2,
    });
    let (correlated, pending, marked) = broadcast_on_group(cluster, mixed).await;
    assert!(!marked, "a mixed-version group never marks an entry");
    assert_eq!(correlated, 8, "one unbounded entry correlates everyone");
    assert!(
        pending.iter().all(|p| *p == 0),
        "no continuation: {pending:?}"
    );

    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let (correlated, pending, marked) = broadcast_on_group(cluster, all_new).await;
    assert!(marked, "an all-new group marks the entry");
    assert_eq!(correlated, 3, "the marked entry is capped");
    assert!(pending.iter().all(|p| *p == 1), "continuation: {pending:?}");
}

/// Boots a 3-voter p0 group over `transport` with a fan-out test ceiling
/// of 3 records and 2 KiB, parks one instance on a call activity whose called instance
/// holds 8 user tasks under a signal boundary, broadcasts the signal and
/// returns: whether the committed entry was marked
/// `fanout_teardown_continuations`, whether the broadcast entry recorded
/// a forced teardown continuation (with its #3558 replay fence), and
/// each replica's `fanout_teardown_continuations_required` latch. The
/// replicas are asserted byte-identical.
async fn teardown_on_group(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> (bool, bool, Vec<bool>) {
    let mut parts = Vec::new();
    let mut engines = Vec::new();
    for id in 0u64..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| {
                j.set_fanout_cap_ceiling_for_test(3);
                j.set_fanout_byte_budget_ceiling_for_test(2 * 1024);
            })
            .await;
        let p = RaftPartition::bootstrap_member(id, 0, engine.clone(), transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
        engines.push(engine);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let mut child = ProcessBuilder::new("wide-child")
        .start_event("cs")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("ce")
        .connect("cs", "fork")
        .connect("join", "ce");
    for i in 0..8 {
        let t = format!("ct{i}");
        child = child
            .user_task(t.clone())
            .connect("fork", t.clone())
            .connect(t, "join");
    }
    let parent = ProcessBuilder::new("await-signal")
        .start_event("start")
        .call_activity("call", "wide-child")
        .end_event("end")
        .end_event("after")
        .connect("start", "call")
        .connect("call", "end")
        .signal_boundary_event("sig", "call", "all-clear")
        .connect("sig", "after")
        .build()
        .expect("valid parent");
    parts[0]
        .propose(
            Command::DeployProcess(child.build().expect("valid child")),
            1_000,
        )
        .await
        .expect("deploy child");
    parts[0]
        .propose(Command::DeployProcess(parent), 1_001)
        .await
        .expect("deploy parent");
    parts[0]
        .propose(Command::create_instance("await-signal"), 1_002)
        .await
        .expect("create");
    let events = parts[0]
        .propose(
            Command::BroadcastSignal {
                signal_name: "all-clear".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            },
            2_000,
        )
        .await
        .expect("broadcast");
    let forced = events.iter().any(|e| {
        matches!(e, Event::FanoutContinuationRecorded { continuation, .. }
            if continuation.is_forced_teardown())
    });
    let fenced = events
        .iter()
        .any(|e| matches!(e, Event::FanoutTeardownForced { .. }));
    assert_eq!(forced, fenced, "a forced record travels with its fence");
    let idx = last_log_index(&parts[0]);
    for p in &parts {
        assert!(applied_at_least(p, idx).await, "every replica applies");
    }
    let mut latched = Vec::new();
    for e in &engines {
        latched.push(
            e.with(|j| j.engine().fanout_teardown_continuations_required())
                .await,
        );
    }
    assert_byte_identical(
        &[&engines[0], &engines[1], &engines[2]],
        "after the teardown broadcast",
    )
    .await;
    let marked = cluster_capability_gate(
        &parts[0].raft,
        transport.as_ref(),
        nano_falcon_protocol::cluster_join::FEATURE_FANOUT_TEARDOWN_CONTINUATIONS,
    )
    .await;
    for p in &parts {
        p.raft.shutdown().await.ok();
    }
    (marked, forced, latched)
}

/// #3558 review: the `fanout_teardown_continuations` entry mark, driven
/// through Raft apply. While a member lacks the capability the leader
/// marks nothing and every replica tears the oversized recipient down
/// inline (no forced continuation, no latch); in an all-capable group the
/// mark reaches every replica's apply, which splits the teardown into a
/// forced continuation. Removing the apply-side setter fails the control.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn teardown_continuation_mark_reaches_raft_apply() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    // The legacy member lacks only the teardown capability, so the
    // entry is still byte-bounded and the inline path is the gate's.
    let mixed: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
        inner: cluster.clone(),
        legacy: 2,
        feature: nano_falcon_protocol::cluster_join::FEATURE_FANOUT_TEARDOWN_CONTINUATIONS,
    });
    let (marked, forced, latched) = teardown_on_group(cluster, mixed).await;
    assert!(!marked, "a mixed-version group never marks an entry");
    assert!(!forced, "inline teardown records no forced continuation");
    assert_eq!(latched, vec![false; 3]);

    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let (marked, forced, latched) = teardown_on_group(cluster, all_new).await;
    assert!(marked, "an all-new group marks the entry");
    assert!(forced, "the marked entry splits the teardown");
    assert_eq!(latched, vec![true; 3]);
}

/// Boots a 3-voter p0 group over `transport` with a fan-out test ceiling
/// of 4 records and 2 KiB, parks one instance with 40 sibling embedded
/// sub-processes (each holding a user task) under a signal boundary,
/// broadcasts the signal and returns: whether the leader's gate marks
/// `scope_teardown_stages`, whether the broadcast entry journaled the
/// #3698 `ScopeTeardownStaged` fence, and each replica's
/// `scope_teardown_stages_required` latch. The replicas are asserted
/// byte-identical.
async fn scope_stages_on_group(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> (bool, bool, Vec<bool>) {
    let mut parts = Vec::new();
    let mut engines = Vec::new();
    for id in 0u64..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| {
                j.set_fanout_cap_ceiling_for_test(4);
                j.set_fanout_byte_budget_ceiling_for_test(2 * 1024);
            })
            .await;
        let p = RaftPartition::bootstrap_member(id, 0, engine.clone(), transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
        engines.push(engine);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let mut b = ProcessBuilder::new("await-signal")
        .start_event("start")
        .end_event("end")
        .end_event("after")
        .sub_process("outer", "outer_start")
        .start_event("outer_start")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("outer_end")
        .connect("start", "outer")
        .connect("outer", "end")
        .connect("outer_start", "fork")
        .connect("join", "outer_end")
        .contained_in("outer_start", "outer")
        .contained_in("fork", "outer")
        .contained_in("join", "outer")
        .contained_in("outer_end", "outer")
        .signal_boundary_event("sig", "outer", "all-clear")
        .connect("sig", "after");
    for i in 0..40 {
        let (s, ss, se, t) = (
            format!("s{i}"),
            format!("s{i}_start"),
            format!("s{i}_end"),
            format!("s{i}_task"),
        );
        b = b
            .sub_process(s.clone(), ss.clone())
            .start_event(ss.clone())
            .user_task(t.clone())
            .end_event(se.clone())
            .connect(ss.clone(), t.clone())
            .connect(t.clone(), se.clone())
            .connect("fork", s.clone())
            .connect(s.clone(), "join")
            .contained_in(s.clone(), "outer")
            .contained_in(ss, s.clone())
            .contained_in(t, s.clone())
            .contained_in(se, s);
    }
    parts[0]
        .propose(
            Command::DeployProcess(b.build().expect("valid model")),
            1_000,
        )
        .await
        .expect("deploy");
    parts[0]
        .propose(Command::create_instance("await-signal"), 1_001)
        .await
        .expect("create");
    let events = parts[0]
        .propose(
            Command::BroadcastSignal {
                signal_name: "all-clear".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            },
            2_000,
        )
        .await
        .expect("broadcast");
    let fenced = events
        .iter()
        .any(|e| matches!(e, Event::ScopeTeardownStaged { .. }));
    let idx = last_log_index(&parts[0]);
    for p in &parts {
        assert!(applied_at_least(p, idx).await, "every replica applies");
    }
    let mut latched = Vec::new();
    for e in &engines {
        latched.push(
            e.with(|j| j.engine().scope_teardown_stages_required())
                .await,
        );
    }
    assert_byte_identical(
        &[&engines[0], &engines[1], &engines[2]],
        "after the scope teardown broadcast",
    )
    .await;
    let marked = cluster_capability_gate(
        &parts[0].raft,
        transport.as_ref(),
        nano_falcon_protocol::cluster_join::FEATURE_SCOPE_TEARDOWN_STAGES,
    )
    .await;
    for p in &parts {
        p.raft.shutdown().await.ok();
    }
    (marked, fenced, latched)
}

/// #3698 (operator ruling on #4034): the `scope_teardown_stages` entry
/// mark, driven through Raft apply in a mixed-version group. While a
/// member lacks `scope-teardown-stages-v1` the leader marks nothing and
/// every replica announces every container at once (no fence, no latch),
/// as the previous release does; in an all-capable group the mark
/// reaches every replica's apply, which stages the announcements behind
/// the replay fence. Removing the apply-side setter fails the control.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scope_teardown_stages_mark_reaches_raft_apply() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let mixed: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
        inner: cluster.clone(),
        legacy: 2,
        feature: nano_falcon_protocol::cluster_join::FEATURE_SCOPE_TEARDOWN_STAGES,
    });
    let (marked, fenced, latched) = scope_stages_on_group(cluster, mixed).await;
    assert!(!marked, "a mixed-version group never marks an entry");
    assert!(!fenced, "the legacy path journals no stage fence");
    assert_eq!(latched, vec![false; 3]);

    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let (marked, fenced, latched) = scope_stages_on_group(cluster, all_new).await;
    assert!(marked, "an all-new group marks the entry");
    assert!(fenced, "the marked entry stages the announcements");
    assert_eq!(latched, vec![true; 3]);
}

/// Boots a 3-voter p0 group over `transport` with a fan-out byte ceiling
/// of 100 KB, parks one instance at a signal catch whose output mappings
/// copy an 8 KiB variable 12 times (so they alone exceed the budget),
/// broadcasts the signal and returns: whether the leader's gate marks
/// `signal_output_staging`, whether any replicated command journaled a
/// #3611 staged-output record, and each replica's
/// `signal_output_staging_required` latch. The replicas are asserted
/// byte-identical.
async fn signal_output_staging_on_group(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
    after_broadcast: impl FnOnce(),
) -> (bool, bool, Vec<bool>) {
    use nanobpmn_engine_core::{IoMapping, Mapping, Value};
    let mut parts = Vec::new();
    let mut engines = Vec::new();
    for id in 0u64..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| j.set_fanout_byte_budget_ceiling_for_test(100_000))
            .await;
        let p = RaftPartition::bootstrap_member(id, 0, engine.clone(), transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
        engines.push(engine);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let io = IoMapping {
        inputs: Vec::new(),
        outputs: (0..12)
            .map(|i| Mapping {
                source: "=blob".into(),
                target: format!("copy{i}"),
            })
            .collect(),
    };
    let model = ProcessBuilder::new("await-signal")
        .start_event("start")
        .signal_intermediate_catch_event("await", "all-clear")
        .user_task("after_signal")
        .connect("start", "await")
        .connect("await", "after_signal")
        .with_io("await", io)
        .build()
        .expect("valid model");
    parts[0]
        .propose(Command::DeployProcess(model), 1_000)
        .await
        .expect("deploy");
    let blob = BTreeMap::from([("blob".to_string(), Value::Str("\u{1}".repeat(8 * 1024)))]);
    parts[0]
        .propose(Command::create_instance_with("await-signal", blob), 1_001)
        .await
        .expect("create");
    let staged_record = |events: &[Event]| {
        events.iter().any(|e| {
            matches!(
                e,
                Event::SignalOutputStaged { .. }
                    | Event::SignalOutputCommitted { .. }
                    | Event::SignalOutputStagingCleared { .. }
            )
        })
    };
    let mut staged = staged_record(
        &parts[0]
            .propose(
                Command::BroadcastSignal {
                    signal_name: "all-clear".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                },
                2_000,
            )
            .await
            .expect("broadcast"),
    );
    after_broadcast();
    let mut rounds = 0;
    loop {
        let pending = engines[0]
            .with(|j| j.engine().pending_fanout_keys().first().copied())
            .await;
        let Some(key) = pending else { break };
        rounds += 1;
        assert!(rounds < 100, "the chain terminates");
        let events = parts[0]
            .propose(Command::ContinueFanout { key }, 2_000 + rounds)
            .await
            .expect("continue");
        staged |= staged_record(&events);
    }
    // Delivered with its whole output, and nothing staged is left behind:
    // an orphaned staging would halt the instance for good.
    let (copies, orphaned) = engines[0]
        .with(|j| {
            let state = j.engine().state();
            let copies = state
                .instances
                .values()
                .flat_map(|i| i.variables.keys())
                .filter(|k| k.starts_with("copy"))
                .count();
            (copies, state.staged_signal_outputs.len())
        })
        .await;
    assert_eq!((copies, orphaned), (12, 0), "(copies, orphaned stagings)");
    let idx = last_log_index(&parts[0]);
    for p in &parts {
        assert!(applied_at_least(p, idx).await, "every replica applies");
    }
    let mut latched = Vec::new();
    for e in &engines {
        latched.push(
            e.with(|j| j.engine().signal_output_staging_required())
                .await,
        );
    }
    assert_byte_identical(
        &[&engines[0], &engines[1], &engines[2]],
        "after the signal output broadcast",
    )
    .await;
    let marked = cluster_capability_gate(
        &parts[0].raft,
        transport.as_ref(),
        nano_falcon_protocol::cluster_join::FEATURE_SIGNAL_OUTPUT_STAGING,
    )
    .await;
    for p in &parts {
        p.raft.shutdown().await.ok();
    }
    (marked, staged, latched)
}

/// #4052: the `signal_output_staging` entry mark, driven through Raft apply
/// in a mixed-version group. While a member lacks
/// `signal-output-staging-v1` the leader marks nothing and every replica
/// delivers the oversized recipient whole (no staged record reaches the
/// log, nothing latches), as the previous release does; in an all-capable
/// group the mark reaches every replica's apply, which stages the output.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signal_output_staging_mark_reaches_raft_apply() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let mixed: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
        inner: cluster.clone(),
        legacy: 2,
        feature: nano_falcon_protocol::cluster_join::FEATURE_SIGNAL_OUTPUT_STAGING,
    });
    let (marked, staged, latched) = signal_output_staging_on_group(cluster, mixed, || ()).await;
    assert!(!marked, "a mixed-version group never marks an entry");
    assert!(
        !staged,
        "a mixed-version cluster never receives a staged record"
    );
    assert_eq!(latched, vec![false; 3]);

    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let (marked, staged, latched) = signal_output_staging_on_group(cluster, all_new, || ()).await;
    assert!(marked, "an all-new group marks the entry");
    assert!(staged, "the marked entry stages the output");
    assert_eq!(latched, vec![true; 3]);
}

/// A member the leader cannot reach between two chunks of a staged output
/// closes the live capability gates. The staging has latched, so the remaining
/// chunks stay byte-bounded and commit it; an unbounded chunk would deliver the
/// recipient whole and orphan its staging, which halts the instance for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_signal_output_commits_while_the_live_gate_is_closed() {
    let cluster = crate::raft_net::LocalCluster::default();
    let closed = Arc::new(AtomicBool::new(false));
    let transport: Arc<dyn RaftTransport> = Arc::new(GateCloses {
        inner: cluster.clone(),
        closed: closed.clone(),
    });
    let (marked, staged, latched) =
        signal_output_staging_on_group(cluster, transport, || closed.store(true, Ordering::SeqCst))
            .await;
    assert!(!marked, "the live gate is closed");
    assert!(staged, "the broadcast staged the output before it closed");
    assert_eq!(latched, vec![true; 3]);
}

/// A transport whose peers stop being known to support any capability once
/// `closed` is set, while RPCs keep flowing.
struct GateCloses {
    inner: crate::raft_net::LocalCluster,
    closed: Arc<AtomicBool>,
}

impl RaftTransport for GateCloses {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        self.inner.send(target, partition, req)
    }

    fn peer_supports<'a>(
        &'a self,
        _target: NodeId,
        _feature: &'static str,
    ) -> futures_util::future::BoxFuture<'a, bool> {
        let open = !self.closed.load(Ordering::SeqCst);
        Box::pin(async move { open })
    }
}

/// A transport over which one member is unreachable once `down` names it:
/// every RPC to it fails and it is not known to advertise any capability,
/// exactly what a leader sees while a voter restarts (#4222).
struct VoterDown {
    inner: crate::raft_net::LocalCluster,
    down: Arc<std::sync::Mutex<Option<NodeId>>>,
}

impl VoterDown {
    fn is_down(&self, target: NodeId) -> bool {
        *self.down.lock().unwrap_or_else(|e| e.into_inner()) == Some(target)
    }
}

impl RaftTransport for VoterDown {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        if self.is_down(target) {
            return Box::pin(async move {
                Err(crate::raft_net::TransportError(format!(
                    "node {target} unreachable"
                )))
            });
        }
        self.inner.send(target, partition, req)
    }

    fn peer_supports<'a>(
        &'a self,
        target: NodeId,
        _feature: &'static str,
    ) -> futures_util::future::BoxFuture<'a, bool> {
        let ok = !self.is_down(target);
        Box::pin(async move { ok })
    }
}

/// A declarative ad-hoc sub-process over `=tools` whose own output mapping
/// counts the propagated output collection into `toolCount` (#4222).
fn adhoc_container_outputs_model() -> nanobpmn_engine_core::ProcessDefinition {
    nanobpmn_engine_core::bpmn::parse_bpmn(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                    xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
    <bpmn:process id="p">
      <bpmn:startEvent id="s" />
      <bpmn:adHocSubProcess id="agent">
        <bpmn:extensionElements>
          <zeebe:adHoc activeElementsCollection="=tools" outputCollection="results" outputElement="=result" />
          <zeebe:ioMapping>
            <zeebe:output source="=count(results)" target="toolCount" />
          </zeebe:ioMapping>
        </bpmn:extensionElements>
        <bpmn:serviceTask id="toolA">
          <bpmn:extensionElements><zeebe:taskDefinition type="tool" /></bpmn:extensionElements>
        </bpmn:serviceTask>
      </bpmn:adHocSubProcess>
      <bpmn:serviceTask id="after">
        <bpmn:extensionElements><zeebe:taskDefinition type="after" /></bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
      <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="after" />
    </bpmn:process>
  </bpmn:definitions>"#,
    )
    .expect("valid model")
    .remove(0)
}

/// Runs one ad-hoc container to completion through `leader` and returns,
/// per member in `live`, the root `toolCount` the container's output mapping
/// wrote (`None`: the mapping was dropped) and the partition's latch.
async fn adhoc_container_completion(
    leader: &RaftPartition,
    live: &[&RaftPartition],
    now: u64,
) -> Vec<(Option<nanobpmn_engine_core::Value>, bool)> {
    use nanobpmn_engine_core::Value;
    leader
        .propose(Command::DeployProcess(adhoc_container_outputs_model()), now)
        .await
        .expect("deploy");
    let vars = BTreeMap::from([(
        "tools".to_string(),
        Value::List(vec![Value::Str("toolA".into())]),
    )]);
    leader
        .propose(Command::create_instance_with("p", vars), now + 1)
        .await
        .expect("create");
    // Replicated activation, so every replica holds the activated job the
    // completion below refers to.
    leader
        .propose(
            Command::activate_jobs("tool", "w", 8, 60_000, now + 2),
            now + 2,
        )
        .await
        .expect("activate");
    let jobs = leader
        .sm_engine()
        .with(|j| {
            j.engine()
                .state()
                .jobs
                .values()
                .map(|job| job.key)
                .collect::<Vec<_>>()
        })
        .await;
    assert_eq!(jobs.len(), 1, "the tool job");
    let item = leader
        .propose_result(
            Command::complete_job_with(
                jobs[0],
                BTreeMap::from([("result".to_string(), Value::Str("toolA".into()))]),
            ),
            now + 3,
        )
        .await
        .expect("complete");
    assert!(item.error.is_none(), "{:?}", item.error);
    let idx = last_log_index(leader);
    let mut seen = Vec::new();
    for p in live {
        assert!(applied_at_least(p, idx).await, "every live replica applies");
        seen.push(
            p.sm_engine()
                .with(|j| {
                    let e = j.engine();
                    let count = e
                        .state()
                        .instances
                        .values()
                        .find_map(|i| i.variables.get("toolCount").cloned());
                    (count, e.adhoc_container_outputs_latched())
                })
                .await,
        );
    }
    seen
}

/// #4222 (operator ruling on https://github.com/nanobpm/nano-bpm/pull/4226):
/// activation of the ad-hoc container output mappings is a replicated
/// one-way latch. An idle entry records it on every replica as soon as the
/// gate is first open (no ad-hoc completion needed); then the leader dies,
/// so the NEW leader sees a voter unreachable and its gate is closed — and
/// an ad-hoc completion still applies its output mappings on every live
/// replica. Without the latch, the closed gate leaves the entry unmarked
/// and the completion silently drops the mapped outputs (the
/// `ai_agent_connector_survives_a_non_leader_restart_mid_loop` data loss).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adhoc_container_outputs_survive_a_voter_down_and_a_leader_change() {
    use nano_falcon_protocol::cluster_join::FEATURE_ADHOC_CONTAINER_OUTPUTS as ACO;
    use nanobpmn_engine_core::Value;

    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let down = Arc::new(std::sync::Mutex::new(None));
    let transport: Arc<dyn RaftTransport> = Arc::new(VoterDown {
        inner: cluster.clone(),
        down: down.clone(),
    });
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    assert!(parts[0].capability_gate_open(ACO).await, "all capable");
    // The idle activation entry the server tick proposes.
    parts[0]
        .propose(Command::TriggerTimers { now: 1_000 }, 1_000)
        .await
        .expect("activation entry");
    wait_all_applied(&parts).await;
    for p in &parts {
        assert!(
            p.sm_engine()
                .with(|j| j.engine().adhoc_container_outputs_latched())
                .await,
            "activated on every replica without an ad-hoc completion"
        );
    }
    // The leader goes away: a voter is unavailable and leadership changes.
    *down.lock().unwrap_or_else(|e| e.into_inner()) = Some(0);
    parts[0].raft.shutdown().await.ok();
    let new_leader = |p: &RaftPartition| {
        matches!(
            p.raft.metrics().borrow_watched().current_leader,
            Some(1) | Some(2)
        )
    };
    assert!(wait_until(10_000, || new_leader(&parts[1]) && new_leader(&parts[2])).await);
    let leader_id = parts[1]
        .raft
        .metrics()
        .borrow_watched()
        .current_leader
        .expect("leader");
    let leader = &parts[leader_id as usize];
    assert!(
        wait_until(5_000, || leader.raft.metrics().borrow_watched().state
            == openraft::ServerState::Leader)
        .await
    );
    assert!(
        !leader.capability_gate_open(ACO).await,
        "precondition: with a voter down the new leader's gate is closed"
    );
    let seen = adhoc_container_completion(leader, &[&parts[1], &parts[2]], 2_000).await;
    assert_eq!(
        seen,
        vec![(Some(Value::Int(1)), true); 2],
        "every live replica applies the container's output mappings"
    );
    for p in &parts[1..] {
        p.raft.shutdown().await.ok();
    }
}

/// #4222 (iv): in a mixed-version group the gate never opens, so no entry
/// is marked, no replica records the latch and an ad-hoc completion stays
/// the previous release's (the output mappings are not applied), so a
/// v0.28.0 replica never receives an entry it cannot read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mixed_version_group_never_activates_adhoc_container_outputs() {
    use nano_falcon_protocol::cluster_join::FEATURE_ADHOC_CONTAINER_OUTPUTS as ACO;

    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
        inner: cluster.clone(),
        legacy: 2,
        feature: ACO,
    });
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    assert!(!parts[0].capability_gate_open(ACO).await);
    parts[0]
        .propose(Command::TriggerTimers { now: 1_000 }, 1_000)
        .await
        .expect("idle entry");
    let seen =
        adhoc_container_completion(&parts[0], &[&parts[0], &parts[1], &parts[2]], 2_000).await;
    assert_eq!(seen, vec![(None, false); 3], "unactivated on every replica");
    for p in parts {
        p.raft.shutdown().await.ok();
    }
}

/// Boots a 3-voter p0 group over `transport` with an exporter per replica,
/// and waits for node 0 to lead.
async fn latch_group(
    cluster: &crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> (
    Vec<RaftPartition>,
    Vec<std::sync::mpsc::Receiver<nano_server_storage::journal::ExportBatch>>,
) {
    let mut parts = Vec::new();
    let mut exports = Vec::new();
    for id in 0u64..3 {
        let mut journal = Journal::in_memory_partition(0);
        let (tx, rx) = std::sync::mpsc::channel();
        journal.set_exporter(tx, Arc::new(std::sync::atomic::AtomicU64::new(0)));
        exports.push(rx);
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(journal, 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    (parts, exports)
}

/// How many `CallerAttributed` records `rx` exported up to and including
/// the next `ProcessDeployed`.
fn attributed_until_deploy(
    rx: &std::sync::mpsc::Receiver<nano_server_storage::journal::ExportBatch>,
) -> usize {
    let mut exported = Vec::new();
    while let Ok(batch) = rx.recv_timeout(std::time::Duration::from_secs(3)) {
        exported.extend(batch.events.iter().cloned());
        if exported
            .iter()
            .any(|e| matches!(e, Event::ProcessDeployed { .. }))
        {
            break;
        }
    }
    assert!(
        exported
            .iter()
            .any(|e| matches!(e, Event::ProcessDeployed { .. })),
        "the replica exports the deploy: {exported:?}"
    );
    exported
        .iter()
        .filter(|e| matches!(e, Event::CallerAttributed { .. }))
        .count()
}

/// #4237 (operator ruling on https://github.com/nanobpm/nano-bpm/pull/4256):
/// every one of the 11 audited capability gates is activated through the
/// generic one-way latch. Table-driven over `LATCHABLE_FEATURES`: an idle
/// entry activates each on every replica; then the leader dies, so the NEW
/// leader sees a voter unreachable and each LIVE gate is closed, yet every
/// gate stays open (the latch, read from applied state the new leader holds
/// without ever having seen the down peer). End to end for a stripping
/// gate: a caller-scoped deploy after the leader change still journals its
/// `CallerAttributed` record on every live replica instead of being
/// stripped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_latchable_gate_survives_a_voter_down_and_a_leader_change() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let down = Arc::new(std::sync::Mutex::new(None));
    let transport: Arc<dyn RaftTransport> = Arc::new(VoterDown {
        inner: cluster.clone(),
        down: down.clone(),
    });
    let (parts, exports) = latch_group(&cluster, transport).await;
    assert!(
        parts[0].capability_activation_pending().await,
        "every gate is open and nothing is latched yet"
    );
    // The idle activation entry the server tick proposes.
    parts[0]
        .propose(Command::TriggerTimers { now: 1_000 }, 1_000)
        .await
        .expect("activation entry");
    wait_all_applied(&parts).await;
    for (id, p) in parts.iter().enumerate() {
        for feature in LATCHABLE_FEATURES {
            assert!(
                p.sm_engine()
                    .with(move |j| j.capability_activated(feature))
                    .await,
                "node {id}: {feature} activated on every replica"
            );
        }
    }
    assert!(
        !parts[0].capability_activation_pending().await,
        "nothing left to activate: the idle tick stops proposing"
    );
    // The leader goes away: a voter is unavailable and leadership changes.
    *down.lock().unwrap_or_else(|e| e.into_inner()) = Some(0);
    parts[0].raft.shutdown().await.ok();
    let new_leader = |p: &RaftPartition| {
        matches!(
            p.raft.metrics().borrow_watched().current_leader,
            Some(1) | Some(2)
        )
    };
    assert!(wait_until(10_000, || new_leader(&parts[1]) && new_leader(&parts[2])).await);
    let leader_id = parts[1]
        .raft
        .metrics()
        .borrow_watched()
        .current_leader
        .expect("leader");
    let leader = &parts[leader_id as usize];
    assert!(
        wait_until(5_000, || leader.raft.metrics().borrow_watched().state
            == openraft::ServerState::Leader)
        .await
    );
    for feature in LATCHABLE_FEATURES {
        assert!(
            !leader.live_latchable_gate_open(feature).await,
            "precondition: with a voter down {feature}'s live gate is closed"
        );
        assert!(
            leader.latchable_gate_open(feature).await,
            "{feature} stays on after a voter down and a leader change"
        );
    }
    crate::caller::scope(
        Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice")),
        leader.propose(deploy_command(), 2_000),
    )
    .await
    .expect("deploy");
    let idx = last_log_index(leader);
    for p in &parts[1..] {
        assert!(applied_at_least(p, idx).await, "every live replica applies");
    }
    for rx in &exports[1..] {
        assert_eq!(
            attributed_until_deploy(rx),
            1,
            "the caller is not stripped with a voter down"
        );
    }
    for p in &parts[1..] {
        p.raft.shutdown().await.ok();
    }
}

/// #4237: in a mixed-version group (one member without
/// `capability-activation-latch-v1`, every per-feature capability
/// advertised) nothing is latched, so an older member never receives an
/// activating entry; the per-entry gates keep today's behaviour.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mixed_version_group_never_latches_a_capability() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
        inner: cluster.clone(),
        legacy: 2,
        feature: FEATURE_CAPABILITY_ACTIVATION_LATCH,
    });
    let (parts, _exports) = latch_group(&cluster, transport).await;
    assert!(!parts[0].capability_activation_pending().await);
    parts[0]
        .propose(Command::TriggerTimers { now: 1_000 }, 1_000)
        .await
        .expect("idle entry");
    wait_all_applied(&parts).await;
    for p in &parts {
        let activated = p
            .sm_engine()
            .with(|j| j.engine().activated_capabilities().len())
            .await;
        assert_eq!(activated, 0, "unlatched on every replica");
    }
    for feature in LATCHABLE_FEATURES {
        assert!(
            parts[0].latchable_gate_open(feature).await,
            "{feature}: the live per-entry gate still decides"
        );
    }
    for p in parts {
        p.raft.shutdown().await.ok();
    }
}

/// Activates the idle ad-hoc tool `sub` of a running container by a
/// modification, through the log, and returns per replica whether the tool
/// joined the container and all the events its journal exported.
async fn adhoc_tool_activated_by_modification(
    parts: &[RaftPartition],
    exports: &[std::sync::mpsc::Receiver<nano_server_storage::journal::ExportBatch>],
) -> Vec<(bool, Vec<Event>)> {
    let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
      <bpmn:process id="p"><bpmn:startEvent id="s" />
      <bpmn:adHocSubProcess id="host">
        <bpmn:extensionElements><zeebe:adHoc activeElementsCollection="=[&#34;B&#34;]" /></bpmn:extensionElements>
        <bpmn:serviceTask id="B"><bpmn:extensionElements><zeebe:taskDefinition type="B" /></bpmn:extensionElements></bpmn:serviceTask>
        <bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />
          <bpmn:serviceTask id="A"><bpmn:extensionElements><zeebe:taskDefinition type="A" /></bpmn:extensionElements></bpmn:serviceTask>
          <bpmn:sequenceFlow id="sf" sourceRef="ss" targetRef="A" />
        </bpmn:subProcess>
      </bpmn:adHocSubProcess>
      <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="host" />
      </bpmn:process></bpmn:definitions>"#;
    let def = nanobpmn_engine_core::bpmn::parse_bpmn(xml)
        .expect("parse")
        .remove(0);
    let leader = &parts[0];
    leader
        .propose(Command::DeployProcess(def), 2_000)
        .await
        .expect("deploy");
    leader
        .propose(Command::create_instance("p"), 2_001)
        .await
        .expect("create");
    let instance_key = leader
        .sm_engine()
        .with(|j| j.engine().state().instances.keys().next().copied())
        .await
        .expect("the instance runs");
    let item = leader
        .propose_result(
            Command::modify_instance(
                instance_key,
                vec![nanobpmn_engine_core::ActivateElementInstruction {
                    element_id: "sub".into(),
                    ..Default::default()
                }],
                Vec::new(),
            ),
            2_002,
        )
        .await
        .expect("modify");
    assert!(item.error.is_none(), "{:?}", item.error);
    let idx = last_log_index(leader);
    let mut seen = Vec::new();
    for (p, rx) in parts.iter().zip(exports) {
        assert!(applied_at_least(p, idx).await, "every replica applies");
        let members = p
            .sm_engine()
            .with(move |j| {
                j.engine().state().instances[&instance_key]
                    .adhoc_instances
                    .values()
                    .map(|a| a.active.len())
                    .sum::<usize>()
            })
            .await;
        let events = rx.try_iter().flat_map(|b| b.events.to_vec()).collect();
        seen.push((members == 2, events));
    }
    seen
}

/// #4801: a modification that activates an ad-hoc tool registers it with its
/// container on every replica once the partition activated the capability, and
/// on none while one member lacks it. The replicas journal the same events
/// either way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_modification_registers_an_adhoc_tool_only_once_every_member_can() {
    use nano_falcon_protocol::cluster_join::FEATURE_ADHOC_TERMINATED_TOOL_RELEASE;

    use crate::raft_net::LocalCluster;
    for mixed in [false, true] {
        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = if mixed {
            Arc::new(LacksFeature {
                inner: cluster.clone(),
                legacy: 2,
                feature: FEATURE_ADHOC_TERMINATED_TOOL_RELEASE,
            })
        } else {
            Arc::new(cluster.clone())
        };
        let (parts, exports) = latch_group(&cluster, transport).await;
        parts[0]
            .propose(Command::TriggerTimers { now: 1_000 }, 1_000)
            .await
            .expect("activation entry");
        let seen = adhoc_tool_activated_by_modification(&parts, &exports).await;
        for (id, (registered, events)) in seen.iter().enumerate() {
            assert_eq!(*registered, !mixed, "node {id}, mixed: {mixed}");
            assert!(!events.is_empty(), "node {id} exports its journal");
            assert_eq!(events, &seen[0].1, "node {id} journals what node 0 does");
        }
        for p in parts {
            p.raft.shutdown().await.ok();
        }
    }
}

/// #2700 mixed-version fence: an older replica ignores the replicated
/// `caller` and journals no `CallerAttributed` record, so its entry
/// digest chain would diverge from an upgraded replica's. While any group
/// member lacks `caller-attribution-v1` the leader strips the caller, so
/// every replica journals the command unattributed; the control, an
/// all-new group, attributes the same command.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_version_group_replicates_no_caller() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
        inner: cluster.clone(),
        legacy: 2,
    });
    let attributed = attributed_deploy_on_group(cluster, mixed).await;
    assert!(
        attributed.iter().all(|n| *n == 0),
        "a mixed-version group journals no caller on any replica: {attributed:?}"
    );

    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let attributed = attributed_deploy_on_group(cluster, all_new).await;
    assert!(
        attributed.iter().all(|n| *n == 1),
        "an all-new group attributes the command on every replica: {attributed:?}"
    );
}

/// Boots a 3-voter p0 group over `transport`, proposes a deploy inside a
/// caller scope and returns, per replica, how many `CallerAttributed`
/// records its journal holds once every replica applied the entry.
async fn attributed_deploy_on_group(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> Vec<usize> {
    deploy_on_group(
        cluster,
        transport,
        deploy_command(),
        Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice")),
    )
    .await
    .iter()
    .map(|exported| {
        exported
            .iter()
            .filter(|e| matches!(e, Event::CallerAttributed { .. }))
            .count()
    })
    .collect()
}

/// Boots a 3-voter p0 group over `transport`, proposes `deploy` (inside
/// `caller`'s scope) and returns every replica's exported records once each
/// applied the entry and exported its `ProcessDeployed`.
async fn deploy_on_group(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
    deploy: Command,
    caller: Option<nanobpmn_engine_core::CallerClaims>,
) -> Vec<Vec<Event>> {
    let mut parts = Vec::new();
    let mut exports = Vec::new();
    for id in 0u64..3 {
        let mut journal = Journal::in_memory_partition(0);
        let (tx, rx) = std::sync::mpsc::channel();
        journal.set_exporter(tx, Arc::new(std::sync::atomic::AtomicU64::new(0)));
        exports.push(rx);
        let p = RaftPartition::bootstrap_member(
            id,
            0,
            DeepthiHandle::spawn(journal, 0, None),
            transport.clone(),
            None,
        )
        .await
        .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    crate::caller::scope(caller, parts[0].propose(deploy, 1_000))
        .await
        .expect("deploy");
    let idx = last_log_index(&parts[0]);
    for p in &parts {
        assert!(applied_at_least(p, idx).await, "every replica applies");
    }
    let mut per_replica = Vec::new();
    for rx in &exports {
        let mut exported = Vec::new();
        while let Ok(batch) = rx.recv_timeout(std::time::Duration::from_secs(3)) {
            exported.extend(batch.events.iter().cloned());
            if exported
                .iter()
                .any(|e| matches!(e, Event::ProcessDeployed { .. }))
            {
                break;
            }
        }
        assert!(
            exported
                .iter()
                .any(|e| matches!(e, Event::ProcessDeployed { .. })),
            "every replica exports the deploy: {exported:?}"
        );
        per_replica.push(exported);
    }
    for p in &parts {
        p.raft.shutdown().await.ok();
    }
    per_replica
}

/// #4128 mixed-version fence: a release before v0.24.0 drops the unknown
/// `flow_id` of a replicated definition, so its journal would diverge from an
/// upgraded replica's. While any member lacks the v0.24.0 capability
/// `resource-deletion-drain-v1` the leader strips the ids and every replica
/// deploys the definition without them; in an all-new group (v0.24.0 to
/// v0.27.0 included, which advertise it) every replica keeps them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_version_group_replicates_no_sequence_flow_ids() {
    use crate::raft_net::LocalCluster;
    fn deploy_with_flow_id() -> Command {
        let proc = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .flow_id("f1")
            .build()
            .expect("valid process");
        Command::DeployProcess(proc)
    }
    fn deployed_flow_ids(exported: &[Event]) -> Vec<Option<String>> {
        exported
            .iter()
            .filter_map(|e| match e {
                Event::ProcessDeployed { process, .. } => Some(process),
                _ => None,
            })
            .flat_map(|p| p.elements.values())
            .flat_map(|el| el.outgoing.iter())
            .map(|f| f.id.as_ref().map(|id| id.to_string()))
            .collect()
    }
    assert!(
        deploy_with_flow_id().strip_sequence_flow_ids(),
        "the probe deploy carries a flow id"
    );
    let cluster = LocalCluster::default();
    let mixed: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
        inner: cluster.clone(),
        legacy: 2,
        feature: super::batcher::SEQUENCE_FLOW_IDS_FEATURE,
    });
    let ids: Vec<_> = deploy_on_group(cluster, mixed, deploy_with_flow_id(), None)
        .await
        .iter()
        .map(|e| deployed_flow_ids(e))
        .collect();
    assert_eq!(
        ids,
        vec![vec![None]; 3],
        "a mixed-version group deploys no flow id on any replica"
    );

    let cluster = LocalCluster::default();
    let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let ids: Vec<_> = deploy_on_group(cluster, all_new, deploy_with_flow_id(), None)
        .await
        .iter()
        .map(|e| deployed_flow_ids(e))
        .collect();
    assert_eq!(
        ids,
        vec![vec![Some("f1".to_string())]; 3],
        "an all-new group keeps the flow id on every replica"
    );
}

/// #2700 previous-release decoder regression: a release supporting at
/// most `CLUSTER_VERSION_FANOUT_BOUNDS` ignores the unknown `caller`, so
/// an attributed entry must carry a cluster version past it, whatever
/// latch is also set — the old decoder then refuses it on local log
/// reload instead of replaying it unattributed (a diverging digest).
#[test]
fn attributed_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_FANOUT_BOUNDS;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..32 {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        entry.start_dispatch_ack = mask & 1 != 0;
        entry.stored_value_bounds = mask & 2 != 0;
        entry.start_admission_shed = mask & 4 != 0;
        if mask & 8 != 0 {
            entry.enable_stored_value_bounds_v2();
        }
        if mask & 16 != 0 {
            entry.enable_fanout_bounds();
        }
        let plain = serde_json::to_string(&entry).unwrap();
        assert!(cluster_version(&plain) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        entry.caller = Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
        let attributed = serde_json::to_string(&entry).unwrap();
        assert_eq!(
            cluster_version(&attributed),
            CLUSTER_VERSION_CALLER_ATTRIBUTION,
            "{attributed}"
        );
        assert!(
            cluster_version(&attributed) > PREVIOUS_SUPPORTED_CLUSTER_VERSION,
            "{attributed}"
        );
        assert!(
            entry.approx_bytes() >= attributed.len() as u64,
            "{attributed}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&attributed).unwrap();
        assert_eq!(back.caller, entry.caller);
        // A caller without its cluster version is refused, never guessed.
        let forged = attributed.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_CALLER_ATTRIBUTION}"#),
            "",
        );
        assert!(serde_json::from_str::<ReplicatedCommand>(&forged).is_err());
    }
}

/// #3903: the encoder and decoder build latches through the one
/// [`ClusterVersionLatches::derive`], so for every envelope latch
/// combination over commands that do and do not carry command-derived
/// latches, an encoded entry decodes to identical latches and the
/// decoder accepts the writer's own stamp.
#[test]
fn every_latch_combination_round_trips_with_identical_latches() {
    use nanobpmn_engine_core::identity::{
        IdentityCommand, IdentityRecord, authz::AuthorizationPolicy,
    };
    let policy = AuthorizationPolicy {
        authorizations_enabled: true,
        multi_tenancy_checks_enabled: true,
    };
    let commands = [
        Command::Identity {
            command: IdentityCommand::Initialize(Default::default()),
            local_users_enabled: false,
            stamp_revisions: false,
        },
        Command::Identity {
            command: IdentityCommand::Initialize(Default::default()),
            local_users_enabled: false,
            stamp_revisions: true,
        },
        Command::Identity {
            command: IdentityCommand::SetEnforcementPolicy(policy),
            local_users_enabled: false,
            stamp_revisions: false,
        },
        Command::InstallDeployment {
            events: vec![Event::IdentityChanged {
                revision: 1,
                record: IdentityRecord::Initialized,
            }],
            stage: Default::default(),
            fragment: None,
        },
    ];
    for command in commands {
        for mask in 0u16..4096 {
            let mut entry = ReplicatedCommand::new(command.clone(), 1);
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            entry.start_admission_shed = mask & 4 != 0;
            if mask & 8 != 0 {
                entry.enable_stored_value_bounds_v2();
            }
            if mask & 16 != 0 {
                entry.enable_fanout_bounds();
            }
            if mask & 32 != 0 {
                entry.caller = Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
            }
            if mask & 64 != 0 {
                entry.enable_adhoc_tool_boundaries();
            }
            if mask & 128 != 0 {
                entry.enable_fanout_byte_bounds();
            }
            if mask & 256 != 0 {
                entry.enable_adhoc_script_tools();
            }
            if mask & 512 != 0 {
                entry.enable_deployment_reused_definition();
            }
            if mask & 1024 != 0 {
                entry.enable_usage_assigned_at();
            }
            if mask & 2048 != 0 {
                entry.enable_fanout_teardown_continuations();
            }
            let latches = entry.cluster_version_latches();
            assert!(latches.accepts(latches.stamp()));
            let json = serde_json::to_string(&entry).unwrap();
            let back: ReplicatedCommand =
                serde_json::from_str(&json).unwrap_or_else(|e| panic!("mask {mask}: {e}: {json}"));
            assert_eq!(back.cluster_version_latches(), latches, "{json}");
        }
    }
}

/// #2827 / #3455 previous-release decoder regression: an entry carrying
/// the replicated authorization enforcement policy (the command itself,
/// or an install of its record) is stamped
/// `CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2` whatever latch or caller
/// is also set, so every release that does not enforce the policy per
/// command (v0.21 through v0.24.1 support at most
/// `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS`) refuses it on log reload instead
/// of applying attributed commands unchecked. This build round-trips it,
/// still reloads the entry under the stamp the previous releases wrote,
/// and refuses a stripped or otherwise forged stamp.
#[test]
fn enforcement_policy_entry_is_rejected_by_previous_release_decoder() {
    use nanobpmn_engine_core::identity::{
        IdentityCommand, IdentityRecord, authz::AuthorizationPolicy,
    };
    /// The newest cluster version v0.21 through v0.24.1 apply.
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS;
    let policy = AuthorizationPolicy {
        authorizations_enabled: true,
        multi_tenancy_checks_enabled: true,
    };
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    let stamp = |version: u32| format!(r#","cluster_version":{version}"#);
    let carriers = [
        Command::Identity {
            command: IdentityCommand::SetEnforcementPolicy(policy),
            local_users_enabled: false,
            stamp_revisions: false,
        },
        Command::InstallDeployment {
            events: vec![Event::IdentityChanged {
                revision: 0,
                record: IdentityRecord::EnforcementPolicySet(policy),
            }],
            stage: Default::default(),
            fragment: None,
        },
    ];
    for command in carriers {
        for mask in 0u16..4096 {
            let mut entry = ReplicatedCommand::new(command.clone(), 1);
            // #3597: before the transition every member reads, the entry
            // keeps the pre-#3455 stamp and decodes unfenced.
            {
                let mut unfenced = entry.clone();
                unfenced.start_dispatch_ack = mask & 1 != 0;
                let json = serde_json::to_string(&unfenced).unwrap();
                assert_eq!(
                    Some(cluster_version(&json)),
                    unfenced.cluster_version_latches().legacy_stamp(),
                    "{json}"
                );
                let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
                assert!(!back.enforcement_policy_fenced, "{json}");
            }
            // The transition (every member advertises `-v3`): stamp 17.
            entry.enable_enforcement_policy_fenced();
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            entry.start_admission_shed = mask & 4 != 0;
            if mask & 8 != 0 {
                entry.enable_stored_value_bounds_v2();
            }
            if mask & 16 != 0 {
                entry.enable_fanout_bounds();
            }
            if mask & 32 != 0 {
                entry.caller = Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
            }
            if mask & 64 != 0 {
                entry.enable_adhoc_tool_boundaries();
            }
            if mask & 128 != 0 {
                entry.enable_fanout_byte_bounds();
            }
            if mask & 256 != 0 {
                entry.enable_adhoc_script_tools();
            }
            // The fully upgraded propose batcher marks every entry
            // (#3080): stamp 13 must not override the policy stamp.
            if mask & 512 != 0 {
                entry.enable_deployment_reused_definition();
            }
            // The batcher marks these two policy carriers as well
            // (#3278, #3049): stamps 14 / 15 must not override 16.
            if mask & 1024 != 0 {
                entry.enable_usage_assigned_at();
            }
            if mask & 2048 != 0 {
                entry.enable_fanout_teardown_continuations();
            }
            let json = serde_json::to_string(&entry).unwrap();
            assert_eq!(
                cluster_version(&json),
                CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2,
                "{json}"
            );
            assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            // A node downgraded to a previous release refuses it on reload.
            assert!(
                cluster_version_error(cluster_version(&json))
                    .contains("downgrading is not supported")
            );
            let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
            assert_eq!(back.command, entry.command);
            assert!(back.enforcement_policy_fenced, "{json}");
            assert_eq!(
                back.deployment_reused_definition, entry.deployment_reused_definition,
                "{json}"
            );
            assert_eq!(back.usage_assigned_at, entry.usage_assigned_at, "{json}");
            assert_eq!(
                back.fanout_teardown_continuations, entry.fanout_teardown_continuations,
                "{json}"
            );
            let current = stamp(CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2);
            let forged = json.replace(&current, "");
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
            // The stamp a previous release wrote for this entry still
            // reloads here (a log committed before the upgrade), and no
            // other stamp does.
            let previous = entry
                .cluster_version_latches()
                .legacy_stamp()
                .expect("a policy-bearing entry has a legacy stamp");
            // A reused-definition mark (#3080) postdates v0.24.1: a
            // pre-#3455 build carrying it stamped the policy entry 13.
            if entry.fanout_teardown_continuations {
                assert_eq!(
                    previous, CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS,
                    "{json}"
                );
            } else if entry.usage_assigned_at {
                assert_eq!(previous, CLUSTER_VERSION_USAGE_ASSIGNED_AT, "{json}");
            }
            let previous_bound = if entry.fanout_teardown_continuations {
                CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS
            } else if entry.usage_assigned_at {
                CLUSTER_VERSION_USAGE_ASSIGNED_AT
            } else if entry.deployment_reused_definition {
                CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION
            } else {
                PREVIOUS_SUPPORTED_CLUSTER_VERSION
            };
            assert!(previous <= previous_bound, "{json}");
            let legacy = json.replace(&current, &stamp(previous));
            let back: ReplicatedCommand =
                serde_json::from_str(&legacy).unwrap_or_else(|e| panic!("{legacy}: {e}"));
            assert_eq!(back.command, entry.command);
            for other in 1..=SUPPORTED_CLUSTER_VERSION {
                if other == previous || other == CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2 {
                    continue;
                }
                let forged = json.replace(&current, &stamp(other));
                assert!(
                    serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                    "{forged}"
                );
            }
        }
    }
    // Identity content without the policy keeps its previous stamp.
    let plain = ReplicatedCommand::new(
        Command::Identity {
            command: IdentityCommand::Initialize(Default::default()),
            local_users_enabled: false,
            stamp_revisions: false,
        },
        1,
    );
    let json = serde_json::to_string(&plain).unwrap();
    assert!(
        cluster_version(&json) <= CLUSTER_VERSION_CALLER_ATTRIBUTION,
        "{json}"
    );
    // An entry without the policy cannot borrow the policy stamp.
    let forged = json.replacen(
        '{',
        &format!(r#"{{"cluster_version":{CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2},"#),
        1,
    );
    assert!(
        serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
        "{forged}"
    );
}

/// #3455: policy-bearing entries exactly as v0.24.1 stamped them still
/// reload. The legacy stamps are fixed literals (7, 11, 12), not derived
/// from the decoder's own precedence helper, so a precedence change that
/// would strand an existing log fails here.
#[test]
fn v0_24_1_policy_entry_stamps_still_reload() {
    use nanobpmn_engine_core::identity::{
        IdentityCommand, IdentityRecord, authz::AuthorizationPolicy,
    };
    let policy = AuthorizationPolicy {
        authorizations_enabled: true,
        multi_tenancy_checks_enabled: true,
    };
    let identity = |stamp_revisions| Command::Identity {
        command: IdentityCommand::SetEnforcementPolicy(policy),
        local_users_enabled: false,
        stamp_revisions,
    };
    let install = |revision| Command::InstallDeployment {
        events: vec![Event::IdentityChanged {
            revision,
            record: IdentityRecord::EnforcementPolicySet(policy),
        }],
        stage: Default::default(),
        fragment: None,
    };
    let current = r#""cluster_version":17"#;
    // (command, script-tools mark, the literal stamp v0.24.1 wrote)
    let fixtures: [(Command, bool, &str); 6] = [
        (identity(false), false, r#""cluster_version":7"#),
        (install(0), false, r#""cluster_version":7"#),
        (identity(true), false, r#""cluster_version":11"#),
        (install(3), false, r#""cluster_version":11"#),
        (identity(false), true, r#""cluster_version":12"#),
        (install(0), true, r#""cluster_version":12"#),
    ];
    for (command, script_tools, legacy) in fixtures {
        let mut entry = ReplicatedCommand::new(command.clone(), 1);
        // #3597: and this build, before the transition, writes exactly
        // the stamp v0.24.1 wrote.
        {
            let mut unfenced = entry.clone();
            if script_tools {
                unfenced.enable_adhoc_script_tools();
            }
            let json = serde_json::to_string(&unfenced).unwrap();
            assert!(json.contains(legacy), "{json}");
        }
        entry.enable_enforcement_policy_fenced();
        if script_tools {
            entry.enable_adhoc_script_tools();
        }
        let json = serde_json::to_string(&entry).unwrap();
        assert!(json.contains(current), "{json}");
        let old = json.replace(current, legacy);
        let back: ReplicatedCommand =
            serde_json::from_str(&old).unwrap_or_else(|e| panic!("{old}: {e}"));
        assert_eq!(back.command, command, "{old}");
    }
}

/// #3455: an install carrying both a receive-task definition and the
/// enforcement policy is stamped 14, and still reloads under the stamp a
/// previous release wrote for it (9, the receive-task latch, when no
/// higher-priority legacy flag is set). Any other stamp is refused.
#[test]
fn receive_task_and_policy_install_stamps_14_and_reloads_legacy_9() {
    use nanobpmn_engine_core::identity::{IdentityRecord, authz::AuthorizationPolicy};
    let process = nanobpmn_engine_core::bpmn::parse_bpmn(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:message id="M" name="go"><bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements></bpmn:message>
        <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:receiveTask id="r" messageRef="M" />
        <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="r" /></bpmn:process></bpmn:definitions>"#,
    )
    .unwrap()
    .remove(0);
    let policy = AuthorizationPolicy {
        authorizations_enabled: true,
        multi_tenancy_checks_enabled: true,
    };
    let command = Command::InstallDeployment {
        events: vec![
            Event::ProcessDeployed {
                deployment_key: 1,
                process_definition_key: 2,
                version: 1,
                process,
            },
            Event::IdentityChanged {
                revision: 0,
                record: IdentityRecord::EnforcementPolicySet(policy),
            },
        ],
        stage: Default::default(),
        fragment: None,
    };
    assert!(command.carries_receive_task());
    assert!(command.carries_enforcement_policy());
    let mut entry = ReplicatedCommand::new(command.clone(), 1);
    assert_eq!(
        entry.cluster_version_latches().stamp(),
        CLUSTER_VERSION_RECEIVE_TASK,
        "#3597: unfenced, the stamp a previous release wrote"
    );
    entry.enable_enforcement_policy_fenced();
    let latches = entry.cluster_version_latches();
    assert_eq!(latches.stamp(), CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2);
    assert_eq!(latches.legacy_stamp(), Some(CLUSTER_VERSION_RECEIVE_TASK));
    let json = serde_json::to_string(&entry).unwrap();
    let current = r#""cluster_version":17"#;
    assert!(json.contains(current), "{json}");
    for other in 1..=SUPPORTED_CLUSTER_VERSION {
        let forged = json.replace(current, &format!(r#""cluster_version":{other}"#));
        let decoded = serde_json::from_str::<ReplicatedCommand>(&forged);
        if other == 9 || other == 17 {
            let back = decoded.unwrap_or_else(|e| panic!("{forged}: {e}"));
            assert_eq!(back.command, command, "{forged}");
        } else {
            assert!(decoded.is_err(), "{forged}");
        }
    }
}

/// Boots a 3-voter p0 group over `transport` with a fan-out test ceiling
/// of 3, broadcasts a signal to 8 waiting instances and returns the
/// correlations the broadcast entry produced, each replica's pending
/// continuation count, and whether the committed entry was marked.
async fn broadcast_on_group(
    cluster: crate::raft_net::LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> (usize, Vec<usize>, bool) {
    let mut parts = Vec::new();
    let mut engines = Vec::new();
    for id in 0u64..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine.with(|j| j.set_fanout_cap_ceiling_for_test(3)).await;
        let p = RaftPartition::bootstrap_member(id, 0, engine.clone(), transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
        engines.push(engine);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let process = ProcessBuilder::new("await-signal")
        .start_event("s")
        .signal_intermediate_catch_event("await", "all-clear")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid process");
    parts[0]
        .propose(Command::DeployProcess(process), 1_000)
        .await
        .expect("deploy");
    for n in 0..8u64 {
        parts[0]
            .propose(Command::create_instance("await-signal"), 1_001 + n)
            .await
            .expect("create");
    }
    let events = parts[0]
        .propose(
            Command::BroadcastSignal {
                signal_name: "all-clear".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            },
            2_000,
        )
        .await
        .expect("broadcast");
    let correlated = events
        .iter()
        .filter(|e| matches!(e, Event::SignalCorrelated { .. }))
        .count();
    let idx = last_log_index(&parts[0]);
    for p in &parts {
        assert!(applied_at_least(p, idx).await, "every replica applies");
    }
    let mut pending = Vec::new();
    for e in &engines {
        pending.push(e.with(|j| j.engine().pending_fanout_keys().len()).await);
    }
    let marked = cluster_capability_gate(
        &parts[0].raft,
        transport.as_ref(),
        nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BOUNDS,
    )
    .await;
    for p in &parts {
        p.raft.shutdown().await.ok();
    }
    (correlated, pending, marked)
}

/// #2578 previous-release decoder regression: a release supporting at
/// most `CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2` ignores the unknown
/// `fanout_bounds` flag, so a marked entry must carry a cluster version
/// past it, whatever other latch is set — the old decoder then refuses
/// it on local log reload instead of replaying it unbounded.
#[test]
fn fanout_marked_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..16 {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        entry.start_dispatch_ack = mask & 1 != 0;
        entry.stored_value_bounds = mask & 2 != 0;
        entry.start_admission_shed = mask & 4 != 0;
        if mask & 8 != 0 {
            entry.enable_stored_value_bounds_v2();
        }
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        entry.enable_fanout_bounds();
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(
            cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION,
            "{marked}"
        );
        assert!(entry.approx_bytes() >= marked.len() as u64, "{marked}");
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert!(back.fanout_bounds);
    }
}

/// #3278 (#3357 review): an entry marked `usage_assigned_at` round-trips,
/// accounts for its bytes, and carries a cluster version the previous
/// release (supporting at most `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS`)
/// refuses on log reload, whatever other latches are set; unmarked, it
/// keeps the previous release's shape.
#[test]
fn usage_assigned_at_marked_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..8 {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        if mask & 1 != 0 {
            entry.enable_adhoc_script_tools();
        }
        if mask & 2 != 0 {
            entry.enable_fanout_byte_bounds();
        }
        if mask & 4 != 0 {
            entry.enable_deployment_reused_definition();
        }
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(!unmarked.contains("usage_assigned_at"), "{unmarked}");
        assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        entry.enable_usage_assigned_at();
        let marked = serde_json::to_string(&entry).unwrap();
        assert_eq!(cluster_version(&marked), CLUSTER_VERSION_USAGE_ASSIGNED_AT);
        assert!(entry.approx_bytes() >= marked.len() as u64, "{marked}");
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert!(back.usage_assigned_at);
    }
}

/// A container whose tool has a compensation boundary but which holds no
/// compensation throw (#4730): before the stamp and the definition's fence, a
/// previous release decoded it and dropped the compensation.
fn adhoc_process(compensating: bool) -> nanobpmn_engine_core::ProcessDefinition {
    let compensation = if compensating {
        r#"<bpmn:boundaryEvent id="c" attachedToRef="t"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
        <bpmn:serviceTask id="undo" isForCompensation="true"><bpmn:extensionElements><zeebe:taskDefinition type="undo" /></bpmn:extensionElements></bpmn:serviceTask>
        <bpmn:association id="a" sourceRef="c" targetRef="undo" />"#
    } else {
        ""
    };
    nanobpmn_engine_core::bpmn::parse_bpmn(&format!(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:adHocSubProcess id="host">
        <bpmn:serviceTask id="t"><bpmn:extensionElements><zeebe:taskDefinition type="t" /></bpmn:extensionElements></bpmn:serviceTask>
        {compensation}</bpmn:adHocSubProcess>
        <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="host" /></bpmn:process></bpmn:definitions>"#
    ))
    .unwrap()
    .remove(0)
}

fn deployed(process: nanobpmn_engine_core::ProcessDefinition) -> Event {
    Event::ProcessDeployed {
        deployment_key: 1,
        process_definition_key: 2,
        version: 1,
        process,
    }
}

/// Every command that carries `process`: a deploy, and an install of its
/// record, whole and as fragments.
fn commands_carrying(process: nanobpmn_engine_core::ProcessDefinition) -> Vec<Command> {
    let record = deployed(process.clone());
    let mut commands = vec![
        Command::DeployProcess(process.clone()),
        Command::DeployResources(vec![process]),
        Command::InstallDeployment {
            events: vec![record.clone()],
            stage: Default::default(),
            fragment: None,
        },
    ];
    let fragments = install_fragments(&record, 700).expect("the record fits in fragments");
    assert!(fragments.len() > 1);
    commands.extend(
        fragments
            .into_iter()
            .map(|fragment| Command::InstallDeployment {
                events: Vec::new(),
                stage: nanobpmn_engine_core::InstallStage::Continue { unit: 1, seq: 1 },
                fragment: Some(fragment),
            }),
    );
    commands
}

/// A nested ad-hoc container with an embedded sub-process tool (#4729), whose
/// body carries a compensation boundary when `compensating`.
fn nested_adhoc_process(compensating: bool) -> nanobpmn_engine_core::ProcessDefinition {
    let compensation = if compensating {
        r#"<bpmn:boundaryEvent id="c" attachedToRef="t"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
        <bpmn:serviceTask id="undo" isForCompensation="true"><bpmn:extensionElements><zeebe:taskDefinition type="undo" /></bpmn:extensionElements></bpmn:serviceTask>
        <bpmn:association id="a" sourceRef="c" targetRef="undo" />"#
    } else {
        ""
    };
    nanobpmn_engine_core::bpmn::parse_bpmn(&format!(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:adHocSubProcess id="host"><bpmn:adHocSubProcess id="in1">
        <bpmn:subProcess id="sub"><bpmn:startEvent id="ss" />
        <bpmn:serviceTask id="t"><bpmn:extensionElements><zeebe:taskDefinition type="t" /></bpmn:extensionElements></bpmn:serviceTask>
        {compensation}<bpmn:sequenceFlow id="sf" sourceRef="ss" targetRef="t" /></bpmn:subProcess>
        </bpmn:adHocSubProcess></bpmn:adHocSubProcess>
        <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="host" /></bpmn:process></bpmn:definitions>"#
    ))
    .unwrap()
    .remove(0)
}

/// An ad-hoc container whose tool declares a job priority (#4663).
fn prioritised_adhoc_process() -> nanobpmn_engine_core::ProcessDefinition {
    nanobpmn_engine_core::bpmn::parse_bpmn(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:adHocSubProcess id="host">
        <bpmn:serviceTask id="t"><bpmn:extensionElements><zeebe:taskDefinition type="t" /><zeebe:jobPriorityDefinition priority="7" /></bpmn:extensionElements></bpmn:serviceTask>
        </bpmn:adHocSubProcess>
        <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="host" /></bpmn:process></bpmn:definitions>"#,
    )
    .unwrap()
    .remove(0)
}

/// An ad-hoc container with an event sub-process directly inside it (#4717).
fn adhoc_event_subprocess_process() -> nanobpmn_engine_core::ProcessDefinition {
    nanobpmn_engine_core::bpmn::parse_bpmn(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:signal id="Sig" name="sig" />
        <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:adHocSubProcess id="host">
        <bpmn:serviceTask id="t"><bpmn:extensionElements><zeebe:taskDefinition type="t" /></bpmn:extensionElements></bpmn:serviceTask>
        <bpmn:subProcess id="esp" triggeredByEvent="true">
        <bpmn:startEvent id="es" isInterrupting="false"><bpmn:signalEventDefinition signalRef="Sig" /></bpmn:startEvent>
        <bpmn:endEvent id="ee" /><bpmn:sequenceFlow id="ef" sourceRef="es" targetRef="ee" /></bpmn:subProcess>
        </bpmn:adHocSubProcess>
        <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="host" /></bpmn:process></bpmn:definitions>"#,
    )
    .unwrap()
    .remove(0)
}

/// An ad-hoc container with an `end` listener, nested in another one (#4862).
fn nested_adhoc_end_listener_process() -> nanobpmn_engine_core::ProcessDefinition {
    nanobpmn_engine_core::bpmn::parse_bpmn(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:adHocSubProcess id="host">
        <bpmn:adHocSubProcess id="in"><bpmn:extensionElements><zeebe:executionListeners>
        <zeebe:executionListener eventType="end" type="audit" /></zeebe:executionListeners></bpmn:extensionElements>
        <bpmn:serviceTask id="t"><bpmn:extensionElements><zeebe:taskDefinition type="t" /></bpmn:extensionElements></bpmn:serviceTask></bpmn:adHocSubProcess>
        </bpmn:adHocSubProcess>
        <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="host" /></bpmn:process></bpmn:definitions>"#,
    )
    .unwrap()
    .remove(0)
}

/// #4663: an entry carrying an ad-hoc tool's job priority is stamped from its
/// first build, so an unstamped one is refused, unlike the #4730 shapes.
#[test]
fn a_prioritised_adhoc_tool_is_stamped_and_never_accepted_unstamped() {
    let stamp = format!(r#","cluster_version":{CLUSTER_VERSION_JOB_PRIORITY}"#);
    assert_eq!(stamp.len() as u64, MODEL_SHAPE_CLUSTER_VERSION_FIELD_BYTES);
    for command in commands_carrying(prioritised_adhoc_process()) {
        let json = serde_json::to_string(&ReplicatedCommand::new(command.clone(), 1)).unwrap();
        assert_eq!(json.matches(&stamp).count(), 1, "{json}");
        let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
        assert_eq!(back.command, command);
        assert!(serde_json::from_str::<ReplicatedCommand>(&json.replace(&stamp, "")).is_err());
    }
}

/// #4717, #4862: an entry carrying an event sub-process inside an ad-hoc
/// container, or a nested container with `end` listeners, is stamped with its
/// own version, whole and as fragments, and only that stamp is accepted: these
/// shapes were stamped from their first build, so there is no unstamped legacy
/// form.
#[test]
fn adhoc_event_subprocess_entries_are_stamped_and_accept_no_other_stamp() {
    assert_only_stamp_accepted(
        adhoc_event_subprocess_process(),
        CLUSTER_VERSION_ADHOC_EVENT_SUBPROCESS,
    );
}

#[test]
fn nested_adhoc_end_listener_entries_are_stamped_and_accept_no_other_stamp() {
    assert_only_stamp_accepted(
        nested_adhoc_end_listener_process(),
        CLUSTER_VERSION_NESTED_ADHOC_END_LISTENERS,
    );
}

fn assert_only_stamp_accepted(process: nanobpmn_engine_core::ProcessDefinition, version: u32) {
    let current = format!(r#","cluster_version":{version}"#);
    assert_eq!(
        current.len() as u64,
        MODEL_SHAPE_CLUSTER_VERSION_FIELD_BYTES
    );
    for command in commands_carrying(process) {
        let json = serde_json::to_string(&ReplicatedCommand::new(command.clone(), 1)).unwrap();
        assert_eq!(json.matches(&current).count(), 1, "{json}");
        let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
        assert_eq!(back.command, command);
        let forged = (1..=SUPPORTED_CLUSTER_VERSION + 1)
            .filter(|v| *v != version)
            .map(|v| json.replace(&current, &format!(r#","cluster_version":{v}"#)))
            .chain([json.replace(&current, "")]);
        for entry in forged {
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&entry).is_err(),
                "{entry}"
            );
        }
    }
}

/// #4730: every entry carrying a gated ad-hoc definition is stamped with the
/// newest version its shapes need, past v0.30.1 (which supports 23 and checks
/// the stamp before decoding), and reloads here; only the stamp a build before
/// #4730 wrote is accepted beside it. A container without such a shape stays
/// unstamped, so the previous release still reads it.
#[test]
fn gated_adhoc_entries_are_stamped_past_the_previous_release() {
    const V0_30_1_SUPPORTED_CLUSTER_VERSION: u32 = 23;
    assert_eq!(
        nested_adhoc_process(true)
            .required_model_capabilities()
            .len(),
        2,
        "the last case needs both shapes"
    );
    for (process, version) in [
        (adhoc_process(true), CLUSTER_VERSION_ADHOC_COMPENSATION),
        (
            nested_adhoc_process(false),
            CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS,
        ),
        (
            nested_adhoc_process(true),
            CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS,
        ),
    ] {
        assert!(version > V0_30_1_SUPPORTED_CLUSTER_VERSION);
        let current = format!(r#","cluster_version":{version}"#);
        assert_eq!(
            current.len() as u64,
            MODEL_SHAPE_CLUSTER_VERSION_FIELD_BYTES
        );
        for command in commands_carrying(process) {
            let entry = ReplicatedCommand::new(command.clone(), 1);
            let json = serde_json::to_string(&entry).unwrap();
            assert_eq!(json.matches(&current).count(), 1, "{json}");
            let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
            assert_eq!(back.command, command);

            // Written before #4730: no stamp.
            let unstamped = json.replace(&current, "");
            let back: ReplicatedCommand = serde_json::from_str(&unstamped).unwrap();
            assert_eq!(back.command, command);
            for other in (1..=SUPPORTED_CLUSTER_VERSION + 1).filter(|v| *v != version) {
                let forged = json.replace(&current, &format!(r#","cluster_version":{other}"#));
                assert!(
                    serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                    "{forged}"
                );
            }

            // The model shape outranks the older latches.
            let mut activating = entry.clone();
            activating.activate_capabilities = vec!["terminal-deadlines-v1".into()];
            assert_eq!(activating.cluster_version_latches().stamp(), version);
        }
    }
    for command in commands_carrying(adhoc_process(false)) {
        let json = serde_json::to_string(&ReplicatedCommand::new(command, 1)).unwrap();
        assert!(!json.contains("cluster_version"), "{json}");
    }
}

/// #4730: the chunker charges the model-shape stamp to the record, in both
/// admission measures, as an upper bound of the batch it writes.
#[test]
fn install_record_bytes_cover_the_model_shape_stamp() {
    let record = deployed(adhoc_process(true));
    let stage = nanobpmn_engine_core::InstallStage::Publish;
    let (env_exact, env_approx) = install_envelope_bytes(stage);
    let (exact, approx) = install_record_bytes(&record);
    let batch = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: vec![record],
            stage,
            fragment: None,
        },
        u64::MAX,
    );
    assert!(serialized_len(&batch) <= env_exact + exact);
    assert!(batch.approx_bytes() <= env_approx + approx);
}

/// #4730, the defect class: every model capability is stamped with a cluster
/// version of its own, no newer than this build supports, so a definition with
/// a gated shape can never enter the log in a form an older binary accepts.
#[test]
fn every_model_capability_has_its_own_cluster_version() {
    let versions: Vec<u32> = nanobpmn_engine_core::model_capability::MODEL_CAPABILITIES
        .iter()
        .map(|cap| {
            model_capability_cluster_version(cap)
                .unwrap_or_else(|| panic!("`{cap}` needs a cluster version (#4730)"))
        })
        .collect();
    for (i, v) in versions.iter().enumerate() {
        assert!(*v > CLUSTER_VERSION_BASE && *v <= SUPPORTED_CLUSTER_VERSION);
        assert!(!versions[..i].contains(v), "cluster version {v} is shared");
    }
}

/// #2578: the fan-out latch's cluster version is single-sourced. It is
/// the next version after every earlier latch (none shares it), it is
/// the newest version this build supports, and the design doc quotes
/// exactly this value, so the docs cannot drift from the wire.
#[test]
fn fanout_cluster_version_is_single_sourced() {
    let earlier = [
        CLUSTER_VERSION_BASE,
        CLUSTER_VERSION_START_DISPATCH_ACK,
        CLUSTER_VERSION_STORED_VALUE_BOUNDS,
        CLUSTER_VERSION_START_ADMISSION_SHED,
        CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2,
    ];
    let newest_earlier = earlier.iter().copied().max().unwrap();
    assert_eq!(CLUSTER_VERSION_FANOUT_BOUNDS, newest_earlier + 1);
    assert_eq!(
        CLUSTER_VERSION_CALLER_ATTRIBUTION,
        CLUSTER_VERSION_FANOUT_BOUNDS + 1
    );
    assert_eq!(
        SUPPORTED_CLUSTER_VERSION,
        CLUSTER_VERSION_NESTED_ADHOC_END_LISTENERS
    );
    assert_eq!(
        CLUSTER_VERSION_NESTED_ADHOC_END_LISTENERS,
        CLUSTER_VERSION_ADHOC_EVENT_SUBPROCESS + 1
    );
    assert_eq!(
        CLUSTER_VERSION_ADHOC_EVENT_SUBPROCESS,
        CLUSTER_VERSION_JOB_PRIORITY + 1
    );
    assert_eq!(
        CLUSTER_VERSION_JOB_PRIORITY,
        CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS + 1
    );
    assert_eq!(
        CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS,
        CLUSTER_VERSION_ADHOC_COMPENSATION + 1
    );
    assert_eq!(
        CLUSTER_VERSION_ADHOC_COMPENSATION,
        CLUSTER_VERSION_CAPABILITY_ACTIVATION + 1
    );
    assert_eq!(
        CLUSTER_VERSION_CAPABILITY_ACTIVATION,
        CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS + 1
    );
    assert_eq!(
        CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS,
        CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING + 1
    );
    assert_eq!(
        CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING,
        CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES + 1
    );
    assert_eq!(
        CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES,
        CLUSTER_VERSION_CONFIG_DISTRIBUTION + 1
    );
    assert_eq!(
        CLUSTER_VERSION_CONFIG_DISTRIBUTION,
        CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS + 1
    );
    assert_eq!(
        CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS,
        CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2 + 1
    );
    assert_eq!(
        CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2,
        CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ + 1
    );
    assert_eq!(
        CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ,
        CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS + 1
    );
    assert_eq!(
        CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS,
        CLUSTER_VERSION_USAGE_ASSIGNED_AT + 1
    );
    assert_eq!(
        CLUSTER_VERSION_USAGE_ASSIGNED_AT,
        CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION + 1
    );
    assert_eq!(
        CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION,
        CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS + 1
    );
    assert_eq!(
        CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS,
        CLUSTER_VERSION_IDENTITY_REVISION + 1
    );
    assert_eq!(
        CLUSTER_VERSION_IDENTITY_REVISION,
        CLUSTER_VERSION_FANOUT_BYTE_BOUNDS + 1
    );
    assert_eq!(
        CLUSTER_VERSION_FANOUT_BYTE_BOUNDS,
        CLUSTER_VERSION_RECEIVE_TASK + 1
    );
    assert_eq!(
        CLUSTER_VERSION_RECEIVE_TASK,
        CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES + 1
    );
    assert_eq!(
        CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES,
        CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY + 1
    );
    assert_eq!(
        CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY,
        CLUSTER_VERSION_CALLER_ATTRIBUTION + 1
    );
    assert_eq!(
        ClusterVersionLatches {
            fanout_bounds: true,
            ..Default::default()
        }
        .stamp(),
        CLUSTER_VERSION_FANOUT_BOUNDS
    );
    let doc_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../docs/command-fanout-bounding-design.md");
    let doc = std::fs::read_to_string(&doc_path).unwrap();
    let quoted = format!("`CLUSTER_VERSION_FANOUT_BOUNDS` ({CLUSTER_VERSION_FANOUT_BOUNDS})");
    assert!(
        doc.contains(&quoted),
        "{} must quote {quoted}",
        doc_path.display()
    );
}

/// #2803 previous-release decoder regression: a release supporting at
/// most `CLUSTER_VERSION_FANOUT_BYTE_BOUNDS` drops identity revisions,
/// so a stamped identity command or a revision-carrying install must be
/// stamped `CLUSTER_VERSION_IDENTITY_REVISION` (the old decoder refuses it
/// on log reload), its charge covers the stamp, and a stripped stamp is
/// refused. An unstamped command keeps its previous shape.
#[test]
fn identity_revision_entry_is_rejected_by_previous_release_decoder() {
    use nanobpmn_engine_core::identity::{IdentityCommand, IdentityRecord};
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_FANOUT_BYTE_BOUNDS;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    let identity = |stamp_revisions| Command::Identity {
        command: IdentityCommand::Initialize(Default::default()),
        local_users_enabled: false,
        stamp_revisions,
    };
    let unstamped = serde_json::to_string(&ReplicatedCommand::new(identity(false), 1)).unwrap();
    assert!(cluster_version(&unstamped) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
    let install = |revision| Command::InstallDeployment {
        events: vec![nanobpmn_engine_core::Event::IdentityChanged {
            record: IdentityRecord::Initialized,
            revision,
        }],
        stage: nanobpmn_engine_core::InstallStage::Publish,
        fragment: None,
    };
    for (plain, command) in [(identity(false), identity(true)), (install(0), install(3))] {
        assert!(!plain.carries_identity_revision());
        assert!(command.carries_identity_revision());
        let plain = ReplicatedCommand::new(plain, 1);
        let plain_json = serde_json::to_string(&plain).unwrap();
        assert!(cluster_version(&plain_json) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let bare = ReplicatedCommand::new(command.clone(), 1);
        let json = serde_json::to_string(&bare).unwrap();
        assert_eq!(
            cluster_version(&json),
            CLUSTER_VERSION_IDENTITY_REVISION,
            "{json}"
        );
        assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
        assert_eq!(back.command, command);
        let forged = json.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_IDENTITY_REVISION}"#),
            "",
        );
        assert_ne!(forged, json);
        // The charge covers the bytes the stamp adds to the entry.
        assert!(
            IDENTITY_REVISION_CLUSTER_VERSION_FIELD_BYTES >= (json.len() - forged.len()) as u64
        );
        assert!(
            bare.approx_bytes()
                >= plain.approx_bytes() + IDENTITY_REVISION_CLUSTER_VERSION_FIELD_BYTES
        );
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }
}

/// #3454 previous-release decoder regression: a release supporting at
/// most `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS` ignores the unknown
/// `synchronous_correlation` field and would authorize the entry as a
/// publication, so a synchronous correlation must be stamped
/// `CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ` (the old decoder refuses
/// it on log reload), its charge covers the stamp, and a stripped stamp
/// is refused. A publication keeps its previous shape.
#[test]
fn synchronous_correlation_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    let correlation = |synchronous_correlation| Command::CorrelateMessage {
        synchronous_correlation,
        message_name: "m".into(),
        correlation_key: "k".into(),
        variables: Default::default(),
        business_id: None,
        message_key: None,
        time_to_live: None,
        message_id: None,
        deadline: None,
    };
    let plain = ReplicatedCommand::new(correlation(false), 1);
    let plain_json = serde_json::to_string(&plain).unwrap();
    assert!(cluster_version(&plain_json) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
    let command = correlation(true);
    assert!(command.carries_synchronous_correlation());
    let bare = ReplicatedCommand::new(command.clone(), 1);
    let json = serde_json::to_string(&bare).unwrap();
    assert_eq!(
        cluster_version(&json),
        CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ,
        "{json}"
    );
    assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
    let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
    assert_eq!(back.command, command);
    let forged = json.replace(
        &format!(r#","cluster_version":{CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ}"#),
        "",
    );
    assert_ne!(forged, json);
    assert!(
        MESSAGE_CORRELATION_AUTHZ_CLUSTER_VERSION_FIELD_BYTES >= (json.len() - forged.len()) as u64
    );
    assert!(
        bare.approx_bytes()
            >= plain.approx_bytes() + MESSAGE_CORRELATION_AUTHZ_CLUSTER_VERSION_FIELD_BYTES
    );
    assert!(
        serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
        "{forged}"
    );
}

/// #3927 wire shape: the envelope bit and the id-bearing open stay
/// within the cluster version a v0.27.0 (#3923) binary supports (the bit
/// itself is kept off any peer lacking its capability by
/// `required_features_for`); absent, the bit decodes as `false`, and the
/// byte charge covers it.
#[test]
fn subscription_process_id_entries_stay_decodable_by_v0_27_0() {
    const V0_27_0_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_CONFIG_DISTRIBUTION;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    let command = Command::OpenMessageSubscription {
        subscription_key: 10,
        instance_key: 11,
        element_instance_key: 12,
        element_id: "catch".into(),
        message_name: "m".into(),
        correlation_key: "k".into(),
        kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
        delivery_key: 0,
        start_message_key: None,
        process_id: Some("p".into()),
    };
    assert!(command.carries_subscription_process_id());
    let bearing = ReplicatedCommand::new(command.clone(), 1);
    let json = serde_json::to_string(&bearing).unwrap();
    assert!(
        cluster_version(&json) <= V0_27_0_SUPPORTED_CLUSTER_VERSION,
        "{json}"
    );
    assert!(!json.contains("subscription_process_id"), "{json}");
    let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
    assert_eq!(back.command, command);
    assert!(!back.subscription_process_id);

    let mut carried = ReplicatedCommand::new(Command::create_instance("p"), 1);
    let plain_json = serde_json::to_string(&carried).unwrap();
    let plain_bytes = carried.approx_bytes();
    carried.enable_subscription_process_id();
    let json = serde_json::to_string(&carried).unwrap();
    assert!(json.contains(r#""subscription_process_id":true"#), "{json}");
    assert!(
        cluster_version(&json) <= V0_27_0_SUPPORTED_CLUSTER_VERSION,
        "{json}"
    );
    let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
    assert!(back.subscription_process_id);
    assert!(carried.approx_bytes() - plain_bytes >= (json.len() - plain_json.len()) as u64);
}

/// #3606 previous-release decoder regression: a release supporting at
/// most `CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS` drops the unknown
/// `revision` of a distributed copy (and cannot decode an
/// acknowledgement), so an entry carrying a distribution must be stamped
/// `CLUSTER_VERSION_CONFIG_DISTRIBUTION` (the old decoder refuses it on
/// log reload instead of silently applying it unordered), its charge
/// covers the stamp, and a stripped stamp is refused. Legacy shapes (an
/// unrevisioned copy, an authoritative write) keep their previous stamp,
/// so retained legacy logs still decode.
#[test]
fn config_distribution_entry_is_rejected_by_previous_release_decoder() {
    use nanobpmn_engine_core::DistributionTarget;
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    let listener = nanobpmn_engine_core::GlobalTaskListener {
        id: "l".into(),
        job_type: "j".into(),
        event_types: Vec::new(),
        retries: 1,
        after_non_global: false,
        priority: 0,
        source: Default::default(),
    };
    let create_var = |distributed, revision| Command::CreateClusterVariable {
        tenant_id: None,
        name: "v".into(),
        value: nanobpmn_engine_core::Value::Null,
        kind: Default::default(),
        metadata: Default::default(),
        distributed,
        revision,
    };
    let delete_var = |distributed, revision| Command::DeleteClusterVariable {
        tenant_id: None,
        name: "v".into(),
        distributed,
        revision,
    };
    let create_listener = |distributed, revision| Command::CreateGlobalTaskListener {
        listener: listener.clone(),
        distributed,
        revision,
    };
    let delete_listener = |distributed, revision| Command::DeleteGlobalTaskListener {
        id: "l".into(),
        distributed,
        revision,
    };
    let ack = Command::AcknowledgeDistribution {
        target: DistributionTarget::GlobalTaskListener { id: "l".into() },
        revision: 3,
    };
    let families: [&dyn Fn(bool, u64) -> Command; 4] =
        [&create_var, &delete_var, &create_listener, &delete_listener];
    let mut carrying = vec![(None, ack)];
    for family in families {
        // Legacy shapes: an unrevisioned copy and an authoritative write.
        for legacy in [family(true, 0), family(false, 0)] {
            assert!(!legacy.carries_distribution_revision());
            let json = serde_json::to_string(&ReplicatedCommand::new(legacy, 1)).unwrap();
            assert!(
                cluster_version(&json) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                "{json}"
            );
        }
        carrying.push((Some(family(true, 0)), family(true, 7)));
    }
    for (plain, command) in carrying {
        assert!(command.carries_distribution_revision());
        let bare = ReplicatedCommand::new(command.clone(), 1);
        let json = serde_json::to_string(&bare).unwrap();
        assert_eq!(
            cluster_version(&json),
            CLUSTER_VERSION_CONFIG_DISTRIBUTION,
            "{json}"
        );
        assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
        assert_eq!(back.command, command);
        let forged = json.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_CONFIG_DISTRIBUTION}"#),
            "",
        );
        assert_ne!(forged, json);
        assert!(
            CONFIG_DISTRIBUTION_CLUSTER_VERSION_FIELD_BYTES >= (json.len() - forged.len()) as u64
        );
        // The same copy without its revision is charged less the stamp.
        if let Some(plain) = plain {
            let plain = ReplicatedCommand::new(plain, 1);
            assert!(
                bare.approx_bytes()
                    >= plain.approx_bytes() + CONFIG_DISTRIBUTION_CLUSTER_VERSION_FIELD_BYTES
            );
        }
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }
}

/// #632 previous-release decoder regression: a release supporting at most
/// `CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY` ignores the unknown
/// `adhoc_tool_boundaries` flag, so a marked entry must carry
/// `CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES` whatever other latch, caller or
/// policy is set — the old decoder then refuses it on log reload instead
/// of replaying it with the previous routing. An unmarked entry keeps its
/// previous stamp (and so its byte-identical shape), and a stripped stamp
/// is refused.
#[test]
fn adhoc_tool_boundaries_entry_is_rejected_by_previous_release_decoder() {
    use nanobpmn_engine_core::identity::{IdentityCommand, authz::AuthorizationPolicy};
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    let commands = [
        Command::TriggerTimers { now: 1 },
        Command::Identity {
            command: IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
                authorizations_enabled: true,
                multi_tenancy_checks_enabled: false,
            }),
            local_users_enabled: false,
            stamp_revisions: false,
        },
    ];
    for command in commands {
        for mask in 0u8..64 {
            let mut entry = ReplicatedCommand::new(command.clone(), 1);
            // #3597: the fully upgraded batcher stamps the policy too.
            entry.enable_enforcement_policy_fenced();
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            entry.start_admission_shed = mask & 4 != 0;
            if mask & 8 != 0 {
                entry.enable_stored_value_bounds_v2();
            }
            if mask & 16 != 0 {
                entry.enable_fanout_bounds();
            }
            if mask & 32 != 0 {
                entry.caller = Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
            }
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(!unmarked.contains("adhoc_tool_boundaries"), "{unmarked}");
            // #3455: the policy outranks every latch, marked or not.
            let policy = entry.command.carries_enforcement_policy();
            let marked_version = if policy {
                CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2
            } else {
                CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES
            };
            assert!(
                policy || cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                "{unmarked}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
            assert!(!back.adhoc_tool_boundaries);
            let unmarked_bytes = entry.approx_bytes();
            entry.enable_adhoc_tool_boundaries();
            let marked = serde_json::to_string(&entry).unwrap();
            assert!(
                marked.contains(r#""adhoc_tool_boundaries":true"#),
                "{marked}"
            );
            assert_eq!(cluster_version(&marked), marked_version, "{marked}");
            assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            // The mark's charge covers the bytes it adds to the entry.
            assert!(
                entry.approx_bytes() - unmarked_bytes
                    >= (marked.len() as u64).saturating_sub(unmarked.len() as u64),
                "{marked}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
            assert!(back.adhoc_tool_boundaries);
            assert_eq!(back.command, entry.command);
            let forged = marked.replace(&format!(r#","cluster_version":{marked_version}"#), "");
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }
}

/// #2584 previous-release decoder regression: a release supporting at
/// most `CLUSTER_VERSION_RECEIVE_TASK` ignores the unknown
/// `fanout_byte_bounds` flag, so a marked entry must carry
/// `CLUSTER_VERSION_FANOUT_BYTE_BOUNDS` whatever other latch or caller is
/// set; an unmarked entry keeps its previous stamp and shape, a stripped
/// stamp is refused, and the mark selects the engine byte budget.
#[test]
fn fanout_byte_bounds_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_RECEIVE_TASK;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..64 {
        let mut entry = ReplicatedCommand::new(
            Command::BroadcastSignal {
                signal_name: "s".into(),
                variables: Default::default(),
                signal_key: None,
            },
            1,
        );
        entry.start_dispatch_ack = mask & 1 != 0;
        entry.stored_value_bounds = mask & 2 != 0;
        entry.start_admission_shed = mask & 4 != 0;
        if mask & 8 != 0 {
            entry.enable_fanout_bounds();
        }
        if mask & 16 != 0 {
            entry.enable_adhoc_tool_boundaries();
        }
        if mask & 32 != 0 {
            entry.caller = Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
        }
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(!unmarked.contains("fanout_byte_bounds"), "{unmarked}");
        assert!(
            cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION,
            "{unmarked}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
        assert!(!back.fanout_byte_bounds);
        assert_eq!(
            back.fanout_byte_budget(),
            nanobpmn_engine_core::LEGACY_FANOUT_BYTE_BUDGET
        );
        let unmarked_bytes = entry.approx_bytes();
        entry.enable_fanout_byte_bounds();
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(marked.contains(r#""fanout_byte_bounds":true"#), "{marked}");
        assert_eq!(
            cluster_version(&marked),
            CLUSTER_VERSION_FANOUT_BYTE_BOUNDS,
            "{marked}"
        );
        assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        assert!(
            entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
            "{marked}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert!(back.fanout_byte_bounds);
        assert_eq!(
            back.fanout_byte_budget(),
            nanobpmn_engine_core::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND
        );
        let forged = marked.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_FANOUT_BYTE_BOUNDS}"#),
            "",
        );
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }
}

/// #2906 previous-release decoder regression: a release supporting at most
/// `CLUSTER_VERSION_FANOUT_BYTE_BOUNDS` ignores the unknown
/// `adhoc_script_tools` flag (and would route a tool's job result to the
/// container's flow scope), so a marked entry must carry
/// `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS` whatever other latch is set. An
/// unmarked entry keeps its previous stamp and shape, the mark's charge
/// covers its bytes, and a stripped stamp is refused.
#[test]
fn adhoc_script_tools_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_FANOUT_BYTE_BOUNDS;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..16 {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        entry.start_dispatch_ack = mask & 1 != 0;
        entry.stored_value_bounds = mask & 2 != 0;
        if mask & 4 != 0 {
            entry.enable_fanout_bounds();
        }
        if mask & 8 != 0 {
            entry.enable_adhoc_tool_boundaries();
        }
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(!unmarked.contains("adhoc_script_tools"), "{unmarked}");
        assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
        assert!(!back.adhoc_script_tools);
        let unmarked_bytes = entry.approx_bytes();
        entry.enable_adhoc_script_tools();
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(marked.contains(r#""adhoc_script_tools":true"#), "{marked}");
        assert_eq!(
            cluster_version(&marked),
            CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS,
            "{marked}"
        );
        assert!(
            entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
            "{marked}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert!(back.adhoc_script_tools);
        let forged = marked.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS}"#),
            "",
        );
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }
}

/// #3080 previous-release decoder regression: a release supporting at most
/// `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS` ignores the unknown
/// `deployment_reused_definition` flag (and would journal an identical
/// redeployment's `DeploymentCreated` without the reused definition), so
/// a marked entry must carry `CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION`
/// whatever other latch is set. An unmarked entry keeps its previous
/// stamp and shape, the mark's charge covers its bytes, and a stripped
/// stamp is refused.
#[test]
fn deployment_reused_definition_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..32 {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        entry.start_dispatch_ack = mask & 1 != 0;
        entry.stored_value_bounds = mask & 2 != 0;
        if mask & 4 != 0 {
            entry.enable_fanout_bounds();
        }
        if mask & 8 != 0 {
            entry.enable_adhoc_tool_boundaries();
        }
        if mask & 16 != 0 {
            entry.enable_adhoc_script_tools();
        }
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(
            !unmarked.contains("deployment_reused_definition"),
            "{unmarked}"
        );
        assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
        assert!(!back.deployment_reused_definition);
        let unmarked_bytes = entry.approx_bytes();
        entry.enable_deployment_reused_definition();
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(
            marked.contains(r#""deployment_reused_definition":true"#),
            "{marked}"
        );
        assert_eq!(
            cluster_version(&marked),
            CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION,
            "{marked}"
        );
        assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        assert!(
            entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
            "{marked}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert!(back.deployment_reused_definition);
        let forged = marked.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION}"#),
            "",
        );
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }
}

/// #4222 previous-release decoder regression: a release supporting at most
/// `CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING` ignores the unknown
/// `adhoc_container_outputs` flag (and would complete an ad-hoc sub-process
/// without applying its own output mappings), so a marked entry carries
/// `CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS` whatever other latch is set. An
/// unmarked entry keeps its previous stamp and shape, the mark's charge
/// covers its bytes, a stripped or older stamp is refused, and a
/// policy-bearing entry is never marked (it keeps the policy stamp).
#[test]
fn adhoc_container_outputs_entry_is_rejected_by_previous_release_decoder() {
    use nanobpmn_engine_core::identity::{IdentityCommand, authz::AuthorizationPolicy};
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..64 {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        entry.start_dispatch_ack = mask & 1 != 0;
        if mask & 2 != 0 {
            entry.enable_fanout_byte_bounds();
            entry.enable_signal_output_staging();
        }
        if mask & 4 != 0 {
            entry.enable_adhoc_script_tools();
        }
        if mask & 8 != 0 {
            entry.enable_deployment_reused_definition();
        }
        if mask & 16 != 0 {
            entry.enable_usage_assigned_at();
        }
        if mask & 32 != 0 {
            entry.enable_fanout_teardown_continuations();
        }
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(!unmarked.contains("adhoc_container_outputs"), "{unmarked}");
        assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
        assert!(!back.adhoc_container_outputs);
        let unmarked_bytes = entry.approx_bytes();
        entry.enable_adhoc_container_outputs();
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(
            marked.contains(r#""adhoc_container_outputs":true"#),
            "{marked}"
        );
        assert_eq!(
            cluster_version(&marked),
            CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS,
            "{marked}"
        );
        assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        assert!(
            cluster_version_error(cluster_version(&marked))
                .contains("downgrading is not supported")
        );
        assert!(
            entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
            "{marked}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert!(back.adhoc_container_outputs);
        assert_eq!(
            back.cluster_version_latches(),
            entry.cluster_version_latches()
        );
        let current = format!(r#","cluster_version":{CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS}"#);
        for forged in [
            marked.replace(&current, ""),
            marked.replace(
                &current,
                &format!(r#","cluster_version":{PREVIOUS_SUPPORTED_CLUSTER_VERSION}"#),
            ),
        ] {
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }
    let mut policy = ReplicatedCommand::new(
        Command::Identity {
            command: IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
                authorizations_enabled: true,
                multi_tenancy_checks_enabled: true,
            }),
            local_users_enabled: false,
            stamp_revisions: false,
        },
        1,
    );
    policy.enable_adhoc_container_outputs();
    assert!(!policy.adhoc_container_outputs);
}

/// #4237 previous-release decoder regression: a release supporting at most
/// `CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS` ignores the unknown
/// `activate_capabilities` list (and would never latch the capability), so
/// an activating entry carries `CLUSTER_VERSION_CAPABILITY_ACTIVATION`
/// whatever other latch is set. An entry activating nothing keeps its
/// previous stamp and shape, the charge covers the list's bytes, a stripped
/// or older stamp is refused, an unknown name fails closed, and a
/// policy-bearing entry never carries the list.
#[test]
fn capability_activation_entry_is_rejected_by_previous_release_decoder() {
    use nanobpmn_engine_core::identity::{IdentityCommand, authz::AuthorizationPolicy};
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..16 {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        if mask & 1 != 0 {
            entry.enable_adhoc_container_outputs();
        }
        if mask & 2 != 0 {
            entry.enable_fanout_byte_bounds();
            entry.enable_signal_output_staging();
        }
        if mask & 4 != 0 {
            entry.enable_usage_assigned_at();
        }
        let features: &[&'static str] = if mask & 8 != 0 {
            &LATCHABLE_FEATURES
        } else {
            &LATCHABLE_FEATURES[..1]
        };
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(!unmarked.contains("activate_capabilities"), "{unmarked}");
        assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let unmarked_bytes = entry.approx_bytes();
        assert!(entry.activate_capabilities(features));
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(marked.contains("activate_capabilities"), "{marked}");
        assert_eq!(
            cluster_version(&marked),
            CLUSTER_VERSION_CAPABILITY_ACTIVATION,
            "{marked}"
        );
        assert!(
            entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
            "{marked}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert_eq!(back.activate_capabilities.len(), features.len());
        assert_eq!(
            back.cluster_version_latches(),
            entry.cluster_version_latches()
        );
        let current = format!(r#","cluster_version":{CLUSTER_VERSION_CAPABILITY_ACTIVATION}"#);
        for forged in [
            marked.replace(&current, ""),
            marked.replace(
                &current,
                &format!(r#","cluster_version":{PREVIOUS_SUPPORTED_CLUSTER_VERSION}"#),
            ),
            marked.replace(LATCHABLE_FEATURES[0], "made-up-capability-v9"),
        ] {
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }
    let mut policy = ReplicatedCommand::new(
        Command::Identity {
            command: IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
                authorizations_enabled: true,
                multi_tenancy_checks_enabled: true,
            }),
            local_users_enabled: false,
            stamp_revisions: false,
        },
        1,
    );
    assert!(!policy.activate_capabilities(&LATCHABLE_FEATURES));
    assert!(policy.activate_capabilities.is_empty());
}

/// #3733 previous-release decoder regression: a release supporting at most
/// `CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS` ignores the unknown
/// `config_distribution` flag (and would journal a configuration write
/// without its revision and pending distribution), so a marked entry
/// carries `CLUSTER_VERSION_CONFIG_DISTRIBUTION`. Only configuration
/// commands are marked; an unmarked one keeps its previous stamp and
/// shape, the mark's charge covers its bytes, and a stripped stamp is
/// refused.
#[test]
fn config_distribution_marked_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    let commands = [
        Command::CreateClusterVariable {
            tenant_id: None,
            name: "x".into(),
            value: nanobpmn_engine_core::Value::Int(1),
            kind: Default::default(),
            metadata: Default::default(),
            distributed: false,
            revision: 0,
        },
        Command::UpdateClusterVariable {
            tenant_id: None,
            name: "x".into(),
            value: nanobpmn_engine_core::Value::Int(2),
            metadata: Default::default(),
        },
        Command::DeleteClusterVariable {
            tenant_id: None,
            name: "x".into(),
            distributed: false,
            revision: 0,
        },
        Command::DeleteGlobalTaskListener {
            id: "l".into(),
            distributed: false,
            revision: 0,
        },
    ];
    for command in commands {
        let mut entry = ReplicatedCommand::new(command, 1);
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(!unmarked.contains("config_distribution"), "{unmarked}");
        assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
        assert!(!back.config_distribution);
        let unmarked_bytes = entry.approx_bytes();
        entry.enable_config_distribution();
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(marked.contains(r#""config_distribution":true"#), "{marked}");
        assert_eq!(
            cluster_version(&marked),
            CLUSTER_VERSION_CONFIG_DISTRIBUTION,
            "{marked}"
        );
        assert!(
            entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
            "{marked}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert!(back.config_distribution);
        let forged = marked.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_CONFIG_DISTRIBUTION}"#),
            "",
        );
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }
    // A non-configuration command is never marked, so its stamp is
    // unchanged.
    let mut other = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
    other.enable_config_distribution();
    assert!(!other.config_distribution);
}

/// #3733 review: every configuration lifecycle command is marked once the
/// cluster supports the ordered semantics (a revision-0 copy included, so
/// it cannot bypass the stale-copy check); a command carrying a
/// distribution revision applies ordered even unmarked; and an unmarked
/// authoritative write is refused pre-log (retryably) instead of
/// committing a write nothing distributes. Copies are never refused.
#[test]
fn config_distribution_mark_eligibility_and_unmarked_authoritative_refusal() {
    let cv_create = |distributed: bool, revision: u64| Command::CreateClusterVariable {
        tenant_id: None,
        name: "x".into(),
        value: nanobpmn_engine_core::Value::Int(1),
        kind: Default::default(),
        metadata: Default::default(),
        distributed,
        revision,
    };
    let cv_delete = |distributed: bool, revision: u64| Command::DeleteClusterVariable {
        tenant_id: None,
        name: "x".into(),
        distributed,
        revision,
    };
    let gtl_delete = |distributed: bool, revision: u64| Command::DeleteGlobalTaskListener {
        id: "l".into(),
        distributed,
        revision,
    };
    // Revision-0 copies are now eligible for the mark.
    for command in [cv_create(true, 0), cv_delete(true, 0), gtl_delete(true, 0)] {
        let mut entry = ReplicatedCommand::new(command, 1);
        entry.enable_config_distribution();
        assert!(entry.config_distribution, "{:?}", entry.command);
        // A copy is never refused pre-log, marked or not.
        entry.config_distribution = false;
        assert!(pre_log_rejection(&entry).is_none(), "{:?}", entry.command);
    }
    // A revisioned copy applies ordered even unmarked; a revision-0 one
    // follows the mark.
    for command in [cv_create(true, 3), cv_delete(true, 3), gtl_delete(true, 3)] {
        assert!(config_distribution_semantics(&command, false));
    }
    assert!(!config_distribution_semantics(&cv_create(true, 0), false));
    assert!(config_distribution_semantics(&cv_create(true, 0), true));
    // Unmarked authoritative writes are refused with a retryable 503;
    // marked ones propose.
    let authoritative = [
        cv_create(false, 0),
        cv_delete(false, 0),
        gtl_delete(false, 0),
        Command::UpdateClusterVariable {
            tenant_id: None,
            name: "x".into(),
            value: nanobpmn_engine_core::Value::Int(2),
            metadata: Default::default(),
        },
    ];
    for command in authoritative {
        let mut entry = ReplicatedCommand::new(command, 1);
        let rejected = pre_log_rejection(&entry).expect("refused pre-log");
        assert_eq!(rejected.error.as_ref().map(|e| e.0), Some(503));
        assert!(rejected.events.is_empty());
        entry.enable_config_distribution();
        assert!(pre_log_rejection(&entry).is_none(), "{:?}", entry.command);
    }
}

/// #3558 previous-release decoder regression: a release supporting at most
/// `CLUSTER_VERSION_USAGE_ASSIGNED_AT` ignores the unknown
/// `fanout_teardown_continuations` flag (and would tear a signal
/// recipient's descendants down inline), so a marked entry must carry
/// `CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS` whatever other latch is
/// set, and that release's decoder refuses it. An unmarked entry keeps
/// its previous stamp and shape (and applies as before), the mark's
/// charge covers its bytes, and a stripped stamp is refused.
#[test]
fn fanout_teardown_continuations_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_USAGE_ASSIGNED_AT;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..32 {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        entry.start_dispatch_ack = mask & 1 != 0;
        entry.stored_value_bounds = mask & 2 != 0;
        if mask & 4 != 0 {
            entry.enable_fanout_bounds();
        }
        if mask & 8 != 0 {
            entry.enable_fanout_byte_bounds();
        }
        if mask & 16 != 0 {
            entry.enable_adhoc_script_tools();
        }
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(
            !unmarked.contains("fanout_teardown_continuations"),
            "{unmarked}"
        );
        assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
        assert!(!back.fanout_teardown_continuations);
        let unmarked_bytes = entry.approx_bytes();
        entry.enable_fanout_teardown_continuations();
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(
            marked.contains(r#""fanout_teardown_continuations":true"#),
            "{marked}"
        );
        assert_eq!(
            cluster_version(&marked),
            CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS,
            "{marked}"
        );
        assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        assert!(
            entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
            "{marked}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert!(back.fanout_teardown_continuations);
        let forged = marked.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS}"#),
            "",
        );
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }
}

/// #3464 previous-release decoder regression: a release supporting at most
/// `CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS` ignores the unknown
/// `boundary_canceling_listeners` flag (and would interrupt a timer
/// boundary synchronously on log reload after a rollback), so a marked
/// entry must carry `CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS`
/// whatever other latch is set. An unmarked entry keeps its previous
/// stamp and shape, the mark's charge covers its bytes, and a stripped
/// stamp is refused.
#[test]
fn boundary_canceling_listeners_entry_is_rejected_by_previous_release_decoder() {
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    for mask in 0u8..128 {
        let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        entry.start_dispatch_ack = mask & 1 != 0;
        entry.stored_value_bounds = mask & 2 != 0;
        if mask & 4 != 0 {
            entry.enable_fanout_bounds();
        }
        if mask & 8 != 0 {
            entry.enable_adhoc_tool_boundaries();
        }
        if mask & 16 != 0 {
            entry.enable_adhoc_script_tools();
        }
        if mask & 32 != 0 {
            entry.enable_deployment_reused_definition();
        }
        if mask & 64 != 0 {
            entry.enable_fanout_teardown_continuations();
        }
        let unmarked = serde_json::to_string(&entry).unwrap();
        assert!(
            !unmarked.contains("boundary_canceling_listeners"),
            "{unmarked}"
        );
        assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
        assert!(!back.boundary_canceling_listeners);
        let unmarked_bytes = entry.approx_bytes();
        entry.enable_boundary_canceling_listeners();
        let marked = serde_json::to_string(&entry).unwrap();
        assert!(
            marked.contains(r#""boundary_canceling_listeners":true"#),
            "{marked}"
        );
        assert_eq!(
            cluster_version(&marked),
            CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS,
            "{marked}"
        );
        assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        assert!(
            entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
            "{marked}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
        assert!(back.boundary_canceling_listeners);
        let forged = marked.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS}"#),
            "",
        );
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }
}

/// #2906: an entry carrying a script-task ad-hoc tool definition that the
/// leader could NOT mark `adhoc_script_tools` (a member predates it) is
/// refused before it is logged, since that member cannot decode it; a
/// marked one, or an unmarked one without a script tool, is proposed.
#[test]
fn unmarked_script_tool_deploy_is_refused_pre_log() {
    let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                      xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
      <bpmn:process id="agentic">
        <bpmn:startEvent id="s" />
        <bpmn:adHocSubProcess id="agent">
          <bpmn:scriptTask id="tool">
            <bpmn:extensionElements>
              <zeebe:script expression="=1" resultVariable="r" />
            </bpmn:extensionElements>
          </bpmn:scriptTask>
        </bpmn:adHocSubProcess>
        <bpmn:endEvent id="e" />
        <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
        <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
      </bpmn:process>
    </bpmn:definitions>"#;
    let def = nanobpmn_engine_core::bpmn::parse_bpmn(xml)
        .unwrap()
        .remove(0);
    assert!(def.has_adhoc_script_tools());
    let mut unmarked = ReplicatedCommand::new(Command::DeployProcess(def), 1);
    let rejected = pre_log_rejection(&unmarked).expect("refused pre-log");
    assert!(
        format!("{rejected:?}").contains("adhoc-script-tools-v1"),
        "{rejected:?}"
    );
    unmarked.enable_adhoc_script_tools();
    assert!(pre_log_rejection(&unmarked).is_none());
    let plain = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
    assert!(pre_log_rejection(&plain).is_none());
}

/// #2751 review: a decoder without the `ReceiveTask` variant refuses a
/// receive-task entry. The previous release decodes the command first, so
/// it fails closed with the unknown-variant error (simulated by renaming
/// the variant this build knows); this build checks the version first, so
/// a future variant past its supported version gets the cluster-version
/// diagnostic rather than an unknown-variant error.
#[test]
fn receive_task_entry_fails_closed_on_a_decoder_without_the_variant() {
    let model = nanobpmn_engine_core::bpmn::parse_bpmn(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:message id="M" name="go"><bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements></bpmn:message>
        <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:receiveTask id="r" messageRef="M" />
        <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="r" /></bpmn:process></bpmn:definitions>"#,
    )
    .unwrap()
    .remove(0);
    let entry = ReplicatedCommand::new(Command::DeployProcess(model), 1);
    let json = serde_json::to_string(&entry).unwrap();
    assert!(json.contains(r#""ReceiveTask""#), "{json}");
    let unknown = json.replace(r#""ReceiveTask""#, r#""FutureTask""#);
    let err = serde_json::from_str::<ReplicatedCommand>(&unknown)
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(err.contains("FutureTask"), "{err}");
    let future_version = SUPPORTED_CLUSTER_VERSION + 1;
    let future = unknown.replace(
        &format!(r#""cluster_version":{CLUSTER_VERSION_RECEIVE_TASK}"#),
        &format!(r#""cluster_version":{future_version}"#),
    );
    assert_ne!(future, unknown);
    let err = serde_json::from_str::<ReplicatedCommand>(&future)
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(
        err.contains(&format!("committed cluster version {future_version}"))
            && err.contains("downgrading is not supported"),
        "{err}"
    );
}

/// #2751 previous-release decoder regression: an entry carrying a
/// receive-task definition (a deploy command, or an install whose records
/// hold one, staged ones included) is stamped
/// `CLUSTER_VERSION_RECEIVE_TASK` whatever other latch or mark is set, so
/// a release supporting at most `CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES`
/// refuses it on log reload (fail closed; see
/// `receive_task_entry_fails_closed_on_a_decoder_without_the_variant`
/// for the actual rejection). An entry
/// without one keeps its previous stamp, a stripped stamp is refused,
/// and the entry's size charge covers the stamp it adds.
#[test]
fn receive_task_entry_is_rejected_by_previous_release_decoder() {
    use nanobpmn_engine_core::{Event, InstallStage};
    const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES;
    let cluster_version = |json: &str| -> u32 {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
            .as_u64()
            .unwrap_or(0) as u32
    };
    let model = |message_ref: &str| {
        nanobpmn_engine_core::bpmn::parse_bpmn(&format!(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:message id="M" name="go"><bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements></bpmn:message>
            <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:receiveTask id="r" {message_ref}/>
            <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="r" /></bpmn:process></bpmn:definitions>"#
        ))
        .unwrap()
        .remove(0)
    };
    let waiting = model(r#"messageRef="M" "#);
    let inert = model("");
    let deployed = |process| Event::ProcessDeployed {
        deployment_key: 1,
        process_definition_key: 2,
        version: 1,
        process,
    };
    let install = |events| Command::InstallDeployment {
        events,
        stage: InstallStage::Publish,
        fragment: None,
    };
    let staged = |record| Event::DeploymentInstallStaged {
        records: vec![record],
        unit: 1,
        seq: 0,
        marked: false,
    };
    let commands = [
        (Command::DeployProcess(waiting.clone()), true),
        (Command::DeployProcess(inert.clone()), false),
        (
            Command::DeployResources(vec![inert.clone(), waiting.clone()]),
            true,
        ),
        (
            Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle {
                processes: vec![waiting.clone()],
                ..Default::default()
            }),
            true,
        ),
        (install(vec![deployed(waiting.clone())]), true),
        (install(vec![deployed(inert.clone())]), false),
        (install(vec![staged(deployed(waiting.clone()))]), true),
    ];
    for (command, carries) in commands {
        assert_eq!(command.carries_receive_task(), carries, "{command:?}");
        for mask in 0u8..4 {
            let mut entry = ReplicatedCommand::new(command.clone(), 1);
            if mask & 1 != 0 {
                entry.enable_adhoc_tool_boundaries();
            }
            if mask & 2 != 0 {
                entry.caller = Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
            }
            let json = serde_json::to_string(&entry).unwrap();
            let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
            assert_eq!(back.command, entry.command);
            if !carries {
                assert!(
                    cluster_version(&json) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                    "{json}"
                );
                continue;
            }
            assert_eq!(
                cluster_version(&json),
                CLUSTER_VERSION_RECEIVE_TASK,
                "{json}"
            );
            assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            // The envelope's charge (beyond the command's own estimate)
            // grows by at least the bytes the stamp adds over the same
            // envelope around a command without a receive task.
            let mut bare = entry.clone();
            bare.command = Command::TriggerTimers { now: 1 };
            let len = |c: &Command| serde_json::to_vec(c).unwrap().len() as i64;
            let envelope_json = |e: &ReplicatedCommand| {
                serde_json::to_string(e).unwrap().len() as i64 - len(&e.command)
            };
            let envelope_charge =
                |e: &ReplicatedCommand| e.approx_bytes() as i64 - e.command.approx_bytes() as i64;
            assert!(
                envelope_charge(&entry) - envelope_charge(&bare)
                    >= envelope_json(&entry) - envelope_json(&bare),
                "{json}"
            );
            let forged = json.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_RECEIVE_TASK}"#),
                "",
            );
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }
}

/// #2578 wire shape: the fan-out mark is additive (absent decodes as
/// unbounded, the previous release's behaviour), stamps the cluster
/// version a previous release refuses, and selects the engine cap.
#[test]
fn fanout_bounds_mark_wire_shape() {
    let plain = ReplicatedCommand::new(Command::ResolveIncident { incident_key: 7 }, 1);
    let plain_json = serde_json::to_string(&plain).unwrap();
    assert!(!plain_json.contains("fanout_bounds"), "{plain_json}");
    let back: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
    assert!(!back.fanout_bounds);
    assert_eq!(back.fanout_cap(), usize::MAX);
    let mut marked = plain.clone();
    marked.enable_fanout_bounds();
    let marked_json = serde_json::to_string(&marked).unwrap();
    assert!(
        marked_json.contains(r#""fanout_bounds":true"#),
        "{marked_json}"
    );
    assert!(
        marked_json.contains(&format!(
            r#""cluster_version":{CLUSTER_VERSION_FANOUT_BOUNDS}"#
        )),
        "{marked_json}"
    );
    assert!(marked.approx_bytes() >= marked_json.len() as u64);
    let back: ReplicatedCommand = serde_json::from_str(&marked_json).unwrap();
    assert!(back.fanout_bounds);
    assert_eq!(
        back.fanout_cap(),
        nanobpmn_engine_core::MAX_FANOUT_PER_COMMAND
    );
    // A mark without its cluster version is refused, never guessed.
    let forged = marked_json.replace(
        &format!(r#","cluster_version":{CLUSTER_VERSION_FANOUT_BOUNDS}"#),
        "",
    );
    assert!(serde_json::from_str::<ReplicatedCommand>(&forged).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_new_leader_completes_a_unit_staged_by_a_killed_leader() {
    leader_killed_mid_stage(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_new_leader_discards_a_unit_staged_by_a_killed_leader() {
    leader_killed_mid_stage(false).await;
}

/// #2387: a replica rebuilt from a snapshot taken MID-STAGE (the log
/// purged past the `Begin`) restores the staging buffer, so the unit's
/// `Commit` publishes the same whole unit on it as on the replicas that
/// applied every staged entry — byte-identical across the RF=3 group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_follower_restored_from_a_mid_stage_snapshot_publishes_identically() {
    use nanobpmn_engine_core::InstallStage as S;
    let cluster = crate::raft_net::LocalCluster::default();
    let (mut parts, mut engines) = boot_staging_group(&cluster, 2).await;
    stage_two_batches(&parts[0], &[&parts[0], &parts[1]], 9).await;
    let applied = parts[0].compact_to_applied(5_000).await.expect("compact");
    assert!(
        parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|p| p.index >= applied),
        "the staged entries are purged: only the snapshot carries them"
    );

    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let fresh = RaftPartition::bootstrap_member(2, 0, engine.clone(), transport, None)
        .await
        .expect("boot fresh replica");
    cluster.register(0, 2, fresh.raft.clone());
    parts[0]
        .add_learner(2, BasicNode::new("local-2"))
        .await
        .expect("add learner");
    assert!(
        wait_until(10_000, || fresh
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|s| s.index >= applied))
        .await,
        "the fresh replica installs the mid-stage snapshot"
    );
    parts.push(fresh);
    engines.push(engine);
    assert_eq!(
        staged_view(&engines[2], &["a", "b"]).await,
        (2, vec![false, false]),
        "the snapshot carries the staging buffer, nothing published"
    );
    assert_byte_identical(
        &[&engines[0], &engines[1], &engines[2]],
        "mid-stage snapshot",
    )
    .await;

    parts[0]
        .propose(
            staged_install("c", 13, S::Commit { unit: 9, seq: 2 }),
            1_002,
        )
        .await
        .expect("commit");
    let idx = last_log_index(&parts[0]);
    for (n, p) in parts.iter().enumerate() {
        assert!(
            applied_at_least(p, idx).await,
            "part {n} applies the commit"
        );
    }
    for e in &engines {
        assert_eq!(
            staged_view(e, &["a", "b", "c"]).await,
            (0, vec![true, true, true])
        );
    }
    assert_byte_identical(&[&engines[0], &engines[1], &engines[2]], "after commit").await;
    for p in parts {
        p.raft.shutdown().await.ok();
    }
}

/// #2387: a replica that RESTARTS mid-stage (durable journal, staged
/// entries applied, no `Commit` yet) recovers the staging buffer from its
/// journal, so the `Commit` publishes the whole unit on it exactly as on
/// its two peers that never restarted — byte-identical, all three.
#[tokio::test]
async fn rf3_replica_restarted_mid_stage_publishes_identically() {
    use nanobpmn_engine_core::InstallStage as S;
    let dir = unique_log_dir("2387-restart");
    let snaps = dir.join("snapshots");
    let new_sm = |engine: &DeepthiHandle, tag: &str| {
        Arc::new(
            PartitionStateMachine::new(engine.clone(), 0, snaps.join(tag), None, 0).expect("sm"),
        )
    };
    let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
    let begin = staged_install("a", 11, S::Begin { unit: 5 });
    let cont = staged_install("b", 12, S::Continue { unit: 5, seq: 1 });
    let commit = staged_install("c", 13, S::Commit { unit: 5, seq: 2 });
    let mut engines = Vec::new();
    let mut sms = Vec::new();
    for n in 0..3 {
        let engine = durable_engine(&dir.join(format!("node{n}")));
        let sm = new_sm(&engine, &format!("node{n}"));
        apply_entry(&sm, 1, one(begin.clone(), 1)).await.expect("1");
        apply_entry(&sm, 2, one(cont.clone(), 2)).await.expect("2");
        engines.push(engine);
        sms.push(sm);
    }
    // Node 2 restarts mid-stage.
    let restarted_sm = sms.pop().expect("node 2");
    drop(restarted_sm);
    let restarted = engines.pop().expect("node 2");
    shutdown_engine(restarted).await;
    let engine = durable_engine(&dir.join("node2"));
    let sm = new_sm(&engine, "node2");
    sm.restore_newest_boot_state().await.expect("boot state");
    let (applied, _) = sm.clone().applied_state().await.expect("applied");
    assert_eq!(applied.map(|l| l.index), Some(2), "seeded from the journal");
    engines.push(engine);
    sms.push(sm);
    assert_eq!(
        staged_view(&engines[2], &["a", "b"]).await,
        (2, vec![false, false]),
        "the staging buffer is recovered from the journal"
    );
    assert_byte_identical(&[&engines[0], &engines[1], &engines[2]], "after restart").await;
    for sm in &sms {
        apply_entry(sm, 3, one(commit.clone(), 3)).await.expect("3");
    }
    for e in &engines {
        assert_eq!(
            staged_view(e, &["a", "b", "c"]).await,
            (0, vec![true, true, true])
        );
    }
    assert_byte_identical(&[&engines[0], &engines[1], &engines[2]], "after commit").await;
    drop(sms);
    for e in engines {
        shutdown_engine(e).await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Replication-restart invariant: the outbound gate is private to
/// `RaftPartition`, so `release_outbound` is the only way to open it. An
/// unheld member starts released, and a repeated release is a no-op.
#[tokio::test]
async fn outbound_gate_opens_only_through_release_outbound() {
    use crate::raft_net::LocalCluster;
    let transport: Arc<dyn RaftTransport> = Arc::new(LocalCluster::default());
    let open = RaftPartition::bootstrap_member(
        0,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport.clone(),
        None,
    )
    .await
    .expect("boot");
    assert!(open.outbound_released());
    let held = RaftPartition::bootstrap_member_held(
        1,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport,
        None,
    )
    .await
    .expect("boot held");
    assert!(!held.outbound_released());
    held.release_outbound().await.expect("release");
    assert!(held.outbound_released());
    // Make the released member leader, so a repeated release that wrongly
    // re-triggered an election would bump the term.
    let mut members = BTreeMap::new();
    members.insert(1, BasicNode::new("local-1"));
    held.initialize(members).await.expect("form group");
    assert!(
        held.wait_for_self_leadership(std::time::Duration::from_secs(10))
            .await
            .expect("raft core running")
    );
    let term_of = |p: &RaftPartition| {
        let raft = p.raft.clone();
        async move {
            raft.with_raft_state(|s| s.vote_ref().leader_id().term)
                .await
                .expect("raft state")
        }
    };
    let term_before = term_of(&held).await;
    held.release_outbound()
        .await
        .expect("second release is a no-op");
    assert!(held.outbound_released());
    // `with_raft_state` is serviced by the Raft core after any election the
    // second release might have queued, so the term read here reflects it.
    assert_eq!(term_of(&held).await, term_before);
    assert!(
        held.wait_for_self_leadership(std::time::Duration::from_secs(1))
            .await
            .expect("raft core running")
    );
    // Retire (not just shut down) so each member's volatile snapshot
    // directory is removed.
    drop(open.retire().await.expect("retire open"));
    drop(held.retire().await.expect("retire held"));
}

/// PR review (field privacy): `Submission::reject` delivers the error to the
/// caller's one-shot and consumes the submission, so a rejected command can
/// never also be pushed into a batch.
#[test]
fn submission_reject_delivers_the_error_to_the_caller() {
    let (tx, mut rx) = tokio::sync::oneshot::channel();
    let sub = Submission::new(ReplicatedCommand::new(deploy_command(), 1), tx);
    assert_eq!(
        sub.bytes(),
        Some(submission_bytes(&ReplicatedCommand::new(
            deploy_command(),
            1
        )))
    );
    sub.reject(ProposeError::Other("too big".to_string()));
    match rx.try_recv() {
        Ok(Err(ProposeError::Other(msg))) => assert_eq!(msg, "too big"),
        other => panic!("expected the rejection, got {other:?}"),
    }
}

/// PR review (field privacy): the recovery flag and digest ledger handed to
/// the partition are SHARED with the state machine, not copies — clearing
/// recovery through the handle (the catch-up watcher's path) is seen by the
/// member, and arming it through `set_recovering` is seen by the handle.
#[tokio::test]
async fn state_machine_handles_share_recovery_and_digest_state() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let sm = PartitionStateMachine::new_temp(engine, 0).expect("state machine");
    let flag = sm.recovering_flag();
    sm.set_recovering(true);
    assert!(
        flag.load(Ordering::SeqCst),
        "arming is visible through the handle"
    );
    flag.store(false, Ordering::SeqCst);
    assert!(
        !sm.is_recovering(),
        "clearing through the handle reaches the member"
    );

    let ledger = sm.digest_ledger();
    let chain = ChainDigest::genesis(1);
    ledger.set_diverged(Divergence {
        index: 7,
        detected_at: 8,
        leader: chain,
        local: chain.fold(1, 0, &[]),
    });
    assert!(
        sm.digest_ledger().divergence().is_some(),
        "the ledger is shared"
    );

    let builds = sm.published_builds();
    builds.fetch_add(1, Ordering::SeqCst);
    assert_eq!(sm.published_builds().load(Ordering::SeqCst), 1);
}

// Unix only: the swap unlinks the received path while its handle is open,
// which Windows refuses for a handle opened without FILE_SHARE_DELETE.
#[cfg(unix)]
#[tokio::test]
async fn install_refuses_when_the_received_path_is_swapped_before_promotion() {
    // #3925 review: the install reads the body through the received file
    // handle but promotes by renaming its path. Swap a different file into
    // that path after the body is written (the handle still names the
    // original inode): the install must refuse instead of publishing a file
    // it never deserialized.
    let (sm, dir, donor_meta, _build_member, received) = publication_race_fixture().await;
    let received_path = received.path().to_path_buf();
    let published_before = sm
        .current_snapshot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|s| s.path().to_path_buf());
    let ptr_before = std::fs::read(dir.join("current-snapshot.json")).ok();
    std::fs::remove_file(&received_path).expect("unlink received path");
    std::fs::write(&received_path, b"an impostor body").expect("swap in impostor");

    let result = sm
        .install_snapshot_skip_adoption_for_test(&donor_meta, received)
        .await;
    assert!(result.is_err(), "a swapped path must refuse the promotion");
    assert_eq!(
        std::fs::read(&received_path).expect("impostor untouched"),
        b"an impostor body"
    );
    let published_after = sm
        .current_snapshot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|s| s.path().to_path_buf());
    assert_eq!(published_before, published_after, "nothing was published");
    assert_eq!(
        ptr_before,
        std::fs::read(dir.join("current-snapshot.json")).ok(),
        "the on-disk pointer is unchanged"
    );
    let installed = std::fs::read_dir(&dir)
        .expect("read snapshot dir")
        .flatten()
        .any(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("snap-installed-")
        });
    assert!(!installed, "no installed snapshot file was promoted");
}

// Windows (#4059): identity is the volume serial plus the 128-bit
// FILE_ID_INFO id read from a handle. Run natively by
// .github/workflows/raft-windows.yml.
#[cfg(windows)]
#[test]
fn ensure_path_names_handle_on_windows_accepts_the_original_and_refuses_impostors() {
    let dir = std::env::temp_dir().join(format!(
        "nano-raft-identity-win-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).expect("mkdir");
    let path = dir.join("body.tmp");
    std::fs::write(&path, b"a").expect("write");
    let f = std::fs::File::open(&path).expect("open");
    let id = FileIdentity::of(&f).expect("identity");
    ensure_path_names_handle(&path, id).expect("original handle/path pair accepted");

    // A distinct file with the same size and the same mtime is refused.
    let mtime = f.metadata().expect("meta").modified().expect("mtime");
    let other = dir.join("other.tmp");
    std::fs::write(&other, b"b").expect("write other");
    std::fs::File::options()
        .write(true)
        .open(&other)
        .expect("open other")
        .set_modified(mtime)
        .expect("set mtime");
    let other_meta = std::fs::metadata(&other).expect("other meta");
    assert_eq!(other_meta.len(), 1);
    assert_eq!(other_meta.modified().expect("mtime"), mtime);
    assert!(
        ensure_path_names_handle(&other, id).is_err(),
        "distinct same-size, same-mtime file refused"
    );

    // A reparse point is never followed. A file symlink needs a privilege
    // a runner may lack; a directory junction (`mklink /J`) does not.
    let link = dir.join("link.tmp");
    if std::os::windows::fs::symlink_file(&path, &link).is_ok() {
        assert!(
            ensure_path_names_handle(&link, id).is_err(),
            "file symlink to the original refused"
        );
    }
    let target = dir.join("target-dir");
    std::fs::create_dir_all(&target).expect("mkdir target");
    let junction = dir.join("junction");
    let status = std::process::Command::new("cmd")
        .arg("/C")
        .arg("mklink")
        .arg("/J")
        .arg(&junction)
        .arg(&target)
        .status()
        .expect("run mklink");
    assert!(status.success(), "create junction");
    let target_handle = {
        use std::os::windows::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS)
            .open(&target)
            .expect("open target dir")
    };
    let target_id = FileIdentity::of(&target_handle).expect("target identity");
    assert!(
        ensure_path_names_handle(&junction, target_id).is_err(),
        "reparse point refused"
    );
    let _ = std::fs::remove_dir(&junction);
    let _ = std::fs::remove_dir_all(&dir);
}

// Unix only: the test unlinks a path while a handle to it is open, which
// Windows refuses for a handle opened without FILE_SHARE_DELETE. The identity
// itself is handle-based on every platform (#4059).
#[cfg(unix)]
#[test]
fn ensure_path_names_handle_accepts_the_same_file_and_refuses_a_replacement() {
    let dir = std::env::temp_dir().join(format!(
        "nano-raft-identity-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).expect("mkdir");
    let path = dir.join("body.tmp");
    std::fs::write(&path, b"a").expect("write");
    let f = std::fs::File::open(&path).expect("open");
    let id = FileIdentity::of(&f).expect("identity");
    ensure_path_names_handle(&path, id).expect("same file accepted");
    let mtime = f.metadata().expect("meta").modified().expect("mtime");
    std::fs::remove_file(&path).expect("unlink");
    assert!(
        ensure_path_names_handle(&path, id).is_err(),
        "missing path refused"
    );
    // #4059: a replacement with the SAME size and the SAME mtime is still a
    // different file: identity never falls back to (len, mtime).
    std::fs::write(&path, b"b").expect("replace");
    std::fs::File::options()
        .write(true)
        .open(&path)
        .expect("open replacement")
        .set_modified(mtime)
        .expect("set mtime");
    let replaced = std::fs::metadata(&path).expect("replacement meta");
    assert_eq!(replaced.len(), 1);
    assert_eq!(replaced.modified().expect("mtime"), mtime);
    assert!(
        ensure_path_names_handle(&path, id).is_err(),
        "same-size, same-mtime replacement refused"
    );
    // A symlink to the original is not the original's path.
    let link = dir.join("link.tmp");
    std::os::unix::fs::symlink(&path, &link).expect("symlink");
    assert!(
        ensure_path_names_handle(
            &link,
            FileIdentity::of(&std::fs::File::open(&path).expect("open")).expect("id")
        )
        .is_err(),
        "a symlink is refused"
    );
    drop(f);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4059: a failed directory sync (the barrier that makes the promotion
/// rename and the pointer durable) must not report a successful install:
/// openraft purges the log below an installed snapshot, so a reported
/// success without a crash-durable recovery point could lose history.
#[tokio::test]
async fn install_fails_when_the_snapshot_dir_sync_fails() {
    let (sm, dir, donor_meta, _build_member, received) = publication_race_fixture().await;
    let published_before = sm
        .current_snapshot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|s| s.path().to_path_buf());
    let ptr_before = std::fs::read(dir.join("current-snapshot.json")).ok();
    let result = {
        let _fault = nano_server_storage::durable_fs::sync_fault::arm(&dir);
        sm.install_snapshot_skip_adoption_for_test(&donor_meta, received)
            .await
    };
    assert!(result.is_err(), "a failed sync must fail the install");
    let published_after = sm
        .current_snapshot()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|s| s.path().to_path_buf());
    assert_eq!(published_before, published_after, "nothing was published");
    assert_eq!(
        ptr_before,
        std::fs::read(dir.join("current-snapshot.json")).ok(),
        "the on-disk pointer is unchanged"
    );
}

/// #4610, #4065: an install or a build whose pointer barrier fails (the
/// promotion barrier before it passes) reports the error and reaps nothing:
/// whichever pointer survives a crash, the body it names is still on disk.
#[tokio::test]
async fn a_failed_pointer_barrier_keeps_the_old_and_the_new_snapshot_body() {
    for build in [false, true] {
        let (sm, dir, donor_meta, mut build_member, received) = publication_race_fixture().await;
        let named = || {
            let stored = read_snapshot_ptr(&dir).expect("a readable pointer");
            stored.path().to_path_buf()
        };
        let old = named();
        let failed = {
            let _fault = nano_server_storage::durable_fs::sync_fault::arm_after(&dir, 1);
            if build {
                let mut builder = build_member.get_snapshot_builder().await;
                builder.build_snapshot().await.is_err()
            } else {
                sm.install_snapshot_skip_adoption_for_test(&donor_meta, received)
                    .await
                    .is_err()
            }
        };
        assert!(failed, "build={build}: the failed barrier is reported");
        let new = named();
        assert_ne!(old, new, "build={build}: the pointer rename happened");
        assert!(old.exists(), "build={build}: the old body was reaped");
        assert!(new.exists(), "build={build}: the new body was reaped");
    }
}

/// #4610: a build whose own promotion barrier fails leaves no body behind, so
/// failed builds cannot fill the disk, and the published snapshot stays.
#[tokio::test]
async fn a_build_whose_promotion_barrier_fails_leaves_no_snapshot_body() {
    let (_sm, dir, _meta, mut build_member, _received) = publication_race_fixture().await;
    let bodies = || {
        let mut names: Vec<_> = std::fs::read_dir(&dir)
            .expect("read dir")
            .map(|e| e.expect("entry").file_name())
            .filter(|n| n.to_string_lossy().starts_with("snap-"))
            .collect();
        names.sort();
        names
    };
    let before = bodies();
    let _fault = nano_server_storage::durable_fs::sync_fault::arm(&dir);
    let mut builder = build_member.get_snapshot_builder().await;
    assert!(builder.build_snapshot().await.is_err());
    assert_eq!(before, bodies());
}

/// #4303 review: the member-directory barrier syncs the directory and its
/// parent, and fails closed when the directory is missing.
#[test]
fn member_dir_barrier_syncs_dir_and_parent_and_fails_closed() {
    let dir = unique_log_dir("4303-dir-barrier");
    std::fs::create_dir_all(&dir).expect("mkdir");
    assert!(sync_member_dir_barrier(&dir).is_ok());
    let _ = std::fs::remove_dir_all(&dir);
    #[cfg(unix)]
    assert!(sync_member_dir_barrier(&dir).is_err());
}

/// The pointer's directory barrier propagates its failure instead of
/// reporting a non-durable publication as durable (on every platform: the
/// Windows barrier is a real flush, not a no-op, #4059).
#[test]
fn sync_dir_propagates_failure() {
    let dir = DirGuard(unique_log_dir("syncbarrier"));
    std::fs::create_dir_all(&dir.0).expect("mkdir");
    assert!(sync_dir(dir.0.as_path()).is_ok());
    assert!(sync_dir(&dir.0.as_path().join("gone")).is_err());
}

struct DirGuard(std::path::PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// #3403: with `SnapshotPolicy::Never` the app-side cadence driver is the only
/// source of automatic snapshots. Drive a real single-node Raft through its
/// metrics-to-trigger loop (no manual triggers, no compaction governor) and
/// check it snapshots at the normal threshold, holds off below the multiplied
/// threshold, and snapshots again once that is crossed (successive builds).
#[tokio::test]
async fn snapshot_cadence_driver_snapshots_at_normal_and_multiplied_thresholds() {
    use super::snapshot_cadence::{MULTIPLIER_TEST_LOCK, spawn_snapshot_cadence};

    const THRESHOLD: u64 = 4;
    let _lock = MULTIPLIER_TEST_LOCK.lock().await;
    set_snapshot_logs_multiplier_permille(1000);

    let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
    let leader = RaftPartition::bootstrap_member(
        0,
        0,
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        transport,
        None,
    )
    .await
    .expect("boot");
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );
    // The partition's own driver runs on the env threshold (thousands of
    // entries), so it never fires here; this one runs on a tiny threshold.
    let _driver = spawn_snapshot_cadence(&leader.raft, THRESHOLD, None);
    let snapshot_index = |p: &RaftPartition| {
        p.raft
            .metrics()
            .borrow_watched()
            .snapshot
            .map_or(0, |l| l.index.saturating_add(1))
    };
    let applied_next = |p: &RaftPartition| {
        p.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map_or(0, |l| l.index.saturating_add(1))
    };
    // Proposes one entry and waits until it is applied.
    async fn propose_one(p: &RaftPartition) {
        p.propose(deploy_command(), 1_000).await.expect("deploy");
        assert!(
            wait_until(5_000, || {
                let m = p.raft.metrics().borrow_watched().clone();
                m.last_applied.map(|l| l.index) == m.last_log_index
            })
            .await,
            "the entry is applied"
        );
    }

    // 1.0x: an automatic snapshot lands once THRESHOLD entries are applied.
    while applied_next(&leader) < THRESHOLD {
        propose_one(&leader).await;
    }
    assert!(
        wait_until(5_000, || snapshot_index(&leader) > 0).await,
        "the driver snapshots at the normal threshold"
    );
    let first = snapshot_index(&leader);

    // 4.0x: no snapshot until 4 * THRESHOLD entries past the first one.
    set_snapshot_logs_multiplier_permille(4000);
    let multiplied = first + 4 * THRESHOLD;
    while applied_next(&leader) < multiplied - 1 {
        propose_one(&leader).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        first,
        snapshot_index(&leader),
        "no snapshot below the multiplied threshold"
    );
    while applied_next(&leader) < multiplied {
        propose_one(&leader).await;
    }
    assert!(
        wait_until(5_000, || snapshot_index(&leader) > first).await,
        "the driver snapshots again at the multiplied threshold"
    );

    set_snapshot_logs_multiplier_permille(1000);
    leader.raft.shutdown().await.ok();
}

/// #4105: a superseded lineage's leader must not reach into a fresh
/// single-voter lineage. A reclaiming owner forms a fresh group (sole voter,
/// low term) while the failover incumbent still leads the previous lineage
/// at a higher term and still lists the owner as its learner. Its
/// AppendEntries carry a log id from a different lineage at an index the
/// fresh group has already committed: openraft's `has_log_id` then trips
/// `Some(log_id) <= committed` (a debug assertion that kills the core; in
/// release it silently accepts the foreign log), and the higher vote alone
/// would make the fresh leader step down to a node outside its membership.
/// The transport's receiving half must refuse it before openraft sees it.
#[tokio::test]
async fn sole_voter_refuses_append_entries_from_a_superseded_lineage() {
    use openraft::raft::AppendEntriesRequest;

    use crate::oraft::{LogId, Vote};

    let part = RaftPartition::bootstrap_single(
        0,
        0,
        "http://self".into(),
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
    )
    .await
    .expect("bootstrap single-voter raft");
    part.propose(deploy_command(), 1_000).await.expect("deploy");
    let before = part.raft.metrics().borrow_watched().clone();
    assert_eq!(before.current_leader, Some(0));
    let own_term = before.vote.leader_id().term;
    let committed = before.last_applied.expect("committed entries").index;

    // The incumbent of the superseded lineage: node 1 at a higher term.
    let foreign_term = own_term + 5;
    let req = AppendEntriesRequest {
        vote: Vote::new_committed(foreign_term, 1),
        prev_log_id: Some(LogId::new(
            crate::oraft::leader_id(foreign_term, 1),
            committed,
        )),
        entries: Vec::new(),
        leader_commit: Some(LogId::new(
            crate::oraft::leader_id(foreign_term, 1),
            committed,
        )),
    };
    let res = crate::raft_net::dispatch(
        &part.raft,
        crate::raft_net::RaftRpcRequest::AppendEntries(req),
    )
    .await;
    assert!(
        res.is_err(),
        "a sole voter refuses another leader's AppendEntries (got {res:?})"
    );

    // The fresh lineage is untouched: still led by node 0 at its own term,
    // and it still commits.
    part.propose(deploy_command(), 2_000)
        .await
        .expect("the fresh lineage still commits");
    let after = part.raft.metrics().borrow_watched().clone();
    assert_eq!(after.current_leader, Some(0));
    assert_eq!(after.vote.leader_id().term, own_term);
    part.raft.shutdown().await.ok();
}

/// #4854: the previous leader restarts as an empty receiver, and the new
/// leader's newest snapshot still names it as the only voter. Installed, it
/// would make the receiver elect itself beside the leader and refuse it.
#[tokio::test]
async fn an_empty_receiver_refuses_a_snapshot_that_names_it_the_only_voter() {
    use crate::oraft::{LogId, StoredMembership, Vote};

    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = RaftPartition::bootstrap_member(
        2,
        0,
        engine,
        Arc::new(crate::raft_net::NullTransport),
        None,
    )
    .await
    .expect("empty receiver");
    let snapshot_naming = |voter: u64| {
        let log_id = LogId::new(crate::oraft::leader_id(1, 2), 1);
        let voters = std::collections::BTreeSet::from([voter]);
        crate::raft_net::RaftRpcRequest::InstallSnapshot(
            openraft_legacy::network_v1::InstallSnapshotRequest {
                vote: Vote::new_committed(2, 1),
                meta: openraft_legacy::network_v1::SnapshotMeta {
                    last_log_id: Some(log_id),
                    last_membership: StoredMembership::new(
                        Some(log_id),
                        crate::oraft::Membership::new_with_defaults(vec![voters], []),
                    ),
                    snapshot_id: format!("names-{voter}"),
                },
                offset: 0,
                data: vec![0],
                done: false,
            },
        )
    };
    let refused = crate::raft_net::dispatch(&part.raft, snapshot_naming(2)).await;
    assert!(
        refused.is_err_and(|e| e.to_string().contains("only voter")),
        "a snapshot from before the hand-off is refused"
    );
    crate::raft_net::dispatch(&part.raft, snapshot_naming(1))
        .await
        .expect("a snapshot of the sender's own lineage is accepted");
    part.raft.shutdown().await.ok();
}

/// #4878: a member that takes part in a hand-off is one half of a joint
/// membership, so it is not the whole group and its first copy is not
/// complete. Only a member that is every half's only voter has nothing to
/// copy.
#[tokio::test]
async fn a_joint_hand_off_membership_does_not_complete_a_first_copy() {
    use openraft::raft::AppendEntriesRequest;

    use crate::oraft::{LogId, Membership, Vote};
    use crate::raft_net::{RaftRpcRequest, dispatch};

    const BUDGET: std::time::Duration = std::time::Duration::from_secs(10);
    let lid = |index: u64| LogId::new(crate::oraft::leader_id(1, 0), index);
    let membership = |index: u64, configs: &[u64]| Entry {
        log_id: lid(index),
        payload: EntryPayload::Membership(Membership::new_with_defaults(
            configs.iter().map(|&n| BTreeSet::from([n])).collect(),
            [],
        )),
    };
    // Node 1 starts empty and accepts `entries` from node 0, which announces
    // that it committed `commit`.
    let receive = |entries: Vec<Entry>, commit: Option<u64>| async move {
        let part = RaftPartition::bootstrap_member(
            1,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            Arc::new(NullTransport),
            None,
        )
        .await
        .expect("empty receiver");
        let req = RaftRpcRequest::AppendEntries(AppendEntriesRequest {
            vote: Vote::new_committed(1, 0),
            prev_log_id: None,
            entries,
            leader_commit: commit.map(lid),
        });
        let announced = RaftPartition::leader_commit_of(&req);
        let resp = dispatch(&part.raft, req).await.expect("accepted");
        part.observe_leader_commit(announced, &resp);
        part
    };
    // Node 1 must not campaign: that would change the leader it reports.
    super::partition::TEST_DISABLE_ELECTIONS.with(|f| f.set(true));

    // The hand-off's joint membership, with most of the log still missing.
    let joint = receive(vec![membership(0, &[1]), membership(1, &[1, 0])], Some(100)).await;
    let (_, partial) = joint.received_copy(BUDGET).await.expect("the core answers");
    assert_eq!(
        partial,
        Some(PartialCopy {
            of: Some(101),
            from: 0
        }),
        "one half of a joint membership is not the whole group"
    );
    joint.raft.shutdown().await.ok();

    // The same log cut before the joint entry: node 1 once was the only voter,
    // and that old membership is all it knows so far. That holds whether or
    // not node 0 announced a position yet.
    for (commit, of) in [(Some(100), Some(101)), (None, None)] {
        let prefix = receive(vec![membership(0, &[1])], commit).await;
        let (_, partial) = prefix
            .received_copy(BUDGET)
            .await
            .expect("the core answers");
        assert_eq!(
            partial,
            Some(PartialCopy { of, from: 0 }),
            "an old membership does not complete the copy"
        );
        // Nor does an election asked for there: node 1 does not lead from an
        // old membership (#5040).
        if of.is_some() {
            prefix.request_election_for_test();
            assert!(
                !prefix
                    .wait_for_self_leadership(std::time::Duration::from_secs(2))
                    .await
                    .expect("the core runs")
            );
            let (_, partial) = prefix
                .received_copy(BUDGET)
                .await
                .expect("the core answers");
            assert_eq!(partial.and_then(|p| p.of), of);
        }
        prefix.raft.shutdown().await.ok();
    }

    // A completed hand-off to node 1, which holds all that node 0 committed.
    let target = receive(
        vec![
            membership(0, &[0]),
            membership(1, &[0, 1]),
            membership(2, &[1]),
        ],
        Some(2),
    )
    .await;
    let (_, partial) = target
        .received_copy(BUDGET)
        .await
        .expect("the core answers");
    assert_eq!(partial, None, "the group's only voter has nothing to copy");
    target.raft.shutdown().await.ok();
    super::partition::TEST_DISABLE_ELECTIONS.with(|f| f.set(false));

    // A leader that formed its own group.
    let leader = RaftPartition::bootstrap_single(
        1,
        0,
        "http://self".into(),
        DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
    )
    .await
    .expect("bootstrap single-voter raft");
    let (_, partial) = leader
        .received_copy(BUDGET)
        .await
        .expect("the core answers");
    assert_eq!(partial, None, "a sole leader has nothing to copy");
    leader.raft.shutdown().await.ok();
}

/// #4878: a member that received all of its first copy but stopped before it
/// applied it holds only what it applied, so its copy is partial again.
#[tokio::test]
async fn a_member_stopped_before_it_applied_its_first_copy_holds_part_of_it() {
    use openraft::raft::AppendEntriesRequest;

    use crate::oraft::{LogId, Membership, Vote};
    use crate::raft_net::{RaftRpcRequest, dispatch};

    const BUDGET: std::time::Duration = std::time::Duration::from_secs(10);
    let lid = |index: u64| LogId::new(crate::oraft::leader_id(1, 0), index);
    let entry = |index: u64| Entry {
        log_id: lid(index),
        payload: match index {
            0 => EntryPayload::Membership(Membership::new_with_defaults(
                vec![BTreeSet::from([0])],
                [],
            )),
            _ => EntryPayload::Blank,
        },
    };
    // It receives 100 entries and applies `applied` of them before it stops.
    for (applied, partial_of) in [(50, Some(100)), (100, None)] {
        let part = RaftPartition::bootstrap_member(
            1,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            Arc::new(NullTransport),
            None,
        )
        .await
        .expect("empty receiver");
        // Node 0 has committed 100 entries. The core hears so only of the first
        // `applied` and so applies no more, as if it stopped too early.
        for (from, to, commit) in [(0, applied, Some(lid(applied - 1))), (applied, 100, None)] {
            let req = RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: (from > 0).then(|| lid(from - 1)),
                entries: (from..to).map(entry).collect(),
                leader_commit: commit,
            });
            let announced = commit.map(|_| LeaderCommit {
                entries: 100,
                own_term: true,
            });
            let resp = dispatch(&part.raft, req).await.expect("accepted");
            part.observe_leader_commit(announced, &resp);
        }
        part.raft
            .wait(Some(BUDGET))
            .metrics(|m| m.last_applied == Some(lid(applied - 1)), "applied")
            .await
            .expect("applied");
        assert_eq!(
            part.received_copy(BUDGET).await.expect("the core answers"),
            (Some(lid(99)), None),
            "a running member can still apply what it received"
        );

        part.raft.shutdown().await.expect("stops");
        assert_eq!(
            part.received_copy(BUDGET).await.expect("it stopped"),
            (
                Some(lid(applied - 1)),
                partial_of.map(|of| PartialCopy {
                    of: Some(of),
                    from: 0
                })
            ),
            "a stopped member holds what it applied"
        );
    }
}

/// #4854 review: the recovery supervisor refreshes snapshots partition by
/// partition, so one stalled core must not keep it from the next partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refreshing_a_snapshot_behind_a_stalled_core_is_bounded() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = RaftPartition::bootstrap_member(
        2,
        0,
        engine,
        Arc::new(crate::raft_net::NullTransport),
        None,
    )
    .await
    .expect("member");
    let (resume, stalled) = std::sync::mpsc::channel::<()>();
    let (entered, core_stalled) = tokio::sync::oneshot::channel();
    part.raft
        .external_request(move |_| {
            entered.send(()).ok();
            stalled.recv().ok();
        })
        .await
        .expect("the core runs");
    core_stalled.await.expect("the core is stalled");
    let refreshed = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        part.refresh_superseded_snapshot(std::time::Duration::from_millis(50)),
    )
    .await;
    // Before the assertion, so a failure does not leave the core blocked.
    resume.send(()).expect("the core still waits");
    refreshed.expect("the refresh gives up within its budget");
    part.raft.shutdown().await.ok();
}

/// #4105: an interrupted same-lineage hand-off survives a restart from a
/// snapshot. The departing leader (node 1) hands the group to node 0
/// (`change_voters_to([0])`): node 0 commits the joint configuration, which a
/// snapshot then covers (the log below it is purged, so after a restart the
/// committed membership comes from snapshot recovery), and appends the final
/// `[0]` entry but does not see it commit. Node 0 restarts. Its effective
/// voters are now `[0]` alone, yet the departing leader is a voter of the
/// committed membership, so the lineage guard must still accept its
/// AppendEntries and let the hand-off commit. A node outside the committed
/// membership is still refused.
#[tokio::test]
async fn interrupted_hand_off_commits_after_a_restart_from_snapshot() {
    use openraft::raft::AppendEntriesRequest;

    use crate::oraft::{Entry, EntryPayload, LogId, Membership, Vote};
    use crate::raft_net::{RaftRpcRequest, RaftRpcResponse, dispatch};

    const TERM: u64 = 3;
    let lid = |index: u64| LogId::new(crate::oraft::leader_id(TERM, 1), index);
    let nodes: BTreeMap<NodeId, BasicNode> = [0u64, 1, 2]
        .into_iter()
        .map(|n| (n, BasicNode::new(format!("http://node-{n}"))))
        .collect();
    let membership = |configs: Vec<Vec<NodeId>>| {
        Membership::new(
            configs
                .into_iter()
                .map(|c| c.into_iter().collect())
                .collect(),
            nodes.clone(),
        )
        .expect("every voter has a node")
    };
    let entry = |index: u64, payload: EntryPayload| Entry {
        log_id: lid(index),
        payload,
    };
    // Elections are disabled below, so node 0 cannot elect itself and commit
    // the final entry early.
    let send = |raft: crate::oraft::Raft,
                sender: NodeId,
                prev: Option<u64>,
                entries: Vec<Entry>,
                commit: Option<u64>| async move {
        // Node 1 leads in the term of its entries throughout. A leader of a
        // newer term would send an entry of its own after them (#5131).
        let term = if sender == 1 { TERM } else { TERM + 1 };
        let req = AppendEntriesRequest {
            vote: Vote::new_committed(term, sender),
            prev_log_id: prev.map(lid),
            entries,
            leader_commit: commit.map(lid),
        };
        dispatch(&raft, RaftRpcRequest::AppendEntries(req)).await
    };
    let committed_voters = |raft: crate::oraft::Raft| async move {
        raft.with_raft_state(|s| {
            s.membership_state
                .committed()
                .membership()
                .voter_ids()
                .collect::<Vec<_>>()
        })
        .await
        .expect("read raft state")
    };
    let boot = |dir: std::path::PathBuf| {
        RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            Arc::new(NullTransport),
            Some(dir),
        )
    };
    let log_dir = unique_log_dir("handoff-restart");
    // A sole effective voter `[0]` would elect itself at once and commit the
    // final entry before the assertions; disable elections from construction
    // for both boots (the test runs on a current-thread runtime).
    super::partition::TEST_DISABLE_ELECTIONS.with(|f| f.set(true));

    // Boot 1: node 0 follows node 1's group, commits the joint configuration
    // of the hand-off, snapshots it, and appends the final `[0]` entry
    // without seeing it commit.
    {
        let part = boot(log_dir.clone()).await.expect("boot node 0");
        let res = send(
            part.raft.clone(),
            1,
            None,
            vec![
                entry(0, EntryPayload::Membership(membership(vec![vec![1, 0]]))),
                entry(1, EntryPayload::Blank),
                entry(
                    2,
                    EntryPayload::Membership(membership(vec![vec![1, 0], vec![0]])),
                ),
            ],
            Some(2),
        )
        .await;
        assert!(
            matches!(res, Ok(RaftRpcResponse::AppendEntries(ref r)) if *r == crate::raft_net::AppendEntriesResponse::Success),
            "node 0 follows the group (got {res:?})"
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while part
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|l| l.index)
            != Some(2)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "apply the joint config"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        part.raft
            .trigger()
            .snapshot()
            .await
            .expect("trigger snapshot");
        while part
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .map(|l| l.index)
            != Some(2)
        {
            assert!(std::time::Instant::now() < deadline, "build the snapshot");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        part.raft
            .trigger()
            .purge_log(2)
            .await
            .expect("trigger purge");
        while part.raft.metrics().borrow_watched().purged.map(|l| l.index) != Some(2) {
            assert!(std::time::Instant::now() < deadline, "purge the log");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let res = send(
            part.raft.clone(),
            1,
            Some(2),
            vec![entry(
                3,
                EntryPayload::Membership(membership(vec![vec![0]])),
            )],
            Some(2),
        )
        .await;
        assert!(
            matches!(res, Ok(RaftRpcResponse::AppendEntries(ref r)) if *r == crate::raft_net::AppendEntriesResponse::Success),
            "node 0 appends the final hand-off entry (got {res:?})"
        );
        part.raft.shutdown().await.expect("clean shutdown");
    }

    // Boot 2: the committed membership is rebuilt from the snapshot, the
    // effective one from the uncommitted log tail.
    let part = boot(log_dir.clone()).await.expect("restart node 0");
    assert_eq!(
        part.effective_voter_ids().await.expect("effective voters"),
        vec![0],
        "the uncommitted final entry is the effective membership"
    );
    assert_eq!(
        committed_voters(part.raft.clone()).await,
        vec![0, 1],
        "the snapshot's joint configuration is the committed membership"
    );

    // A node outside the committed membership is refused.
    let res = send(part.raft.clone(), 2, Some(3), Vec::new(), Some(3)).await;
    assert!(res.is_err(), "node 2 leads another lineage (got {res:?})");

    // The departing leader is accepted and the hand-off commits.
    let res = send(part.raft.clone(), 1, Some(3), Vec::new(), Some(3)).await;
    assert!(
        matches!(res, Ok(RaftRpcResponse::AppendEntries(ref r)) if *r == crate::raft_net::AppendEntriesResponse::Success),
        "the departing leader's AppendEntries is accepted (got {res:?})"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while committed_voters(part.raft.clone()).await != vec![0] {
        assert!(std::time::Instant::now() < deadline, "the hand-off commits");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    part.raft.shutdown().await.ok();
    super::partition::TEST_DISABLE_ELECTIONS.with(|f| f.set(false));
    let _ = std::fs::remove_dir_all(&log_dir);
}

/// #3590: a held member refuses every proposal with the retryable
/// `ProposeError::Leader` (nothing reaches the log), and accepts again
/// once released.
#[tokio::test]
async fn held_proposals_are_refused_until_released() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
        .await
        .expect("bootstrap single-voter raft");
    part.hold_proposals();
    let before = part.raft.metrics().borrow_watched().last_log_index;
    assert!(matches!(
        part.propose_result(wait_process_command(), 1).await,
        Err(ProposeError::Leader)
    ));
    assert_eq!(part.raft.metrics().borrow_watched().last_log_index, before);
    part.release_proposals();
    part.propose(wait_process_command(), 2)
        .await
        .expect("released member accepts proposals");
}

/// Waits for a fresh single-voter group's own entries (membership at index 0,
/// the leader's blank at index 1), so a later log index is a proposal's.
async fn await_leader_blank_applied(part: &RaftPartition) {
    assert!(
        wait_until(5_000, || part
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .is_some_and(|id| id.index >= 1))
        .await,
        "the leader's blank entry applied"
    );
}

/// #4312 review: publishing a held member whose core has stopped fails, so the
/// caller cannot report it as hosted. A member a pending adoption suspends
/// stops on purpose: publishing it succeeds, still closed.
#[tokio::test]
async fn publishing_a_stopped_held_member_fails_unless_it_is_suspended() {
    for suspend in [false, true] {
        let held = RaftPartition::bootstrap_member_held(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            Arc::new(crate::raft_net::LocalCluster::default()),
            None,
        )
        .await
        .expect("boot held");
        held.raft.shutdown().await.expect("the core stops");
        let mut registered = None;
        let published = held.publish(|p| registered = Some(p), || suspend).await;
        let part = registered.expect("registered either way");
        assert_eq!(published.is_ok(), suspend);
        assert_eq!(part.is_suspended(), suspend);
        drop(published);
        drop(part.retire().await.expect("retires"));
    }
}

/// #4312: a suspended member refuses proposals and no release reopens it.
#[tokio::test]
async fn no_release_reopens_a_suspended_member() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine)
        .await
        .expect("bootstrap single-voter raft");
    await_leader_blank_applied(&part).await;
    assert!(!part.is_suspended());
    part.suspend().await.expect("the core stops");
    assert!(part.is_shutdown());
    part.release_proposals();
    part.release_outbound().await.expect("no-op");
    assert!(part.is_suspended());
    assert!(part.proposals_held());
    assert!(!part.outbound_released());
    let before = part.raft.metrics().borrow_watched().last_log_index;
    assert!(matches!(
        part.propose_result(wait_process_command(), 1).await,
        Err(ProposeError::Leader)
    ));
    assert_eq!(part.raft.metrics().borrow_watched().last_log_index, before);
    drop(part.retire().await.expect("a suspended member retires"));
}

/// Parks `raft`'s core inside its own task until the returned sender fires, so
/// everything sent to it meanwhile stays queued.
async fn park_core(raft: &crate::oraft::Raft) -> std::sync::mpsc::Sender<()> {
    let (unpark, parked) = std::sync::mpsc::channel::<()>();
    let (entered_tx, entered) = tokio::sync::oneshot::channel::<()>();
    raft.external_request(move |_| {
        // `block_in_place` hands this worker's queued tasks to another one.
        tokio::task::block_in_place(|| {
            let _ = entered_tx.send(());
            let _ = parked.recv();
        });
    })
    .await
    .expect("the core runs");
    entered.await.expect("the core is parked");
    unpark
}

/// Suspends `part` while its core is parked, unparks it, and asserts that
/// nothing about the member changes once the suspension has returned.
async fn assert_suspension_freezes(part: &Arc<RaftPartition>, unpark: std::sync::mpsc::Sender<()>) {
    let suspending = part.clone();
    let suspension = tokio::spawn(async move { suspending.suspend().await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        !suspension.is_finished(),
        "a suspension waits for work already inside the core"
    );
    let _ = unpark.send(());
    suspension.await.expect("join").expect("the core stops");
    let frozen = part.raft.metrics().borrow_watched().clone();
    assert_eq!(frozen.state, openraft::ServerState::Shutdown);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(*part.raft.metrics().borrow_watched(), frozen);
}

/// #4312 review: a client write already queued INSIDE the Raft core when the
/// member is suspended cannot commit once the suspension returned. Red before
/// the fix: the suspension only closed the gates, and the sole voter then
/// committed the write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_queued_inside_the_core_cannot_commit_after_a_suspension() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = Arc::new(
        RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine)
            .await
            .expect("bootstrap single-voter raft"),
    );
    await_leader_blank_applied(&part).await;
    let unpark = park_core(&part.raft).await;
    let batch = ReplicatedBatch::new(vec![ReplicatedCommand::new(wait_process_command(), 1)]);
    part.raft
        .client_write_ff(batch, None)
        .await
        .expect("queued");
    assert_suspension_freezes(&part, unpark).await;
}

/// #4312 review: a granted vote that passed the outbound gate before the
/// suspension and is queued inside the core elects nobody once the suspension
/// returned. Red before the fix: the parked candidate won with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quorum_reply_queued_inside_the_core_is_not_consumed_after_a_suspension() {
    /// Grants every vote, but only once the candidate's core is parked.
    struct GrantsWhenParked {
        candidate: std::sync::OnceLock<crate::oraft::Raft>,
        parked: tokio::sync::mpsc::UnboundedSender<std::sync::mpsc::Sender<()>>,
    }
    impl RaftTransport for GrantsWhenParked {
        fn send<'a>(
            &'a self,
            _target: NodeId,
            _partition: u64,
            req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            Box::pin(async move {
                let crate::raft_net::RaftRpcRequest::Vote(req) = req else {
                    return Err(crate::raft_net::TransportError("votes only".into()));
                };
                let raft = self.candidate.get().expect("candidate booted");
                let _ = self.parked.send(park_core(raft).await);
                Ok(crate::raft_net::RaftRpcResponse::Vote(
                    openraft::raft::VoteResponse {
                        vote: req.vote,
                        vote_granted: true,
                        last_log_id: None,
                    },
                ))
            })
        }
    }
    let (parked_tx, mut parked) = tokio::sync::mpsc::unbounded_channel();
    let transport = Arc::new(GrantsWhenParked {
        candidate: std::sync::OnceLock::new(),
        parked: parked_tx,
    });
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let candidate = Arc::new(
        RaftPartition::bootstrap_member(0, 0, engine, transport.clone(), None)
            .await
            .expect("boot candidate"),
    );
    transport.candidate.set(candidate.raft.clone()).ok();
    let members = [0, 1]
        .into_iter()
        .map(|n| (n, BasicNode::new(format!("local-{n}"))))
        .collect();
    candidate.initialize(members).await.expect("form group");
    let unpark = tokio::time::timeout(std::time::Duration::from_secs(30), parked.recv())
        .await
        .expect("the candidate campaigns")
        .expect("parked");
    // Let the granted vote reach the parked core's queue.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_suspension_freezes(&candidate, unpark).await;
}

/// #4312: a submission already queued when the hold lands never reaches the
/// log. Red before the fix: the hold was only checked before the enqueue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_submission_queued_before_the_hold_is_refused() {
    refuses_a_submission_queued_before_the_hold(true).await;
}

/// The same with the core still running and leading, so only the batcher's own
/// hold check can refuse the submission.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_submission_queued_before_a_hold_on_a_live_leader_is_refused() {
    refuses_a_submission_queued_before_the_hold(false).await;
}

async fn refuses_a_submission_queued_before_the_hold(suspend: bool) {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = Arc::new(
        RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
            .await
            .expect("bootstrap single-voter raft"),
    );
    await_leader_blank_applied(&part).await;
    let before = part.raft.metrics().borrow_watched().last_log_index;
    let (unstall_tx, unstall_rx) = std::sync::mpsc::channel::<()>();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let stalled = engine.clone();
    let stall = tokio::spawn(async move {
        stalled
            .with(move |_| {
                let _ = started_tx.send(());
                let _ = unstall_rx.recv();
            })
            .await
    });
    started_rx.await.expect("the engine actor is stalled");
    let proposer = part.clone();
    let queued =
        tokio::spawn(async move { proposer.propose_result(wait_process_command(), 1).await });
    // The batcher reads the stalled engine before it writes the entry.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(part.raft.metrics().borrow_watched().last_log_index, before);
    if suspend {
        part.suspend().await.expect("the core stops");
    } else {
        part.hold_proposals();
    }
    let _ = unstall_tx.send(());
    stall.await.ok();
    assert!(matches!(
        queued.await.expect("proposer"),
        Err(ProposeError::Leader)
    ));
    assert_eq!(part.raft.metrics().borrow_watched().last_log_index, before);
}

/// #4312: a vote or acknowledgement that arrives after the gate closed is
/// not delivered, so an RPC in flight at a suspension completes no quorum.
#[tokio::test]
async fn a_reply_that_lands_after_the_gate_closes_is_withheld() {
    use openraft::network::{RPCOption, RaftNetworkFactory, v2::RaftNetworkV2};
    struct ClosesGate(Arc<AtomicBool>);
    impl RaftTransport for ClosesGate {
        fn send<'a>(
            &'a self,
            _target: NodeId,
            _partition: u64,
            _req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            self.0.store(false, Ordering::SeqCst);
            Box::pin(async {
                Ok(crate::raft_net::RaftRpcResponse::Vote(
                    openraft::raft::VoteResponse {
                        vote: crate::oraft::Vote::new(1, 0),
                        vote_granted: true,
                        last_log_id: None,
                    },
                ))
            })
        }
    }
    let gate = Arc::new(AtomicBool::new(true));
    let mut network = crate::raft_net::PartitionNetwork::with_outbound_gate(
        Arc::new(ClosesGate(gate.clone())),
        0,
        Arc::new(crate::raft_net::SnapshotSendProgress::default()),
        gate.clone(),
    );
    let mut conn = network.new_client(1, &BasicNode::new("local-1")).await;
    let reply = conn.vote(
        openraft::raft::VoteRequest::new(crate::oraft::Vote::new(1, 0), None),
        RPCOption::new(std::time::Duration::from_secs(1)),
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), reply)
            .await
            .is_err(),
        "the granted vote is withheld"
    );
    assert!(!gate.load(Ordering::SeqCst));
}

/// #4104: the latest RPC of any connection to a target decides whether it is
/// failing, per target, whatever it acknowledged before.
#[tokio::test]
async fn the_latest_rpc_decides_whether_a_target_is_failing() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use openraft::network::{RPCOption, RaftNetworkFactory, v2::RaftNetworkV2};

    struct Refusing(Arc<AtomicBool>);
    impl crate::raft_net::RaftTransport for Refusing {
        fn send<'a>(
            &'a self,
            target: NodeId,
            _partition: u64,
            _req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            let refused = target == 1 && self.0.load(Ordering::SeqCst);
            Box::pin(async move {
                if refused {
                    return Err(crate::raft_net::TransportError("refused".into()));
                }
                Ok(crate::raft_net::RaftRpcResponse::Vote(
                    openraft::raft::VoteResponse {
                        vote: crate::oraft::Vote::new(1, 0),
                        vote_granted: true,
                        last_log_id: None,
                    },
                ))
            })
        }
    }
    let refusing = Arc::new(AtomicBool::new(false));
    let mut network = crate::raft_net::PartitionNetwork::new(
        Arc::new(Refusing(refusing.clone())),
        0,
        Arc::default(),
    );
    let failed = network.failed_targets();
    assert!(!failed.contains(1), "nothing was sent");
    for refuse in [false, true, false, true] {
        refusing.store(refuse, Ordering::SeqCst);
        for target in [1, 2] {
            let mut conn = network.new_client(target, &BasicNode::new("local")).await;
            let reply = conn
                .vote(
                    openraft::raft::VoteRequest::new(crate::oraft::Vote::new(1, 0), None),
                    RPCOption::new(std::time::Duration::from_secs(1)),
                )
                .await;
            assert_eq!(reply.is_err(), refuse && target == 1);
        }
        assert_eq!(failed.contains(1), refuse);
        assert!(!failed.contains(2), "targets are independent");
    }
}

/// #3772 review: a held member refuses a cascading proposal (one the
/// batcher stamps through the engine actor) WITHOUT awaiting the actor, so a
/// stalled actor cannot delay the refusal. Red before the fix: the
/// `CancelInstance` waited on the stalled actor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_cascading_proposal_is_refused_without_awaiting_the_engine() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
        .await
        .expect("bootstrap single-voter raft");
    part.hold_proposals();
    let (unstall_tx, unstall_rx) = std::sync::mpsc::channel::<()>();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let stalled = engine.clone();
    let stall = tokio::spawn(async move {
        stalled
            .with(move |_| {
                let _ = started_tx.send(());
                let _ = unstall_rx.recv();
            })
            .await
    });
    started_rx.await.expect("the engine actor is stalled");
    let res = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        part.propose_result(Command::cancel_instance(1), 1),
    )
    .await;
    let _ = unstall_tx.send(());
    stall.await.ok();
    assert!(
        matches!(res, Ok(Err(ProposeError::Leader))),
        "held cascading proposal refused promptly (got {res:?})"
    );
    part.release_proposals();
}

/// #3772: the hold covers INTERNAL proposers too. A held leader's orphan
/// drainer submits to the batcher directly, so it must be refused at the
/// shared submission boundary; its report survives the hold and is
/// quarantined after the release. Red before the fix: the quarantine
/// committed while the member was held.
#[tokio::test]
async fn held_member_never_commits_an_orphan_quarantine_until_released() {
    let store_dir = unique_log_dir("3772-spill");
    std::fs::create_dir_all(&store_dir).expect("store dir");
    let store_path = store_dir.join("var-spill.sqlite");
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let path = store_path.clone();
    engine
        .with(move |j| {
            let store = nano_server_storage::varspill::VarSpillStore::open(Some(&path))
                .expect("open spill store");
            j.set_spill(Arc::new(store), 0);
            j.set_replicated_apply(true);
        })
        .await;
    let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
        .await
        .expect("bootstrap single-voter raft");
    part.propose(wait_process_command(), 1)
        .await
        .expect("deploy");
    let variables = std::iter::once((
        "data".to_string(),
        nanobpmn_engine_core::Value::Str("payload".to_string()),
    ))
    .collect();
    let key = part
        .propose(
            Command::CreateInstance {
                process_id: "w".into(),
                variables,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: None,
                version: None,
            },
            2,
        )
        .await
        .expect("create")
        .iter()
        .find_map(|e| e.instance_key())
        .expect("instance key");
    // Lose the instance's spill row: a definitive off-heap orphan.
    engine
        .with(move |j| {
            j.force_spill_scan();
            assert!(j.engine().is_variables_spilled(key), "spilled");
        })
        .await;
    nano_server_storage::varspill::VarSpillStore::open(Some(&store_path))
        .expect("reopen store")
        .forget(&[key])
        .expect("drop the row");

    part.hold_proposals();
    let before = part.raft.metrics().borrow_watched().last_log_index;
    let kind = nanobpmn_engine_core::OrphanKind::Resident;
    // The report reaches the leader's drainer through the journal's sink.
    engine
        .with(move |j| {
            j.orphan_inbox().record(key, kind);
            assert_eq!(j.drain_orphan_backlog(), 1, "handed to the drainer");
        })
        .await;
    // And the proposer itself, run to completion while held, is refused.
    let epoch = engine.lifecycle_epoch();
    assert!(super::orphan::propose_orphan(part.batcher(), &engine, epoch, key, kind).await);
    let losses = || async {
        engine
            .with(|j| {
                j.incidents()
                    .into_iter()
                    .filter(|i| i.kind == nanobpmn_engine_core::IncidentKind::VariablesLost)
                    .count()
            })
            .await
    };
    assert_eq!(losses().await, 0, "no quarantine applied while held");
    assert_eq!(
        part.raft.metrics().borrow_watched().last_log_index,
        before,
        "nothing entered a held member's log"
    );

    part.release_proposals();
    let mut landed = 0;
    for _ in 0..500 {
        landed = losses().await;
        if landed > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(landed, 1, "the report is quarantined after the release");
    part.raft.shutdown().await.expect("clean shutdown");
    let _ = std::fs::remove_dir_all(&store_dir);
}

/// #3519 review: an unreachable (unlinked) voter must never turn an
/// attributed command into an unchecked one. With the enforcement policy in
/// force and one voter that does not answer `caller-attribution-v1`, the
/// leader keeps the caller: an ungranted caller is refused by the engine and
/// a granted one succeeds. Goes through the propose batcher, not the gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enforced_policy_keeps_the_caller_when_a_voter_is_unlinked() {
    use nanobpmn_engine_core::CallerClaims;
    use nanobpmn_engine_core::identity::{
        AuthorizationResourceType, AuthorizationSpec, IdentityCommand, IdentityInitialization,
        OwnerType, PermissionType, ResourceMatcher, authz::AuthorizationPolicy,
    };
    let cluster = crate::raft_net::LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
        inner: cluster.clone(),
        legacy: 2,
        feature: nano_falcon_protocol::cluster_join::FEATURE_CALLER_ATTRIBUTION,
    });
    let mut parts = Vec::new();
    for id in 0u64..3 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let p = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), None)
            .await
            .expect("boot member");
        cluster.register(0, id, p.raft.clone());
        parts.push(p);
    }
    let mut members = BTreeMap::new();
    for id in 0u64..3 {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await
    );
    let identity = |command| Command::Identity {
        command,
        local_users_enabled: false,
        stamp_revisions: true,
    };
    for command in [
        IdentityCommand::Initialize(IdentityInitialization::default()),
        IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "bob".into(),
            resource_type: AuthorizationResourceType::Resource,
            resource: ResourceMatcher::Any,
            permissions: [PermissionType::Create].into_iter().collect(),
        }),
        IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }),
    ] {
        parts[0]
            .propose(identity(command), 1_000)
            .await
            .expect("identity set-up");
    }
    let alice = crate::caller::scope(
        Some(CallerClaims::user("alice")),
        parts[0].propose(deploy_command(), 2_000),
    )
    .await;
    assert!(
        !matches!(&alice, Ok(events) if events.iter().any(|e| matches!(e, Event::ProcessDeployed { .. }))),
        "an ungranted caller is refused, never stripped and run unchecked: {alice:?}"
    );
    let bob = crate::caller::scope(
        Some(CallerClaims::user("bob")),
        parts[0].propose(deploy_command(), 3_000),
    )
    .await
    .expect("a granted caller succeeds");
    assert!(
        bob.iter()
            .any(|e| matches!(e, Event::ProcessDeployed { .. })),
        "a granted caller deploys: {bob:?}"
    );
    for p in &parts {
        p.raft.shutdown().await.ok();
    }
}

/// #3519 review, the policy-off half: the leader still strips the caller
/// while a voter lacks `caller-attribution-v1`, as before (rolling upgrades
/// need it), so no replica journals a `CallerAttributed` record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn policy_off_still_strips_the_caller_for_a_voter_without_the_capability() {
    use crate::raft_net::LocalCluster;
    let cluster = LocalCluster::default();
    let lacking: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
        inner: cluster.clone(),
        legacy: 2,
        feature: nano_falcon_protocol::cluster_join::FEATURE_CALLER_ATTRIBUTION,
    });
    let attributed = attributed_deploy_on_group(cluster, lacking).await;
    assert!(
        attributed.iter().all(|n| *n == 0),
        "policy off: the caller is stripped on every replica: {attributed:?}"
    );
}
