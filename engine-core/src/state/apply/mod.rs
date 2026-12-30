//! The applier: the sole mutator of [`State`].
//!
//! [`apply`] mutates [`State`] purely as a function of an [`Event`]. Keeping
//! every mutation here is what makes the engine deterministic and replayable:
//! replaying the same events over a fresh [`State`] reconstructs it exactly.
//! This half of the `state` module may reference [`crate::event`]; the
//! data-model half ([`super::types`]) must not.
//!
//! [`apply`] itself is a thin dispatcher: it matches each [`Event`] to its
//! family and delegates to a per-family applier, one module per family
//! (`element`, `instance`, `job`, `user_task`, `timer`, `subscription`,
//! `process`, `resource`). Each `Event::Variant` arm lives verbatim in its
//! family's `apply_<family>` function; the dispatcher's match stays exhaustive
//! so a new variant cannot be silently dropped.

mod element;
mod instance;
pub mod staged_output;
pub(crate) use instance::settled_orphan_episode;
mod job;
mod process;
mod resource;
mod subscription;
mod timer;
mod user_task;

use crate::event::Event;
use crate::identity::IdentityApply;
use crate::state::types::State;

/// Empties the install staging buffer (#2387) and its bookkeeping.
fn clear_staged_install(state: &mut State) {
    state.staged_deployment_install.clear();
    state.staged_deployment_install_unit = 0;
    state.staged_deployment_install_seq = 0;
    state.staged_deployment_install_bytes = 0;
    state.staged_deployment_install_marked = false;
    state.staged_deployment_install_fragment.clear();
}

/// Applies a single [`Event`] to [`State`]. This is the sole mutator of engine
/// state; the processor never mutates [`State`] directly.
pub fn apply(state: &mut State, event: &Event) {
    let _ = apply_reporting(state, event);
}

/// [`apply`], reporting how an [`Event::IdentityChanged`] folded (#3053):
/// [`IdentityApply::Incomplete`] for a whole-state sync that refused an
/// entity, so an install can tell its deliverer the sync is still owed.
/// Every other event reports [`IdentityApply::Applied`].
pub fn apply_reporting(state: &mut State, event: &Event) -> IdentityApply {
    let mut outcome = IdentityApply::Applied;
    // #2906: one-way script-tool fence, from a deployed OR staged record.
    state.adhoc_script_tools_latched |= event.carries_adhoc_script_tools();
    match event {
        Event::ProcessDeployed { process, .. } => {
            // #2751: one-way, a deleted definition stays in retained data.
            state.receive_task_latched |= process.carries_receive_task();
            process::apply_process(state, event)
        }
        Event::DeploymentCreated { .. } | Event::ProcessDefinitionSuspensionChanged { .. } => {
            process::apply_process(state, event)
        }
        Event::ResourceDeleted { .. } => resource::apply_resource_deleted(state, event),
        Event::FanoutContinuationRecorded {
            key, continuation, ..
        } => {
            // #3558: one-way fence for a forced teardown continuation,
            // whose `forced` flag a pre-#3049 reader would drop, and for a
            // deferred-start drain an older reader cannot decode (#3645).
            state.fanout_teardown_latched |= continuation.requires_teardown_capability();
            let previous = state.pending_fanouts.insert(*key, continuation.clone());
            if let Some(previous) = &previous {
                crate::state::types::index_scope_teardown(
                    &mut state.scope_teardown_announced,
                    &mut state.scope_teardown_targets,
                    previous,
                    false,
                );
            }
            crate::state::types::index_scope_teardown(
                &mut state.scope_teardown_announced,
                &mut state.scope_teardown_targets,
                continuation,
                true,
            );
            if let Some(crate::state::FanoutContinuation::DeferredStartDrain {
                process_id,
                correlation_key,
                ..
            }) = previous
            {
                state
                    .deferred_start_drains
                    .remove(&(process_id, correlation_key));
            }
            if let crate::state::FanoutContinuation::DeferredStartDrain {
                process_id,
                correlation_key,
                ..
            } = continuation
            {
                state
                    .deferred_start_drains
                    .insert((process_id.clone(), correlation_key.clone()), *key);
            }
            state.fanout_continuations_latched = true;
        }
        Event::EnforcementPolicyFenced { .. } => {
            state.enforcement_policy_fenced = true;
        }
        Event::ScopeTeardownStaged { .. } => {
            state.scope_teardown_staged = true;
        }
        Event::FanoutTeardownForced { .. } => {
            state.fanout_teardown_latched = true;
            state.fanout_teardown_fenced = true;
        }
        Event::FanoutContinuationCleared { key, .. } => {
            let removed = state.pending_fanouts.remove(key);
            if let Some(removed) = &removed {
                crate::state::types::index_scope_teardown(
                    &mut state.scope_teardown_announced,
                    &mut state.scope_teardown_targets,
                    removed,
                    false,
                );
            }
            if let Some(crate::state::FanoutContinuation::DeferredStartDrain {
                process_id,
                correlation_key,
                ..
            }) = removed
            {
                state
                    .deferred_start_drains
                    .remove(&(process_id, correlation_key));
            }
        }
        Event::ResourceDeletionFenceChanged {
            resource_key,
            fenced,
            attempt,
            ..
        } => resource::apply_resource_deletion_fence(state, *resource_key, *fenced, *attempt),
        Event::ResourceDeletionFenceReleasedThrough {
            resource_key,
            through,
            ..
        } => resource::apply_resource_deletion_fence_through(state, *resource_key, *through),
        Event::ResourceDeletionReleaseQueued {
            resource_key,
            target,
            through,
            tombstone,
            drain,
            ..
        } => {
            // #3209: a drain-stamped owed copy latches the drain requirement
            // even where this partition deleted immediately.
            if *drain {
                state.resource_deletion_drain_used = true;
            }
            resource::apply_release_queued(state, *resource_key, *target, *through, *tombstone)
        }
        Event::ResourceDeletionReleaseAcked {
            resource_key,
            target,
            through,
            tombstone,
            ..
        } => resource::apply_release_acked(state, *resource_key, *target, *through, *tombstone),
        Event::HistoryCleanupDeferral {
            resource_key,
            pending,
            operation_reference,
            ..
        } => {
            state.resource_deletion_deferred_history_used = true;
            if *pending {
                state.deferred_history_cleanups.insert(*resource_key);
                match operation_reference {
                    Some(r) => {
                        state
                            .deferred_history_cleanup_references
                            .insert(*resource_key, *r);
                    }
                    None => {
                        state
                            .deferred_history_cleanup_references
                            .remove(resource_key);
                    }
                }
            } else {
                state.deferred_history_cleanups.remove(resource_key);
                state
                    .deferred_history_cleanup_references
                    .remove(resource_key);
            }
        }
        Event::ResourceDeletionDraining {
            resource_key,
            kind,
            delete_history,
            ..
        } => {
            // Zeebe `DRAINING` unsubscribes the definition's start events:
            // a draining definition starts no instance by timer or message.
            let key = *resource_key;
            state
                .start_timers
                .retain(|_, t| t.process_definition_key != key);
            state
                .message_start_subscriptions
                .retain(|_, s| s.process_definition_key != key);
            state.resource_deletion_drain_used = true;
            // The decided drain supersedes the attempt's start fence (it
            // refuses new instances on its own), so no recovery ever aborts
            // a decided deletion as an orphaned attempt.
            state.deletion_fenced_resources.remove(&key);
            state.deletion_fence_attempt.remove(&key);
            state.draining_resource_deletions.insert(
                *resource_key,
                crate::engine::resource_deletion::DrainingDeletion {
                    kind: *kind,
                    delete_history: *delete_history,
                },
            );
        }
        Event::DecisionRequirementsDeployed { .. }
        | Event::DecisionDeployed { .. }
        | Event::FormDeployed { .. }
        | Event::GenericResourceDeployed { .. }
        | Event::DecisionEvaluated { .. }
        | Event::DecisionInstanceDeleted { .. }
        | Event::ProcessInstanceHistoryDeleted { .. }
        | Event::ClusterVariableCreated { .. }
        | Event::ClusterVariableUpdated { .. }
        | Event::ClusterVariableDeleted { .. }
        | Event::GlobalTaskListenerCreated { .. }
        | Event::GlobalTaskListenerUpdated { .. }
        | Event::GlobalTaskListenerDeleted { .. }
        | Event::DistributionAcknowledged { .. } => resource::apply_resource(state, event),
        // A journal fence only (#3606): the requirement it marks is derived
        // from the revision counters the next record advances.
        Event::ConfigDistributionActivated { .. } => {}
        Event::IdentityChanged { record, revision } => {
            // Latch (#2701): a create-then-delete nets `identity` back to
            // unused, but a snapshot retained in between still holds it.
            state.staged_identity_ever_used = true;
            // #2803: one-way revision fence for snapshot peers.
            state.identity_revision_latched |= *revision != 0 || record.carries_identity_revision();
            // #2827: one-way policy fence (the policy itself only joins).
            state.enforcement_policy_latched |= record.carries_enforcement_policy();
            outcome = state.identity.apply_outcome(record, *revision);
        }
        // A pure journal-order marker (#2114): the child instance and its
        // variables are materialised by the later `ProcessInstanceCreated`.
        Event::CalledProcessSeeded { .. } => {}
        // #2700: caller attribution changes no state.
        Event::CallerAttributed { .. } => {}
        // Staged install records (#2387): buffered, not applied, until the
        // unit's commit batch publishes them as ordinary deployment events.
        Event::DeploymentInstallStaged {
            records,
            unit,
            seq,
            marked,
        } => {
            state.staged_deployment_install_unit = *unit;
            state.staged_deployment_install_marked = *marked;
            state.staged_deployment_install_marker_ever_used |= *marked;
            state.staged_deployment_install_ever_used = true;
            state.staged_deployment_install_seq = *seq;
            // A record completed from fragments (#2420) is staged here, so
            // its pending fragments are spent.
            state.staged_deployment_install_fragment.clear();
            state.staged_identity_ever_used |= records
                .iter()
                .any(|r| matches!(r, Event::IdentityChanged { .. }));
            // #2827: a staged policy record sits in every snapshot before its
            // unit commits, so the policy fence latches from staging.
            state.enforcement_policy_latched |=
                records.iter().any(Event::carries_enforcement_policy);
            // #2803: likewise a staged stamped identity record.
            state.identity_revision_latched |= records.iter().any(Event::carries_identity_revision);
            // #2751: a staged receive-task definition sits in every snapshot
            // before its unit commits, so the latch sets from staging.
            state.receive_task_latched |= records.iter().any(Event::carries_receive_task);
            for record in records {
                // #2750: sticky, so a replacement unit clearing the buffer
                // never drops a whole record's model-shape requirement from
                // a snapshot that captured it.
                state.latch_model_capabilities(record);
                state.staged_deployment_install_bytes = state
                    .staged_deployment_install_bytes
                    .saturating_add(record.install_record_frame_bytes());
            }
            for record in records {
                state.staged_deployment_install.push_back(record.clone());
            }
        }
        // A leading record fragment (#2420): only marker-published units
        // carry fragments.
        Event::DeploymentInstallFragmentStaged {
            unit,
            seq,
            bytes,
            identity,
            model_capabilities,
            revision,
        } => {
            state.staged_identity_ever_used |= *identity;
            state.identity_revision_latched |= *revision;
            // #2750: sticky, so a restart mid-fragment (or a snapshot
            // retained across it) keeps the model-shape peer requirement.
            state
                .model_capabilities_ever_used
                .extend(model_capabilities.iter().cloned());
            state.staged_deployment_install_unit = *unit;
            state.staged_deployment_install_marked = true;
            state.staged_deployment_install_marker_ever_used = true;
            state.staged_deployment_install_ever_used = true;
            state.staged_deployment_install_seq = *seq;
            state.staged_deployment_install_fragment.push_str(bytes);
            state.staged_deployment_install_fragment_ever_used = true;
        }
        Event::DeploymentInstallStagingActivated { .. } => {
            state.staged_deployment_install_ever_used = true;
        }
        Event::DeploymentInstallStagingCleared {} => {
            clear_staged_install(state);
        }
        // The durable commit marker (#2423): publish every staged record in
        // staged order, exactly as the legacy `Commit` did by re-emitting
        // them after a `DeploymentInstallStagingCleared`, then empty the
        // buffer. Taken out first so applying a record never observes it.
        Event::DeploymentInstallCommitted { .. } => {
            let staged = std::mem::take(&mut state.staged_deployment_install);
            clear_staged_install(state);
            for record in &staged {
                apply(state, record);
            }
        }
        // #3611: a staged signal recipient output is buffered, not applied,
        // until its commit marker. A chunk of another generation (broadcast)
        // replaces a stale buffer rather than mixing into it.
        Event::SignalOutputStaged {
            instance_key,
            subscription_key,
            signal_key,
            seq,
            now_ms,
            rng_state,
            tokens,
        } => {
            // #4052: one-way capability latch.
            state.signal_output_staging_latched = true;
            let fresh = || crate::state::StagedSignalOutput {
                instance_key: *instance_key,
                signal_key: *signal_key,
                chunks: 0,
                now_ms: *now_ms,
                rng_state: *rng_state,
                tokens: Vec::new(),
            };
            let staged = state
                .staged_signal_outputs
                .entry(*subscription_key)
                .or_insert_with(fresh);
            // Broadcast keys are monotonic: an OLDER generation's chunk
            // (a replayed overlapping prefix) never clobbers a newer buffer.
            if *signal_key >= staged.signal_key {
                if staged.signal_key != *signal_key {
                    *staged = fresh();
                }
                staged.chunks = seq.saturating_add(1);
                staged.tokens.extend(tokens.iter().cloned());
            }
        }
        // #3611: decode and apply the generation's staged records in order,
        // then lift the halt. Removed first so applying a record never
        // observes the buffer.
        Event::SignalOutputCommitted {
            subscription_key,
            signal_key,
            ..
        } => {
            if state
                .staged_signal_outputs
                .get(subscription_key)
                .is_some_and(|s| s.signal_key == *signal_key)
            {
                if let Some(staged) = state.staged_signal_outputs.remove(subscription_key) {
                    for record in
                        crate::state::staged_output::decode(&staged.tokens).unwrap_or_default()
                    {
                        apply(state, &record);
                    }
                }
            }
        }
        Event::SignalOutputStagingCleared {
            subscription_key,
            signal_key,
            ..
        } => {
            if state
                .staged_signal_outputs
                .get(subscription_key)
                .is_some_and(|s| s.signal_key == *signal_key)
            {
                state.staged_signal_outputs.remove(subscription_key);
            }
        }
        Event::ProcessInstanceCreated { .. }
        | Event::VariablesUpdated { .. }
        | Event::ScopedVariablesUpdated { .. }
        | Event::VariableScopeCreated { .. }
        | Event::VariableScopeDestroyed { .. }
        | Event::EventSubProcessPayloadHeld { .. }
        | Event::AgentInstanceCreated { .. }
        | Event::AgentInstanceUpdated { .. }
        | Event::AgentInstanceCompleted { .. }
        | Event::AgentHistoryCreated { .. }
        | Event::AgentHistoryCommitted { .. }
        | Event::AgentHistoryDiscarded { .. }
        | Event::AgentHistoryDeduplicated { .. }
        | Event::VariablesLostQuarantined { .. }
        | Event::OrphanStampSuperseded { .. }
        | Event::ProcessInstanceCompleted { .. }
        | Event::ProcessInstanceTerminating { .. }
        | Event::ProcessInstanceSuspended { .. }
        | Event::ProcessInstanceResumed { .. }
        | Event::ProcessInstanceBusinessIdAssigned { .. }
        | Event::ProcessInstanceMigrated { .. }
        | Event::ProcessInstanceModified { .. }
        | Event::ProcessInstanceTerminated { .. }
        | Event::StartInstanceDispatched { .. }
        | Event::StartInstanceDispatchAcknowledged { .. } => instance::apply_instance(state, event),
        Event::ElementActivating { .. }
        | Event::ElementCompleting { .. }
        | Event::ElementActivated { .. }
        | Event::ElementCompleted { .. }
        | Event::ElementTerminating { .. }
        | Event::ElementTerminated { .. }
        | Event::GatewayRouteSelected { .. }
        | Event::EventGatewaySubscriptionsOpened { .. }
        | Event::EventGatewayTriggered { .. }
        | Event::EventGatewayTriggerDiscarded { .. }
        | Event::SequenceFlowTaken { .. }
        | Event::ParallelJoinOpened { .. }
        | Event::ParallelJoinTokenArrived { .. }
        | Event::ParallelJoinReset { .. }
        | Event::ParallelJoinFired { .. }
        | Event::CompensationSubscriptionCreated { .. }
        | Event::CompensationTriggered { .. }
        | Event::CompensationHandlerCompleted { .. }
        | Event::CompensationScopeSubscriptionCompleted { .. }
        | Event::ScopedCompensationCleared { .. }
        | Event::MultiInstanceActivated { .. }
        | Event::MultiInstanceCompletionConditionFulfilled { .. }
        | Event::MultiInstanceChildActivated { .. }
        | Event::MultiInstanceChildCompleted { .. }
        | Event::MultiInstanceCompleted { .. }
        | Event::AdHocActivated { .. }
        | Event::AdHocToolActivated { .. }
        | Event::AdHocToolCompleted { .. }
        | Event::AdHocCompletionConditionFulfilled { .. }
        | Event::AdHocInterrupted { .. }
        | Event::AdHocCompletionDeferred { .. }
        | Event::AdHocIterated { .. }
        | Event::AdHocCompleted { .. } => element::apply_element(state, event),
        Event::JobCreated { .. }
        | Event::ExecutionListenerJobCreated { .. }
        | Event::TaskListenerJobCreated { .. }
        | Event::JobActivated { .. }
        | Event::JobLockExpired { .. }
        | Event::JobFailed { .. }
        | Event::JobErrorThrown { .. }
        | Event::JobCompleted { .. }
        | Event::JobSettlementRecorded { .. }
        | Event::IncidentRaised { .. }
        | Event::JobRetriesUpdated { .. }
        | Event::JobTimeoutUpdated { .. }
        | Event::JobPriorityUpdated { .. }
        | Event::IncidentResolved { .. }
        | Event::JobCanceled { .. } => job::apply_job(state, event),
        Event::UserTaskTransitionDeferred { .. }
        | Event::UserTaskCorrectionsApplied { .. }
        | Event::UserTaskTransitionResolved { .. }
        | Event::UserTaskCreated { .. }
        | Event::UserTaskAssigned { .. }
        | Event::UserTaskUpdated { .. }
        | Event::UserTaskCompleted { .. }
        | Event::UserTaskCanceled { .. } => user_task::apply_user_task(state, event),
        Event::TimerCreated { .. }
        | Event::TimerTriggered { .. }
        | Event::TimerCanceled { .. }
        | Event::ProcessStartTimerArmed { .. }
        | Event::ProcessStartTimerFired { .. } => timer::apply_timer(state, event),
        Event::MessagePublished { .. }
        | Event::MessageBuffered { .. }
        | Event::MessageExpired { .. }
        | Event::MessageDeliveryRecorded { .. }
        | Event::BufferedMessageCorrelated { .. }
        | Event::MessageSubscriptionCreated { .. }
        | Event::MessageSubscriptionOpening { .. }
        | Event::MessageCorrelated { .. }
        | Event::MessageSubscriptionCanceled { .. }
        | Event::SignalSubscriptionCreated { .. }
        | Event::SignalCorrelated { .. }
        | Event::SignalSubscriptionCanceled { .. }
        | Event::ConditionalSubscriptionCreated { .. }
        | Event::ConditionalTriggered { .. }
        | Event::ConditionalSubscriptionCanceled { .. }
        | Event::SignalBroadcast { .. }
        | Event::MessageSubscriptionClosing { .. }
        | Event::RemoteMessageCorrelation { .. }
        | Event::MessageCorrelationAcknowledged { .. }
        | Event::MessageCorrelationAcknowledging { .. }
        | Event::MessageSubscriptionResumeConfirmed { .. }
        | Event::MessageSubscriptionResumed { .. }
        | Event::MessageCorrelationReceiptSettled { .. }
        | Event::RemoteBufferedDeliveryActivated { .. }
        | Event::EventGatewayRuntimeActivated { .. }
        | Event::BoundaryCancelingListenersActivated { .. }
        | Event::MessageCorrelationAckV2Activated { .. }
        | Event::StartDispatchAckActivated { .. }
        | Event::AdhocContainerOutputsActivated { .. }
        | Event::CapabilitiesActivated { .. }
        | Event::MessageStartSubscriptionCreated { .. }
        | Event::RoutedDeliveryRecorded { .. } => subscription::apply_subscription(state, event),
        // A history-only record (#1300): the instance it names was already
        // created by the preceding `ProcessInstanceCreated`; record the
        // starting message so the instance's subscriptions never re-consume
        // it (#2198).
        // …except that a start which took the message-start lock (#2137)
        // makes its instance the lock's holder, released when it ends.
        Event::MessageStartEventCorrelated {
            message_key,
            instance_key,
            ..
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance.start_message_key = Some(*message_key);
            }
            subscription::apply_message_start_lock(state, event)
        }
        Event::MessageStartLockAcquired { .. }
        | Event::MessageStartDeferred { .. }
        | Event::MessageStartDeferredRemoved { .. }
        | Event::MessageStartLockReleased { .. }
        | Event::MessageStartLockReleaseDispatched { .. } => {
            subscription::apply_message_start_lock(state, event)
        }
        // The resume handshake (#1949) is a routing record only: the state it
        // re-offers lives on the message partition.
        Event::MessageSubscriptionResuming { .. } | Event::MessageCorrelationSettled { .. } => {}
        // The target's delivery receipt (#2404) is a routing record only: the
        // pending dispatch it clears lives on the sender partition.
        Event::StartInstanceDispatchDelivered { .. } => {}
        // The sender's acknowledgement (#2404) unpins the target's dedup entry.
        // It also raises the sender's watermark (#2501), and unpins the entry
        // only once that watermark covers it.
        Event::StartInstanceDispatchSettled {
            delivery_key,
            low_watermark,
            ..
        } => {
            use crate::state::start_dispatch_dedup::{raise, settles};
            let sender = crate::partition_of(*delivery_key);
            let watermark = raise(
                state
                    .start_dispatch_watermarks
                    .get(&sender)
                    .copied()
                    .unwrap_or(0),
                *low_watermark,
            );
            if watermark != 0 {
                state.start_dispatch_watermarks.insert(sender, watermark);
            }
            if settles(*delivery_key, *low_watermark, watermark) {
                state.routed_deliveries.settle_start_dispatch(*delivery_key);
            }
        }
        // A Raft applied-entry record (#1405): state-neutral bookkeeping the
        // replay loop folds into the engine's `raft_applied` (see
        // `Engine::replay_partition` / `apply_replayed_events`); it mutates no
        // state.
        Event::RaftEntryApplied { .. } => {}
        // Replicated lenient-completion mode (#1661): engine state, so every
        // replica (and every replay of the journal) holds the same value.
        // One-way: a (never emitted) `false` record cannot clear it.
        Event::LenientCompletionSet { lenient } => {
            state.lenient_completion |= *lenient;
        }
        // Replicated exporting phase (#3276).
        Event::ExportingPhaseSet { phase, revision } => {
            // Preserve soft-pause evidence carried by the phase being
            // overwritten (a pre-latch snapshot restored in `SoftPaused`).
            if state.exporting_phase == crate::ExportingPhase::SoftPaused {
                state.exporting_soft_pause_latched = true;
            }
            state.exporting_phase = *phase;
            state.exporting_revision = *revision;
            state.exporting_control_latched = true;
            if *phase == crate::ExportingPhase::SoftPaused {
                state.exporting_soft_pause_latched = true;
            }
        }
        // A retained call-activity release (#2118).
        Event::CallReleaseOutputsRetained {
            instance_key,
            call_element_instance_key,
            child_instance_key,
            variables,
        } => {
            state.insert_pending_call_release(
                *call_element_instance_key,
                crate::state::PendingCallRelease {
                    parent_instance_key: *instance_key,
                    child_instance_key: *child_instance_key,
                    variables: variables.clone(),
                },
            );
        }
        // The retained release began its bridge (#2118): consume the record.
        Event::CallReleaseStarted {
            instance_key,
            call_element_instance_key,
        } => {
            if state
                .pending_call_releases
                .get(call_element_instance_key)
                .is_some_and(|r| r.parent_instance_key == *instance_key)
            {
                state.remove_pending_call_release(*call_element_instance_key);
            }
        }
    }
    outcome
}

#[cfg(all(test, feature = "serde"))]
mod incident_kind_serde_compat_tests {
    use crate::event::Event;
    use crate::IncidentKind;

    /// The `IoMappingOutput` taxonomy (#939) was collapsed into the single
    /// `IoMapping` kind (#946). JSON journals written by that intermediate code
    /// carry `"kind":"IoMappingOutput"`; without the `serde(alias)` they would
    /// fail to deserialize and prevent the server from booting on replay. Guard
    /// the whole defect class: the legacy name must still deserialize.
    #[test]
    fn legacy_io_mapping_output_kind_deserializes_to_io_mapping() {
        let kind: IncidentKind =
            serde_json::from_str("\"IoMappingOutput\"").expect("legacy kind deserializes");
        assert_eq!(kind, IncidentKind::IoMapping);
    }

    /// The alias is deserialize-only: we must never *emit* the retired name, so
    /// new journals stay on the canonical `IoMapping` taxonomy.
    #[test]
    fn io_mapping_kind_serializes_to_canonical_name() {
        let json = serde_json::to_string(&IncidentKind::IoMapping).expect("serializes");
        assert_eq!(json, "\"IoMapping\"");
    }

    /// A full legacy `IncidentRaised` journal line — retired `IoMappingOutput`
    /// kind and no `redrive` field — must replay, mapping to `IoMapping` with a
    /// defaulted `redrive: None`, so boot never fails on an intermediate-version
    /// journal.
    #[test]
    fn legacy_incident_raised_event_replays() {
        let line = r#"{"IncidentRaised":{"incident_key":7,"instance_key":1,"element_instance_key":2,"element_id":"task","kind":"IoMappingOutput","reason":"boom","job_key":null,"created_at":42}}"#;
        let event: Event = serde_json::from_str(line).expect("legacy event deserializes");
        match event {
            Event::IncidentRaised { kind, redrive, .. } => {
                assert_eq!(kind, IncidentKind::IoMapping);
                assert!(redrive.is_none());
            }
            other => panic!("expected IncidentRaised, got {other:?}"),
        }
    }
}

/// The ad-hoc call-activity redrive payloads (#1176) are **persisted** inside an
/// `IncidentRaised` journal line / snapshot, not just resolved in-memory — an
/// active ioMapping incident sits on the journal until the operator resolves it,
/// and migration-by-replay (#1071) rebuilds the engine by replaying that journal
/// under the current binary. So the single-pass input/output projections they
/// carry (`AdHocCallActivitySpawn.child_seed` /
/// `AdHocToolOutputCollection.precomputed_output`) must survive a serde
/// round-trip **verbatim**, or a recovered incident would respawn the tool with a
/// lost/garbled projection. These guard that replay-safety property directly.
#[cfg(all(test, feature = "serde"))]
mod adhoc_redrive_serde_tests {
    use std::collections::BTreeMap;

    use crate::event::Event;
    use crate::{IncidentKind, IoMappingRedrive, Value};

    fn projection() -> BTreeMap<String, Value> {
        // A mix of scalar + nested-container values so a structural
        // serialization/recovery regression (not just a dropped key) is caught.
        BTreeMap::from([
            ("x".to_string(), Value::Int(1)),
            (
                "chained".to_string(),
                Value::List(vec![Value::Str("z".to_string()), Value::Bool(true)]),
            ),
        ])
    }

    fn raised_with(redrive: IoMappingRedrive) -> Event {
        Event::IncidentRaised {
            incident_key: 7,
            instance_key: 1,
            element_instance_key: 2,
            element_id: "tool".to_string(),
            kind: IncidentKind::IoMapping,
            redrive: Some(redrive),
            reason: "boom".to_string(),
            job_key: None,
            created_at: 42,
        }
    }

    /// An active `AdHocCallActivitySpawn` incident must replay with its input
    /// projection (`child_seed`) preserved verbatim, so a post-recovery respawn
    /// reuses it instead of re-evaluating chained input mappings.
    #[test]
    fn adhoc_call_activity_spawn_projection_survives_replay() {
        let seed = projection();
        let event = raised_with(IoMappingRedrive::AdHocCallActivitySpawn {
            child_seed: seed.clone(),
        });
        let line = serde_json::to_string(&event).expect("serializes");
        let back: Event = serde_json::from_str(&line).expect("replays");
        match back {
            Event::IncidentRaised {
                redrive: Some(IoMappingRedrive::AdHocCallActivitySpawn { child_seed }),
                ..
            } => assert_eq!(child_seed, seed),
            other => panic!("expected AdHocCallActivitySpawn redrive, got {other:?}"),
        }
    }

    /// An active `AdHocToolOutputCollection` incident must replay with its output
    /// projection (`precomputed_output`) preserved verbatim, so a post-recovery
    /// redrive reuses it instead of re-projecting chained output mappings.
    #[test]
    fn adhoc_tool_output_collection_projection_survives_replay() {
        let out = projection();
        let event = raised_with(IoMappingRedrive::AdHocToolOutputCollection {
            precomputed_output: out.clone(),
        });
        let line = serde_json::to_string(&event).expect("serializes");
        let back: Event = serde_json::from_str(&line).expect("replays");
        match back {
            Event::IncidentRaised {
                redrive: Some(IoMappingRedrive::AdHocToolOutputCollection { precomputed_output }),
                ..
            } => assert_eq!(precomputed_output, out),
            other => panic!("expected AdHocToolOutputCollection redrive, got {other:?}"),
        }
    }
}
