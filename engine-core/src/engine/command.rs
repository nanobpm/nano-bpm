//! Command entry points and the step loop: `apply_command*`, `plan_command*`, the `run*` fixpoint driver, `process_step`, and `emit`.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::distribution_guard;
use super::{
    adhoc_inner_instance_id, boundary, check_business_id, definition_suspension, exporting_phase,
    fanout, fanout_budget, gate_activated, install_stage, limit_error_message, message_start_lock,
    migration, opens_start_chain, publication_decision, resource_deletion, start_admission,
    start_dispatch, start_message_guard, step_guard, Drive, Engine, EngineError, Paused,
    RunToCompletion, Step, StepDriver,
};
use crate::command::Command;
use crate::event::{Event, MessageStartCorrelation};
use crate::model::{ElementId, ElementKind, IncomingFlow, ProcessDefinition, SequenceFlow, Value};
use crate::state::start_dispatch_dedup;
use crate::state::{self, Key, ProcessInstanceState};

/// What a [`Step`] acts on ([`Engine::step_targets`]).
pub(super) struct StepTargets {
    pub(super) instance_key: Key,
    /// The scope the step activates an element in.
    pub(super) scope: Option<Key>,
    /// The element instance the step continues.
    pub(super) element_instance: Option<Key>,
    /// The multi-instance body or ad-hoc container the step works for.
    pub(super) owner: Option<Key>,
}

impl Engine {
    /// Applies a command using the engine's current clock reading (see
    /// [`Engine::apply_command_at`]). Tests and hosts that do not need accurate
    /// timestamps can use this; the default clock is `0`.
    pub fn apply_command(&mut self, command: Command) -> Result<Vec<Event>, EngineError> {
        self.apply_command_at(command, self.now)
    }

    /// Applies a command, returning the ordered list of events it produced,
    /// stamping any timestamped events (e.g. raised incidents) with `now`.
    ///
    /// This is the engine's single writer: it runs to quiescence before
    /// returning, so on success the returned events are the complete record of
    /// everything that happened. `now` is the host's clock reading for this
    /// command; the engine never reads a wall clock itself.
    ///
    /// Structure: [`plan_command_at`](Self::plan_command_at) translates the
    /// command into an initial `(log, queue)`, the RTC [`run`](Self::run) drives
    /// the queue to quiescence. The debug entrypoints reuse the same planner
    /// with a *stepping* driver in place of `run`.
    pub fn apply_command_at(
        &mut self,
        command: Command,
        now: u64,
    ) -> Result<Vec<Event>, EngineError> {
        self.apply_command_events(command, now, None, None)
    }

    /// Applies a command carrying a caller `operationReference` (#1556) and
    /// returns its output as [`Record`](crate::Record)s, each stamped with the
    /// reference. This is THE single propagation seam — Zeebe stamps a
    /// command's `operationReference` on every record it produces, generically
    /// — so no command variant carries its own copy. The legacy per-event
    /// audit fields (`JobRetriesUpdated`/`JobTimeoutUpdated`/`IncidentResolved`
    /// `.operation_reference`) are derived from the same value at
    /// [`emit`](Self::emit).
    pub fn apply_command_records_at(
        &mut self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
    ) -> Result<Vec<crate::Record>, EngineError> {
        let operation_reference = self.effective_operation_reference(&command, operation_reference);
        let events = self.apply_command_events(command, now, operation_reference, None)?;
        Ok(crate::Record::stamp_all(events, operation_reference))
    }

    /// Applies a command carrying both a caller `operationReference` (#1556)
    /// and the proposing leader's per-job terminal-deadline stamps (#1570) for
    /// soft-activated jobs that this command may terminate by cascade.
    ///
    /// Every replica applies the identical stamped map from the replicated
    /// command envelope, so `Event::JobCanceled.deadline` (and
    /// `Event::JobCompleted.deadline`) agree across replicas while preserving
    /// Camunda's "keep the last deadline on CANCELED" for soft jobs.
    pub fn apply_command_records_stamped_at(
        &mut self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
        terminal_deadlines: &BTreeMap<Key, u64>,
    ) -> Result<Vec<crate::Record>, EngineError> {
        self.apply_command_records_attributed_at(
            command,
            now,
            operation_reference,
            terminal_deadlines,
            None,
        )
    }

    /// [`Engine::apply_command`] for a command carrying its authenticated
    /// caller (#2700): the caller is recorded once, as the lead
    /// [`Event::CallerAttributed`] record, exactly as
    /// [`Engine::apply_command_records_attributed_at`] records it.
    pub fn apply_command_attributed(
        &mut self,
        command: Command,
        caller: Option<&crate::CallerClaims>,
    ) -> Result<Vec<Event>, EngineError> {
        let kind = command.kind();
        self.authorize_command(&command, caller, self.now)?;
        let events = self.apply_command_at(command, self.now)?;
        Ok(attribute_caller(events, kind, caller))
    }

    /// [`apply_command_records_stamped_at`](Self::apply_command_records_stamped_at)
    /// for a command carrying its authenticated caller (#2700). The caller is
    /// recorded ONCE, as the command's lead record
    /// ([`Event::CallerAttributed`]), ahead of the records the command
    /// produced — never on the follow-up records. A command without a caller,
    /// or one that produced no record (an eventless success restating an
    /// earlier write), records nothing, so its output is exactly the
    /// unattributed one.
    pub fn apply_command_records_attributed_at(
        &mut self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
        terminal_deadlines: &BTreeMap<Key, u64>,
        caller: Option<&crate::CallerClaims>,
    ) -> Result<Vec<crate::Record>, EngineError> {
        let kind = command.kind();
        // #2828: the per-command authorization check, before any planning,
        // so a refused command changes nothing.
        self.authorize_command(&command, caller, now)?;
        let stamps = if terminal_deadlines.is_empty() {
            None
        } else {
            Some(terminal_deadlines)
        };
        let operation_reference = self.effective_operation_reference(&command, operation_reference);
        let events = self.apply_command_events(command, now, operation_reference, stamps)?;
        let events = attribute_caller(events, kind, caller);
        Ok(crate::Record::stamp_all(events, operation_reference))
    }

    pub(super) fn apply_command_events(
        &mut self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
        terminal_deadlines: Option<&BTreeMap<Key, u64>>,
    ) -> Result<Vec<Event>, EngineError> {
        // Armed BEFORE planning: the planner itself emits (e.g. the
        // `IncidentResolved` of a `ResolveIncident` or `JobCanceled` of a
        // `CancelInstance`). Cleared on every exit so neither a reference nor
        // a deadline stamp can ever leak into a later command.
        self.operation_reference =
            self.effective_operation_reference(&command, operation_reference);
        let result =
            self.plan_command_at(command, now, terminal_deadlines)
                .map(|(mut log, queue)| {
                    self.run(&mut log, queue);
                    self.finish_drained_command(&mut log);
                    log
                });
        if result.is_err() {
            self.discard_rejected_command_state();
        }
        self.clear_command_scratch();
        result
    }

    /// The post-drain tail of EVERY command, shared by the production path
    /// and the debugger once a debug run reaches quiescence (#2012): reaping
    /// orphaned children, flushing the ack an ack-paced delivery owes
    /// (#1874/#1949) and recording the one-time activation latch. A driver
    /// that skipped it would advance a paced delivery's token without ever
    /// acknowledging it — the debug/normal-apply parity contract.
    pub(super) fn finish_drained_command(&mut self, log: &mut Vec<Event>) {
        self.cascade_cancel_children(log, 0);
        // #3209: a draining deletion whose last instance this command ended
        // finalizes here, in the same batch (Zeebe `finalizeDeletionIfDraining`).
        if self.inline_drain_finalize && !self.defer_gate_follow_ons {
            self.finalize_drained_deletions(log);
        }
        // The v2 latch (#2037) is recorded BEFORE the owed ack, so the first
        // command applied under a v2 envelope already answers in v2.
        self.emit_message_correlation_ack_v2_activation(log);
        // #3597: a single node fences the policy in the batch that first
        // makes the partition depend on it (or the next one after an
        // upgrade), so its journal never holds an unfenced policy record.
        if self.enforcement_policy_fence_inline {
            self.emit_enforcement_policy_fence(log);
        }
        // #2404: record the start-dispatch-ack latch on any command applied
        // under an enabling envelope, not only on a start dispatch.
        self.start_dispatch_ack_active(log);
        self.emit_pending_correlation_ack(log);
        // An install command's frame carries its records alone (#2387): the
        // latch is left for the next command, whose envelope then re-arms
        // the backlog scan the latch would otherwise end.
        if !self.defer_gate_follow_ons {
            self.emit_remote_buffered_delivery_activation(log);
            // #4222: likewise the ad-hoc container outputs latch.
            self.emit_adhoc_container_outputs_activation(log);
            // #4237: likewise the generic capability activation latch.
            self.emit_capability_activation(log);
        }
        self.remote_backlog_scan_pending = false;
        // Every engine test exercises the parent -> children index the
        // cascade reads (#1827): a write path that bypassed it fails here.
        #[cfg(test)]
        self.state.assert_children_index_covers_instances();
        #[cfg(test)]
        self.state.assert_buffered_message_id_index_consistent();
        #[cfg(test)]
        self.state.assert_armed_timer_index_consistent();
        #[cfg(test)]
        self.state.assert_scope_teardown_announced_consistent();
        #[cfg(test)]
        self.state.assert_element_resource_index_consistent();
        #[cfg(test)]
        self.assert_scope_plans_consistent();
    }

    /// Emits the `ResourceDeleted` of every deletion draining here whose
    /// definition has no live instance left (#3209): the gather for the
    /// [`resource_deletion::finalize_step`] kernel, over the resident state.
    fn finalize_drained_deletions(&mut self, log: &mut Vec<Event>) {
        // Only a command that ended or moved an instance can drain one.
        if self.state.draining_resource_deletions.is_empty()
            || !log.iter().any(|e| {
                matches!(
                    e,
                    Event::ProcessInstanceCompleted { .. }
                        | Event::ProcessInstanceTerminated { .. }
                        | Event::ProcessInstanceMigrated { .. }
                )
            })
        {
            return;
        }
        let draining: Vec<(Key, resource_deletion::DrainingDeletion)> = self
            .state
            .draining_resource_deletions
            .iter()
            .map(|(k, d)| (*k, *d))
            .collect();
        for (resource_key, d) in draining {
            let tombstoned = self.state.deleted_resources.contains_key(&resource_key);
            let live = self.state.live_instances_of_definition(resource_key);
            if resource_deletion::finalize_step(tombstoned, true, live)
                == resource_deletion::FinalizeStep::Finalize
            {
                self.emit(
                    log,
                    Event::ResourceDeleted {
                        resource_key,
                        kind: d.kind,
                        delete_history: d.delete_history,
                    },
                );
            }
        }
    }

    /// Drops every per-command scratch field on every exit (success, rejection
    /// or a finished debug run), so neither a reference nor a deadline stamp
    /// nor a candidate queue can leak into a later command (#1874).
    /// State a REJECTED command must not leave behind, shared by every error
    /// path (production apply and the debugger) so they cannot drift: the
    /// conditional index may have been built or absorbed during the failed
    /// plan, so it is dropped rather than carried into a later
    /// `ContinueFanout` (#3102). The scope teardown plans stay (#4799): what
    /// the failed plan changed, it changed through [`Engine::emit`], which
    /// keeps them in step.
    pub(super) fn discard_rejected_command_state(&mut self) {
        self.conditional_index = None;
        #[cfg(test)]
        self.assert_scope_plans_consistent();
    }

    pub(super) fn clear_command_scratch(&mut self) {
        self.operation_reference = None;
        self.terminal_deadline_stamps.clear();
        self.defer_gate_follow_ons = false;
        self.buffer_candidates.clear();
        self.buffer_requeue.clear();
        self.pending_correlation_ack = None;
        self.announced_terminating.clear();
    }

    /// Translates `command` into the initial `(log, queue)` the fixpoint loop
    /// drives, without running it. Splitting planning from driving is what makes
    /// stepping possible: the production path calls `run` on the queue, the
    /// debugger drives it one step at a time. `now` stamps timestamped events.
    ///
    /// `terminal_deadlines` are the envelope stamps (#1570). Arming them here —
    /// the single entry point shared by the production and debug paths — and
    /// clearing first means no caller can plan a command that inherits a
    /// previous command's stamps (#1856 review: the debug path used to bypass
    /// the cleanup).
    pub(super) fn plan_command_at(
        &mut self,
        command: Command,
        now: u64,
        terminal_deadlines: Option<&BTreeMap<Key, u64>>,
    ) -> Result<(Vec<Event>, VecDeque<Step>), EngineError> {
        // A value nested past the stored-depth bound would be journaled and
        // then fail to decode on replay: refuse it before anything runs
        // (#2390). Only under the replicated `Bounded` stamp: a legacy entry
        // applies exactly as the release that wrote it did.
        if self.input_bounds.audit_bounds() && command.payload_value_too_deep() {
            return Err(EngineError::ValueTooDeep {
                max: crate::model::MAX_STORED_VALUE_DEPTH,
            });
        }
        self.terminal_deadline_stamps.clear();
        if let Some(stamps) = terminal_deadlines {
            self.terminal_deadline_stamps
                .extend(stamps.iter().map(|(&k, &v)| (k, v)));
        }
        self.now = now;
        // Seed the FEEL environment from replicated inputs only (#1642), never
        // a wall clock or process-local entropy. The seed is a PURE function of
        // (a) the partition-qualified allocator position `peek_next_key()` —
        // so partitions sharing `(now, next_local)` get disjoint streams and
        // any key-minting command moves its successor's stream on — and (b)
        // the command's own identity `Command::seed_fingerprint()` — so two
        // same-timestamp commands that mint no keys (e.g. completing two
        // sink tasks) still differ by their target key (#1649 review).
        //
        // Deliberately NO engine-held counter: hidden seed state must be
        // snapshotted, replayed from events, kept in step across batched Raft
        // entries and kept out of leader-local lease operations — each a
        // replica/recovery divergence surface. Deriving from the replicated
        // command + replicated state removes that whole class.
        self.feel_env = self.replicated_feel_env(&command, now);
        let mut env = self.feel_env;
        // Each drain starts a fresh activation budget (#2301).
        self.activations_this_run.clear();
        self.budget_roots.clear();
        self.message_start_budget_root = None;
        let result = crate::feel::with_env(&mut env, || self.plan_command_inner(command));
        self.feel_env = env;
        result
    }

    /// Resolves a conditional evaluation (#932) to the root conditional starts
    /// it mints, per definition: `(definition key, process id, start ids)`.
    /// The single resolution both planning and authorization use, so they
    /// evaluate the same conditions in the same order under the same FEEL
    /// environment and can never select different starts (#3409 review).
    pub(super) fn resolve_conditional_starts(
        &self,
        variables: &BTreeMap<String, Value>,
        process_definition_key: Option<Key>,
    ) -> Result<Vec<(Key, String, Vec<ElementId>)>, EngineError> {
        // The candidate definitions: the exact version named by key, or
        // the latest version of every deployed process id. Ordered by
        // process id (then start element id below) so key minting is
        // deterministic and replay stays in lock-step.
        let mut candidates: Vec<(Key, ProcessDefinition)> = match process_definition_key {
            Some(key) => {
                let p =
                    self.state
                        .process_by_key(key)
                        .ok_or_else(|| EngineError::ProcessNotFound {
                            process_id: key.to_string(),
                        })?;
                if !definition_suspension::creation_allowed(
                    self.state.suspended_process_definitions.contains(&p.key),
                ) {
                    return Err(EngineError::ProcessDefinitionSuspended {
                        process_id: p.definition.id.clone(),
                        process_definition_key: p.key,
                    });
                }
                if self.state.creation_blocked_by_deletion(&p.key) {
                    return Err(self.creation_refusal(p.key));
                }
                vec![(p.key, p.definition.clone())]
            }
            None => self
                .state
                .processes
                .values()
                .filter(|p| has_conditional_start(&p.definition))
                // A suspended definition starts no instance (#2177).
                .filter(|p| {
                    definition_suspension::creation_allowed(
                        self.state.suspended_process_definitions.contains(&p.key),
                    )
                })
                // #3209: a draining deletion is irrevocable, so its
                // definition is skipped, not refused: refusing would
                // block unrelated starts for the whole drain.
                .filter(|p| !self.state.draining_resource_deletions.contains_key(&p.key))
                .map(|p| (p.key, p.definition.clone()))
                .collect(),
        };
        // A definition fenced by an in-flight deletion (#2279) whose
        // condition holds must not be silently skipped: if the
        // deletion is later rejected and the fence released, that
        // start would be lost. Refuse the whole evaluation retryably,
        // before minting anything, exactly as the scoped form does.
        for (definition_key, definition) in &candidates {
            if self.state.creation_blocked_by_deletion(definition_key)
                && conditional_start_matches(definition, variables)
            {
                return Err(self.creation_refusal(*definition_key));
            }
        }
        // Every fenced candidate passed the pre-check, so none of its
        // conditions held. Drop them rather than evaluate them a
        // second time, so the start loop can never mint on a fenced
        // definition whatever the condition reads (#2279 review).
        candidates
            .retain(|(definition_key, _)| !self.state.creation_blocked_by_deletion(definition_key));
        candidates.sort_by(|a, b| a.1.id.cmp(&b.1.id));
        let mut planned = Vec::new();
        for (definition_key, definition) in candidates {
            let mut starts: Vec<(&ElementId, &String)> = definition
                .elements
                .values()
                .filter(|e| e.parent.is_none())
                .filter_map(|e| match &e.kind {
                    ElementKind::ConditionalStartEvent { condition } => Some((&e.id, condition)),
                    _ => None,
                })
                .collect();
            starts.sort_by(|a, b| a.0.cmp(b.0));
            // A condition that errors or is non-boolean is simply not
            // satisfied. Every start is evaluated (no short-circuit), so
            // draw consumption matches what is minted.
            let mut matched = Vec::new();
            for (start_id, condition) in starts {
                if conditional_start_holds(condition, variables) {
                    matched.push(start_id.clone());
                }
            }
            planned.push((definition_key, definition.id.clone(), matched));
        }
        Ok(planned)
    }

    /// The replicated FEEL environment `command` is planned under at `now`
    /// (#1642): the single derivation shared by planning and by the
    /// pre-planning authorization check (#2828 review), so a condition the
    /// check evaluates (`now()`, `today()`, …) sees exactly the clock and
    /// seed planning will see.
    pub(super) fn replicated_feel_env(&self, command: &Command, now: u64) -> crate::feel::EvalEnv {
        let seed = command
            .seed_fingerprint()
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            ^ self.peek_next_key();
        let mut env = crate::feel::EvalEnv::new(now, seed);
        env.bounds = self.input_bounds;
        env
    }

    pub(super) fn plan_command_inner(
        &mut self,
        command: Command,
    ) -> Result<(Vec<Event>, VecDeque<Step>), EngineError> {
        let now = self.now;
        // Clear the per-command scratch of sub-process scopes torn down mid-drain
        // (see [`torn_down_scopes`]): each command drains independently, so a
        // scope invalidated by a previous command's terminate must not leak into
        // this one's dead-scope guard.
        self.torn_down_scopes.clear();
        self.esp_start_payloads.clear();
        self.boundary_payloads.clear();
        self.preapplied_signal_outputs.clear();
        self.committed_signal_outputs.clear();
        self.gateway_trigger_payloads.clear();
        self.pending_timer_fires.clear();
        self.pending_signal_delivery = None;
        // The conditional index is an over-approximation of the open
        // subscriptions per instance (keys are minted monotonically and an
        // instance key never changes; settled/removed entries are filtered by
        // the caller's state re-check), so it stays valid across a
        // broadcast's `ContinueFanout` chain. Keeping it there makes a
        // small-budget broadcast build it once instead of once per
        // continuation, which was O(recipients x subscriptions) (#3102). Any
        // other command drops it, bounding the stale entries to one chain.
        if !matches!(command, Command::ContinueFanout { .. }) {
            self.conditional_index = None;
        }
        self.buffer_scan_from = 0;
        self.pending_lock_releases.clear();
        self.deferred_drain_memo = (0, 0);
        self.deferred_drain_drops = 0;
        self.buffer_requeue.clear();
        self.pending_correlation_ack = None;
        self.buffer_candidates.clear();
        self.sweep_from = 0;
        let state = &self.state;
        self.drain_watch
            .reset(|instance| state.scope_teardowns_in(instance).next().is_some());
        // A staged install `Commit` re-emits its whole unit into ONE atomic
        // journal frame sized against `MAX_STAGED_INSTALL_BYTES` (#2387), so
        // no install command may append unbudgeted follow-on events: the
        // gate-opening backlog deliveries go to the next command instead.
        self.defer_gate_follow_ons = matches!(
            command,
            Command::InstallDeployment { stage, .. } if !stage.is_publish()
        );
        // The gate just opened (#1949): offer every open REMOTE subscription
        // that opened while it was closed its backlog on this command's
        // quiescent pass (the flag is cleared once the command applies).
        if self.remote_backlog_scan_pending && !self.defer_gate_follow_ons {
            let partition_id = self.partition_id;
            let remote_open: Vec<Key> = self
                .state
                .message_subscriptions
                .values()
                .filter(|s| {
                    s.state == state::MessageSubscriptionState::Open
                        && s.awaiting_ack.is_none()
                        && state::partition_of(s.instance_key) != partition_id
                })
                .map(|s| s.key)
                .collect();
            self.buffer_requeue.extend(remote_open);
        }
        // Per-command terminal-deadline stamp (#1494): set from THIS command
        // only, merged with any envelope stamps armed by
        // `apply_command_events` (#1570). The job's own `JobAttribution`
        // wins for `job_key` (including `Some(JobAttribution { deadline: None })`,
        // which removes any entry for `job_key`), so direct `apply_command`
        // callers and the debug stepping driver never inherit a stale stamp.
        match &command {
            Command::CompleteJob {
                job_key,
                attribution: Some(attr),
                ..
            }
            | Command::FailJob {
                job_key,
                attribution: Some(attr),
                ..
            }
            | Command::ThrowJobError {
                job_key,
                attribution: Some(attr),
                ..
            } => match attr.deadline {
                Some(d) => {
                    self.terminal_deadline_stamps.insert(*job_key, d);
                }
                None => {
                    self.terminal_deadline_stamps.remove(job_key);
                }
            },
            _ => {}
        }
        // #2578: an instance under a chunked cancel is terminating; commands
        // against its jobs, user tasks and scopes are rejected.
        if let Some(rejection) = self.pending_cancel_rejection(&command) {
            return Err(rejection);
        }
        // #3464: ordinary work inside a deferred boundary's scope is frozen.
        if let Some(rejection) = self.deferred_boundary_rejection(&command) {
            return Err(rejection);
        }
        let mut log: Vec<Event> = Vec::new();
        let mut queue: VecDeque<Step> = VecDeque::new();

        match command {
            // Every deploy command is one bundle: the single canonical deploy
            // path, so a per-kind command and a mixed deployment cannot drift
            // in key minting or duplicate semantics (#1193).
            Command::DeployProcess(process) => {
                self.deploy_bundle(
                    &mut log,
                    crate::command::DeploymentBundle {
                        processes: vec![process],
                        ..Default::default()
                    },
                )?;
            }

            Command::DeployResources(processes) => {
                self.deploy_bundle(
                    &mut log,
                    crate::command::DeploymentBundle {
                        processes,
                        ..Default::default()
                    },
                )?;
            }

            Command::DeployDecisionRequirements(decisions) => {
                self.deploy_bundle(
                    &mut log,
                    crate::command::DeploymentBundle {
                        decisions,
                        ..Default::default()
                    },
                )?;
            }

            Command::DeployForms(forms) => {
                self.deploy_bundle(
                    &mut log,
                    crate::command::DeploymentBundle {
                        forms,
                        ..Default::default()
                    },
                )?;
            }

            Command::DeployGenericResources(resources) => {
                self.deploy_bundle(
                    &mut log,
                    crate::command::DeploymentBundle {
                        resources,
                        ..Default::default()
                    },
                )?;
            }

            Command::DeployBundle(bundle) => {
                self.deploy_bundle(&mut log, bundle)?;
            }

            Command::DeleteDecisionInstance {
                instance_key,
                decision_evaluation_key,
            } => {
                // Audit-only retraction: emit the event so the read-model
                // projection deletes the matching decision-instance rows. No core
                // engine state is touched (decision instances are not engine state).
                self.emit(
                    &mut log,
                    Event::DecisionInstanceDeleted {
                        instance_key,
                        decision_evaluation_key,
                    },
                );
            }

            Command::DeleteProcessInstanceHistory { instance_key } => {
                // Only an ENDED instance's history may be deleted (Camunda 8.8).
                // The decision reads ONLY the root's own state: residency of
                // ended instances is replica-local (followers evict terminal
                // shells at apply time, the leader when its exporter catches
                // up, cold spill independently), so anything derived from the
                // resident tree would make replicas emit different events for
                // the same log entry and trip the Raft divergence fail-stop.
                // A live root is resident on every replica (live instances are
                // never evicted; a spilled root is rehydrated as the command's
                // target), and an ended root has ended its whole call-activity
                // tree. An absent root has ended (and been evicted) or never
                // existed on this partition: an idempotent deletion.
                if let Some(instance) = self.state.instances.get(&instance_key) {
                    match instance.state {
                        ProcessInstanceState::Completed | ProcessInstanceState::Terminated => {}
                        live => {
                            return Err(EngineError::InstanceTransitionInvalid {
                                instance_key,
                                from: live.as_str(),
                                to: "DELETED",
                            });
                        }
                    }
                }
                if self.track_dirty_vars {
                    for key in self.state.resident_instance_tree(instance_key) {
                        if !self.state.instances.contains_key(&key) {
                            continue;
                        }
                        self.dirty_vars.remove(&key);
                        self.forgotten_vars.insert(key);
                    }
                }
                self.emit(
                    &mut log,
                    Event::ProcessInstanceHistoryDeleted { instance_key },
                );
            }

            Command::Identity {
                command,
                local_users_enabled,
                stamp_revisions,
            } => {
                // Keys are minted from a local counter and committed only on
                // acceptance, so a rejected command leaves the key space
                // exactly as replay (which folds events, never rejections)
                // rebuilds it.
                let partition = self.partition_id;
                let mut next = self.next_local;
                let decided =
                    self.state
                        .identity
                        .decide(&command, local_users_enabled, &mut || {
                            next = next.saturating_add(1);
                            crate::state::compose_key(partition, next)
                        });
                match decided {
                    Ok(records) => {
                        self.next_local = next;
                        for record in records {
                            // #2803: stamp partition 0's next revision when
                            // the proposer decided every replica stamps (the
                            // flag rides the command, so all replicas emit
                            // the same events); the emit folds it, so each
                            // record gets its own.
                            let revision = if stamp_revisions {
                                self.state.identity.next_revision()
                            } else {
                                0
                            };
                            self.emit(&mut log, Event::IdentityChanged { record, revision });
                        }
                    }
                    Err(r) => {
                        return Err(EngineError::IdentityRejected {
                            kind: r.kind,
                            message: r.message,
                        })
                    }
                }
            }

            Command::CreateClusterVariable {
                tenant_id,
                name,
                value,
                kind,
                metadata,
                distributed,
                revision,
            } => {
                // Zeebe `ClusterVariableCreateProcessor`: a duplicate is
                // rejected on the authoritative partition; a distributed copy
                // upserts the already-validated record — unless it is stale
                // (#3606: not newer than the last revision applied here, a
                // tombstone included), when it is a no-op.
                // #3733: an unmarked entry runs the previous release's
                // semantics (legacy record, last-writer-wins copy).
                let ordered = !self.legacy_config_distribution;
                let state = &self.state.cluster_variables;
                let stored = state.revisions.get(tenant_id.as_deref(), &name);
                let revision = if distributed {
                    if ordered && !distribution_guard::accept_copy(revision, stored) {
                        return Ok((log, queue));
                    }
                    revision
                } else {
                    if state.get(tenant_id.as_deref(), &name).is_some() {
                        return Err(EngineError::ClusterVariableAlreadyExists { tenant_id, name });
                    }
                    authoritative_revision(state.revision)
                };
                let (revision, distributed) = config_record_stamp(ordered, revision, distributed);
                self.emit(
                    &mut log,
                    Event::ClusterVariableCreated {
                        tenant_id,
                        name,
                        value,
                        kind,
                        metadata,
                        revision,
                        distributed,
                    },
                );
            }

            Command::UpdateClusterVariable {
                tenant_id,
                name,
                value,
                metadata,
            } => {
                // Capture the preserved kind in the same turn that validates
                // and commits the update, so the event carries the complete
                // post-mutation record (bar the id): a consumer deriving the
                // response from the proposal's own events then never re-reads
                // live state, where a concurrent delete/recreate could swap
                // the kind under it (PR #1670 review).
                let state = &self.state.cluster_variables;
                let Some(existing) = state.get(tenant_id.as_deref(), &name) else {
                    return Err(EngineError::ClusterVariableNotFound { tenant_id, name });
                };
                let kind = existing.kind;
                let (revision, distributed) = config_record_stamp(
                    !self.legacy_config_distribution,
                    authoritative_revision(state.revision),
                    false,
                );
                self.emit(
                    &mut log,
                    Event::ClusterVariableUpdated {
                        tenant_id,
                        name,
                        value,
                        metadata,
                        kind,
                        revision,
                        distributed,
                    },
                );
            }

            Command::DeleteClusterVariable {
                tenant_id,
                name,
                distributed,
                revision,
            } => {
                let ordered = !self.legacy_config_distribution;
                let state = &self.state.cluster_variables;
                let exists = state.get(tenant_id.as_deref(), &name).is_some();
                let stored = state.revisions.get(tenant_id.as_deref(), &name);
                if !ordered {
                    // #3733: the previous release's delete (no tombstone;
                    // an absent copy is an idempotent no-op).
                    if exists {
                        self.emit(
                            &mut log,
                            Event::ClusterVariableDeleted {
                                tenant_id,
                                name,
                                revision: 0,
                                distributed: false,
                            },
                        );
                    } else if !distributed {
                        return Err(EngineError::ClusterVariableNotFound { tenant_id, name });
                    }
                } else if !distributed {
                    if !exists {
                        return Err(EngineError::ClusterVariableNotFound { tenant_id, name });
                    }
                    let revision = authoritative_revision(state.revision);
                    self.emit(
                        &mut log,
                        Event::ClusterVariableDeleted {
                            tenant_id,
                            name,
                            revision,
                            distributed,
                        },
                    );
                } else if distribution_guard::accept_copy(revision, stored)
                    && (exists || revision != distribution_guard::LEGACY_REVISION)
                {
                    // A revisioned copy records its tombstone even when the
                    // variable is already absent here (#3606), so a stale
                    // create/update delivered after it stays rejected. A
                    // legacy copy of an absent variable stays a no-op.
                    self.emit(
                        &mut log,
                        Event::ClusterVariableDeleted {
                            tenant_id,
                            name,
                            revision,
                            distributed,
                        },
                    );
                }
            }

            Command::CreateGlobalTaskListener {
                listener,
                distributed,
                revision,
            } => {
                // Zeebe `GlobalListenerCreateProcessor`: a duplicate id is
                // rejected on the authoritative partition; a distributed copy
                // upserts the already-validated record unless it is stale
                // (#3606).
                let ordered = !self.legacy_config_distribution;
                let state = &self.state.global_task_listeners;
                let revision = if distributed {
                    if ordered
                        && !distribution_guard::accept_copy(
                            revision,
                            state.revision_of(&listener.id),
                        )
                    {
                        return Ok((log, queue));
                    }
                    revision
                } else {
                    if state.get(&listener.id).is_some() {
                        return Err(EngineError::GlobalTaskListenerAlreadyExists {
                            id: listener.id,
                        });
                    }
                    authoritative_revision(state.revision)
                };
                let (revision, distributed) = config_record_stamp(ordered, revision, distributed);
                self.emit(
                    &mut log,
                    Event::GlobalTaskListenerCreated {
                        listener,
                        revision,
                        distributed,
                    },
                );
            }

            Command::UpdateGlobalTaskListener { mut listener } => {
                // The source is fixed at creation; captured in the committing
                // turn so the event carries the complete post-update record.
                let state = &self.state.global_task_listeners;
                let Some(existing) = state.get(&listener.id) else {
                    return Err(EngineError::GlobalTaskListenerNotFound { id: listener.id });
                };
                listener.source = existing.source;
                let (revision, distributed) = config_record_stamp(
                    !self.legacy_config_distribution,
                    authoritative_revision(state.revision),
                    false,
                );
                self.emit(
                    &mut log,
                    Event::GlobalTaskListenerUpdated {
                        listener,
                        revision,
                        distributed,
                    },
                );
            }

            Command::DeleteGlobalTaskListener {
                id,
                distributed,
                revision,
            } => {
                let ordered = !self.legacy_config_distribution;
                let state = &self.state.global_task_listeners;
                let exists = state.get(&id).is_some();
                if !ordered {
                    // #3733: the previous release's delete.
                    if exists {
                        self.emit(
                            &mut log,
                            Event::GlobalTaskListenerDeleted {
                                id,
                                revision: 0,
                                distributed: false,
                            },
                        );
                    } else if !distributed {
                        return Err(EngineError::GlobalTaskListenerNotFound { id });
                    }
                } else if !distributed {
                    if !exists {
                        return Err(EngineError::GlobalTaskListenerNotFound { id });
                    }
                    let revision = authoritative_revision(state.revision);
                    self.emit(
                        &mut log,
                        Event::GlobalTaskListenerDeleted {
                            id,
                            revision,
                            distributed,
                        },
                    );
                } else if distribution_guard::accept_copy(revision, state.revision_of(&id))
                    && (exists || revision != distribution_guard::LEGACY_REVISION)
                {
                    // Tombstone even when already absent (#3606).
                    self.emit(
                        &mut log,
                        Event::GlobalTaskListenerDeleted {
                            id,
                            revision,
                            distributed,
                        },
                    );
                }
            }

            Command::AcknowledgeDistribution { target, revision } => {
                let pending = match &target {
                    crate::event::DistributionTarget::ClusterVariable { tenant_id, name } => self
                        .state
                        .cluster_variables
                        .pending
                        .get(tenant_id.as_deref(), name),
                    crate::event::DistributionTarget::GlobalTaskListener { id } => self
                        .state
                        .global_task_listeners
                        .pending
                        .get(id)
                        .copied()
                        .unwrap_or(0),
                };
                if pending != 0 && distribution_guard::ack_clears(pending, revision) {
                    self.emit(
                        &mut log,
                        Event::DistributionAcknowledged { target, revision },
                    );
                }
            }

            Command::EvaluateDecision {
                decision,
                variables,
            } => {
                // Zeebe `DecisionEvaluationEvaluateProcessor`: resolve, evaluate,
                // and record the evaluation (successful or failed) under a freshly
                // minted evaluation key, with no process instance.
                let deployed = match &decision {
                    crate::command::DecisionReference::Id(id) => self.state.decisions.get(id),
                    crate::command::DecisionReference::Key(key) => self.state.decision_by_key(*key),
                }
                .cloned()
                .ok_or_else(|| EngineError::DecisionNotFound {
                    reference: match &decision {
                        crate::command::DecisionReference::Id(id) => format!("id '{id}'"),
                        crate::command::DecisionReference::Key(key) => format!("key {key}"),
                    },
                })?;
                let result = crate::dmn::evaluate(&deployed.drg, &deployed.decision_id, &variables);
                let event =
                    self.decision_evaluated_event(&deployed, result, 0, 0, ElementId::default());
                self.emit(&mut log, event);
            }

            Command::CreateInstance {
                process_id,
                variables,
                tags,
                business_id,
                process_definition_key,
                version,
            } => {
                check_business_id(business_id.as_deref())?;
                // Resolve the requested version to a concrete deployed
                // definition (Zeebe parity):
                //   * an explicit definition key selects that exact version
                //     (creation-by-key — the key already identifies the version);
                //   * else an explicit positive version number selects that
                //     version of `process_id` (creation-by-id + version);
                //   * else the latest version of `process_id`.
                let process = match (
                    process_definition_key.filter(|k| *k != 0),
                    version.filter(|v| *v > 0),
                ) {
                    (Some(key), _) => self.state.process_by_key(key).ok_or_else(|| {
                        EngineError::ProcessNotFound {
                            process_id: process_id.clone(),
                        }
                    })?,
                    (None, Some(v)) => {
                        self.state.process_version(&process_id, v).ok_or_else(|| {
                            EngineError::ProcessNotFound {
                                process_id: process_id.clone(),
                            }
                        })?
                    }
                    // Unpinned: the highest version that is not suspended
                    // (#2177). When every version is suspended, fall through to
                    // the latest so the check below reports the suspension.
                    (None, None) => self
                        .state
                        .latest_active_process(&process_id)
                        .or_else(|| self.state.processes.get(&process_id))
                        .ok_or_else(|| EngineError::ProcessNotFound {
                            process_id: process_id.clone(),
                        })?,
                };
                let resolved_key = process.key;
                // A suspended definition version admits no new instance
                // (Camunda 8.11 definition suspension, #2177).
                if !definition_suspension::creation_allowed(
                    self.state
                        .suspended_process_definitions
                        .contains(&resolved_key),
                ) {
                    return Err(EngineError::ProcessDefinitionSuspended {
                        process_id: process.definition.id.clone(),
                        process_definition_key: resolved_key,
                    });
                }
                // A definition fenced by an in-flight deletion admits no new
                // instance on this partition (#2279): retryable.
                if self.state.creation_blocked_by_deletion(&resolved_key) {
                    return Err(self.creation_refusal(resolved_key));
                }
                // A by-key request may carry an empty `process_id`; use the
                // resolved definition's id so the event and indices are coherent.
                let process_id = process.definition.id.clone();
                let start_event = process.definition.start_event.clone();
                self.start_instance(
                    &mut log,
                    &mut queue,
                    process_id,
                    start_event,
                    variables,
                    tags,
                    business_id,
                    resolved_key,
                );
            }

            Command::CompleteJob {
                job_key,
                attribution,
                lease_token,
                variables,
                adhoc_result,
                task_listener_result,
                business_id,
            } => {
                // Idempotent replay (#1181): the same fence re-asserting the
                // outcome it already recorded is a no-op success on any replica.
                if self.is_settlement_replay(
                    job_key,
                    lease_token.as_deref(),
                    state::JobSettlementOutcome::Completed,
                ) {
                    return Ok((log, queue));
                }
                // The same fence asserting a DIFFERENT outcome is a conflict,
                // not a replay: the token settles one activation exactly once.
                // Rejected explicitly here because a retryable failure leaves
                // the job `Created` with its token, so the ordinary checks
                // below would let the same activation settle a second time.
                if self.settlement_conflict(
                    job_key,
                    lease_token.as_deref(),
                    state::JobSettlementOutcome::Completed,
                ) {
                    return Err(EngineError::JobLeaseMismatch { job_key });
                }
                let job = self
                    .state
                    .jobs
                    .get(&job_key)
                    .ok_or(EngineError::JobNotFound { job_key })?;
                // Zeebe parity (#1401): a terminal-settled job is CONSUMED
                // (Zeebe deletes the entity on completion/cancellation/error),
                // so re-completing it is NOT_FOUND. Only a live-but-parked job
                // (`Failed` — no retries left, incident raised, recoverable via
                // `UpdateJobRetries` + `ResolveIncident`) is INVALID_STATE.
                if matches!(
                    job.state,
                    state::JobState::Completed
                        | state::JobState::Errored
                        | state::JobState::Canceled
                ) {
                    return Err(EngineError::JobNotFound { job_key });
                }
                if job.state == state::JobState::Failed {
                    return Err(EngineError::JobNotActive { job_key });
                }
                Self::validate_job_lease(job, lease_token.as_deref(), true)?;
                // A job must have been activated at least once. For leased jobs,
                // the fence above also requires the current activation token. Under lenient
                // completion (leader-local locks; see `lenient_completion`) the
                // activation may not have been replicated to this engine, so the
                // latch is not required.
                if !self.lenient_completion() && !job.activated {
                    return Err(EngineError::JobNotActivated { job_key });
                }
                let instance_key = job.instance_key;
                let element_instance_key = job.element_instance_key;
                let element_id = job.element_id.clone();
                let created_at = job.created_at;
                let job_type = job.job_type.clone();
                // The activating worker, stamped from the live job at the
                // completion site so a *successful* completion carries it forward
                // for read-model/export attribution (symmetric with the
                // `JobFailed` / `JobErrorThrown` paths). `Job.worker` is cleared
                // on completion, so it must be captured here before the job is
                // removed from state. `attribution_worker()` normalizes a
                // snapshot-restored empty worker (`Some("")`) to `None`, so a
                // pre-normalization snapshot can never leak an empty attribution.
                let worker = Self::terminal_worker(job, attribution.as_ref());
                let job_kind = job.kind;

                // A task-listener job (ADR 0037 §6) gates a user task's deferred
                // transition. Validate the completion up-front so a bad one is
                // rejected wholesale: task-listener jobs may not carry variables,
                // deny is only honoured on assigning/updating/completing, and a
                // denial cannot also carry corrections (Zeebe parity).
                if let state::JobKind::TaskListener {
                    event_type,
                    user_task_key,
                    ..
                } = job_kind
                {
                    let result = task_listener_result.clone().unwrap_or_default();
                    if !variables.is_empty() {
                        return Err(EngineError::TaskListenerJobWithVariables { job_key });
                    }
                    if result.denied && !result.corrections.is_empty() {
                        return Err(EngineError::TaskListenerDenyWithCorrections { job_key });
                    }
                    if result.denied && !Self::task_event_supports_deny(event_type) {
                        return Err(EngineError::TaskListenerDenyNotSupported { job_key });
                    }
                    // A creating listener cannot correct the assignee when the
                    // task already declares an initial assignee (Zeebe parity).
                    if matches!(event_type, crate::model::TaskListenerEventType::Creating)
                        && result.corrections.assignee.is_some()
                        && self
                            .state
                            .user_tasks
                            .get(&user_task_key)
                            .map(|t| {
                                // An initial assignee may already be applied to the
                                // record, or (when `assigning` listeners exist) be
                                // stripped off and carried on the pending creating
                                // transition for later routing — either forbids a
                                // creating assignee correction (Zeebe parity).
                                t.assignee.is_some()
                                    || t.pending
                                        .as_ref()
                                        .map(|p| p.assignee.is_some())
                                        .unwrap_or(false)
                            })
                            .unwrap_or(false)
                    {
                        return Err(EngineError::TaskListenerAssigneeCorrectionOnCreating {
                            user_task_key,
                        });
                    }
                }

                // Ad-hoc agent job completion (ADR 0023 seam 2 / #614 gap 4):
                // validate the activate-element instructions up-front so a bad
                // turn is rejected wholesale (Zeebe parity) before any
                // `JobCompleted` or activation side effect applies. The check
                // only fires for a container's agent job (its element id is in
                // the ad-hoc catalog); the tools' own jobs are not, so they fall
                // through unchanged.
                if let Some(result) = adhoc_result.as_ref() {
                    if let Some(def) = self.adhoc_def_of(instance_key, &element_id) {
                        // Every activated id must name one of the container's
                        // tools (Zeebe NOT_FOUND, checked first — see
                        // JobCompleteProcessor.checkAdHocSubprocessActivationTargetsAreValid);
                        // otherwise the loop would mint a phantom child that
                        // immediately completes.
                        Self::validate_adhoc_activation_targets(
                            &def,
                            instance_key,
                            &result.activate_elements,
                        )?;
                        // Asserting the completion condition is fulfilled while
                        // also requesting activations is contradictory (Zeebe
                        // INVALID_ARGUMENT — checkAdHocSubProcessCompletionCondition
                        // NotFulfilledForElementActivation).
                        if result.completion_condition_fulfilled
                            && !result.activate_elements.is_empty()
                        {
                            return Err(EngineError::AdHocActivateWithCompletion { job_key });
                        }
                    }
                }

                // Camunda 8.10 business-id assignment on completion, validated
                // last (JobCompleteProcessor order) so every rejection leaves
                // the job open; `Some` only when a new id is actually assigned.
                let assign_business_id =
                    self.validate_business_id_assignment(instance_key, business_id)?;
                if let Some(business_id) = assign_business_id {
                    self.emit(
                        &mut log,
                        Event::ProcessInstanceBusinessIdAssigned {
                            instance_key,
                            business_id,
                        },
                    );
                }

                self.record_settlement(
                    &mut log,
                    job_key,
                    instance_key,
                    state::JobSettlementOutcome::Completed,
                );
                self.emit(
                    &mut log,
                    Event::JobCompleted {
                        job_key,
                        instance_key,
                        created_at,
                        job_type,
                        worker,
                        completed_at: self.now,
                        // Stamped centrally in `emit` (#1440).
                        deadline: None,
                    },
                );
                if !variables.is_empty() {
                    // #1437 (Zeebe parity): an execution-listener job's completion
                    // variables are written as LOCAL variables of the listener's
                    // element instance (Zeebe VARIABLE CREATED at the element's
                    // scopeKey) — they do NOT propagate to the defining ancestor
                    // or the process root. Later listeners in the chain and the
                    // element's own behaviour still read them through the scope
                    // chain (an element-local binding shadows the root). This is
                    // also the sole local writer for a terminate end's end chain:
                    // the #985/#1430 shadow-mirror it replaces would journal the
                    // same write a second time.
                    if matches!(job_kind, state::JobKind::ExecutionListener { .. }) {
                        // An element parked mid-chain on a journal from BEFORE
                        // listener-scope registration existed (or a join opened
                        // before its accepted activation registered one) has no
                        // scope yet: register it idempotently, or the local
                        // write below would be unreadable to the rest of the
                        // chain. A registered scope emits nothing.
                        for event in self.local_element_variable_events(
                            instance_key,
                            element_instance_key,
                            variables,
                            &[],
                        ) {
                            self.emit(&mut log, event);
                        }
                    } else {
                        // Job result variables: task-local when the element has
                        // output mappings (#1533), otherwise propagated from the
                        // task's flow scope upward (see
                        // `completion_variable_events`).
                        for event in self.completion_variable_events(
                            instance_key,
                            element_instance_key,
                            &element_id,
                            variables,
                            &[],
                        ) {
                            self.emit(&mut log, event);
                        }
                    }
                }
                // A task-listener job: its completion advances (or denies) the
                // user task's deferred transition rather than resuming a token.
                if let state::JobKind::TaskListener {
                    event_type,
                    index,
                    user_task_key,
                } = job_kind
                {
                    let result = task_listener_result.unwrap_or_default();
                    if result.denied {
                        // The transition is rejected: clear the pending state so
                        // the task returns to its prior available state. The
                        // reason is journaled on the resolution event.
                        self.emit(
                            &mut log,
                            Event::UserTaskTransitionResolved {
                                user_task_key,
                                instance_key,
                                denied: Some(result.denied_reason.unwrap_or_default()),
                            },
                        );
                    } else {
                        if !result.corrections.is_empty() {
                            self.emit(
                                &mut log,
                                Event::UserTaskCorrectionsApplied {
                                    user_task_key,
                                    instance_key,
                                    corrections: result.corrections,
                                },
                            );
                        }
                        queue.push_back(Step::AdvanceTaskListener {
                            user_task_key,
                            event_type,
                            index,
                        });
                    }
                }
                // An execution-listener job (ADR 0037): its completion advances the
                // element's listener chain rather than resuming the token. The
                // JobCompleted + variable merge above still apply (a listener may
                // contribute variables that later listeners and the element see).
                else if let state::JobKind::ExecutionListener {
                    event_type,
                    index,
                    scope,
                } = job_kind
                {
                    queue.push_back(Step::AdvanceListener {
                        instance_key,
                        element_instance_key,
                        element_id,
                        event_type,
                        index,
                        scope,
                    });
                } else if self.adhoc_def_of(instance_key, &element_id).is_some() {
                    // An ad-hoc container's agent job: instead of resuming the
                    // container token, drive the activate-element loop (ADR 0023
                    // seam 2). The container element id is in the definition's
                    // ad-hoc catalog; ordinary jobs (including the tools' own jobs)
                    // are not, so they fall through to the normal token resume.
                    let container_key = element_instance_key;
                    let result = adhoc_result.unwrap_or_default();
                    if result.completion_condition_fulfilled {
                        // The agent asserts the container's completion condition is
                        // met (Camunda `isCompletionConditionFulfilled`): complete
                        // now, cancelling any tools still running so none is orphaned
                        // (ADR 0023 seam 4). This is honoured independently of the
                        // engine-side `<completionCondition>` FEEL (evaluated per
                        // tool completion), so an agent can end the loop even when no
                        // static condition is declared.
                        queue.push_back(Step::CompleteAdHoc {
                            instance_key,
                            container_key,
                            cancel: true,
                        });
                    } else {
                        // Ordinary turn (possibly `cancelRemainingInstances`):
                        // shared with the external activate-activities command
                        // (#614 gap 3) so both seams activate identically.
                        self.enqueue_adhoc_turn(
                            &mut queue,
                            instance_key,
                            container_key,
                            result.activate_elements,
                            result.cancel_remaining_instances,
                        );
                    }
                } else {
                    // The parked service-task token resumes from ACTIVATED.
                    queue.push_back(Step::Complete {
                        instance_key,
                        element_instance_key,
                        element_id,
                    });
                }
            }

            Command::AssignUserTask {
                user_task_key,
                assignee,
                allow_override,
            } => {
                let task = self
                    .state
                    .user_tasks
                    .get(&user_task_key)
                    .ok_or(EngineError::UserTaskNotFound { user_task_key })?;
                // Zeebe parity (#1401): a terminal user task is CONSUMED (Zeebe
                // deletes the entity on completion/cancellation), so operating
                // on it is NOT_FOUND. Only a live task mid-listener-transition
                // (`pending`) is INVALID_STATE.
                if task.state != state::UserTaskState::Created {
                    return Err(EngineError::UserTaskNotFound { user_task_key });
                }
                if task.pending.is_some() {
                    return Err(EngineError::UserTaskNotActive { user_task_key });
                }
                // Mirror Camunda: when override is disallowed and the task is
                // already assigned, reject so it must be unassigned first.
                if !allow_override && task.assignee.is_some() {
                    return Err(EngineError::UserTaskAlreadyAssigned { user_task_key });
                }
                let instance_key = task.instance_key;
                let element_instance_key = task.element_instance_key;
                let element_id = task.element_id.clone();
                let listeners = self.task_listeners_of(
                    instance_key,
                    &element_id,
                    crate::model::TaskListenerEventType::Assigning,
                );
                if let Some(first) = listeners.first().cloned() {
                    // Defer the assignment behind the assigning listener chain.
                    let pending = state::PendingUserTaskTransition {
                        event_type: crate::model::TaskListenerEventType::Assigning,
                        assignee: Some(assignee),
                        update: None,
                        variables: std::collections::BTreeMap::new(),
                        corrections: crate::model::UserTaskCorrections::default(),
                        chain: Vec::new(),
                        interrupting_boundary: None,
                    };
                    for event in self.start_task_listener_chain(
                        user_task_key,
                        instance_key,
                        element_instance_key,
                        &element_id,
                        crate::model::TaskListenerEventType::Assigning,
                        pending,
                        &first,
                        None,
                    ) {
                        self.emit(&mut log, event);
                    }
                } else {
                    self.emit(
                        &mut log,
                        Event::UserTaskAssigned {
                            user_task_key,
                            instance_key,
                            assignee: Some(assignee),
                            assigned_at: self.assignment_instant(),
                        },
                    );
                }
            }

            Command::UnassignUserTask { user_task_key } => {
                let task = self
                    .state
                    .user_tasks
                    .get(&user_task_key)
                    .ok_or(EngineError::UserTaskNotFound { user_task_key })?;
                // Zeebe parity (#1401): terminal => consumed => NOT_FOUND; only
                // a live task mid-listener-transition is INVALID_STATE.
                if task.state != state::UserTaskState::Created {
                    return Err(EngineError::UserTaskNotFound { user_task_key });
                }
                if task.pending.is_some() {
                    return Err(EngineError::UserTaskNotActive { user_task_key });
                }
                let instance_key = task.instance_key;
                let element_instance_key = task.element_instance_key;
                let element_id = task.element_id.clone();
                let listeners = self.task_listeners_of(
                    instance_key,
                    &element_id,
                    crate::model::TaskListenerEventType::Assigning,
                );
                if let Some(first) = listeners.first().cloned() {
                    let pending = state::PendingUserTaskTransition {
                        event_type: crate::model::TaskListenerEventType::Assigning,
                        assignee: None,
                        update: None,
                        variables: std::collections::BTreeMap::new(),
                        corrections: crate::model::UserTaskCorrections::default(),
                        chain: Vec::new(),
                        interrupting_boundary: None,
                    };
                    for event in self.start_task_listener_chain(
                        user_task_key,
                        instance_key,
                        element_instance_key,
                        &element_id,
                        crate::model::TaskListenerEventType::Assigning,
                        pending,
                        &first,
                        None,
                    ) {
                        self.emit(&mut log, event);
                    }
                } else {
                    self.emit(
                        &mut log,
                        Event::UserTaskAssigned {
                            user_task_key,
                            instance_key,
                            assignee: None,
                            assigned_at: self.assignment_instant(),
                        },
                    );
                }
            }

            Command::UpdateUserTask {
                user_task_key,
                changeset,
            } => {
                let task = self
                    .state
                    .user_tasks
                    .get(&user_task_key)
                    .ok_or(EngineError::UserTaskNotFound { user_task_key })?;
                // Zeebe parity (#1401): terminal => consumed => NOT_FOUND; only
                // a live task mid-listener-transition is INVALID_STATE.
                if task.state != state::UserTaskState::Created {
                    return Err(EngineError::UserTaskNotFound { user_task_key });
                }
                if task.pending.is_some() {
                    return Err(EngineError::UserTaskNotActive { user_task_key });
                }
                let instance_key = task.instance_key;
                let element_instance_key = task.element_instance_key;
                let element_id = task.element_id.clone();
                // Normalise empty-string dates to "reset" (None), matching the
                // REST contract ("Reset by providing an empty String").
                let normalize =
                    |d: Option<String>| -> Option<String> { d.filter(|s| !s.is_empty()) };
                let candidate_groups = changeset.candidate_groups;
                let candidate_users = changeset.candidate_users;
                let due_date = changeset.due_date.map(normalize);
                let follow_up_date = changeset.follow_up_date.map(normalize);
                let priority = changeset.priority;
                let listeners = self.task_listeners_of(
                    instance_key,
                    &element_id,
                    crate::model::TaskListenerEventType::Updating,
                );
                if let Some(first) = listeners.first().cloned() {
                    let pending = state::PendingUserTaskTransition {
                        event_type: crate::model::TaskListenerEventType::Updating,
                        assignee: None,
                        update: Some(state::PendingUserTaskUpdate {
                            candidate_groups,
                            candidate_users,
                            due_date,
                            follow_up_date,
                            priority,
                        }),
                        variables: std::collections::BTreeMap::new(),
                        corrections: crate::model::UserTaskCorrections::default(),
                        chain: Vec::new(),
                        interrupting_boundary: None,
                    };
                    for event in self.start_task_listener_chain(
                        user_task_key,
                        instance_key,
                        element_instance_key,
                        &element_id,
                        crate::model::TaskListenerEventType::Updating,
                        pending,
                        &first,
                        None,
                    ) {
                        self.emit(&mut log, event);
                    }
                } else {
                    self.emit(
                        &mut log,
                        Event::UserTaskUpdated {
                            user_task_key,
                            instance_key,
                            candidate_groups,
                            candidate_users,
                            due_date,
                            follow_up_date,
                            priority,
                        },
                    );
                }
            }

            Command::CompleteUserTask {
                user_task_key,
                variables,
            } => {
                let task = self
                    .state
                    .user_tasks
                    .get(&user_task_key)
                    .ok_or(EngineError::UserTaskNotFound { user_task_key })?;
                // Zeebe parity (#1401): completion/cancellation CONSUMES the
                // user task (Zeebe deletes the entity), so re-completing it is
                // NOT_FOUND — never the INVALID_STATE of a live task that is
                // merely mid-listener-transition (`pending`).
                if task.state != state::UserTaskState::Created {
                    return Err(EngineError::UserTaskNotFound { user_task_key });
                }
                if task.pending.is_some() {
                    return Err(EngineError::UserTaskNotActive { user_task_key });
                }
                let instance_key = task.instance_key;
                let element_instance_key = task.element_instance_key;
                let element_id = task.element_id.clone();

                let listeners = self.task_listeners_of(
                    instance_key,
                    &element_id,
                    crate::model::TaskListenerEventType::Completing,
                );
                if let Some(first) = listeners.first().cloned() {
                    // Defer completion behind the completing listener chain; the
                    // completion variables ride on the pending transition and are
                    // applied when the chain drains.
                    let pending = state::PendingUserTaskTransition {
                        event_type: crate::model::TaskListenerEventType::Completing,
                        assignee: None,
                        update: None,
                        variables,
                        corrections: crate::model::UserTaskCorrections::default(),
                        chain: Vec::new(),
                        interrupting_boundary: None,
                    };
                    for event in self.start_task_listener_chain(
                        user_task_key,
                        instance_key,
                        element_instance_key,
                        &element_id,
                        crate::model::TaskListenerEventType::Completing,
                        pending,
                        &first,
                        None,
                    ) {
                        self.emit(&mut log, event);
                    }
                } else {
                    self.emit(
                        &mut log,
                        Event::UserTaskCompleted {
                            user_task_key,
                            instance_key,
                            completed_at: self.now,
                        },
                    );
                    if !variables.is_empty() {
                        // User-task completion variables: task-local when the
                        // element has output mappings (#1533), otherwise
                        // propagated from the task's flow scope upward.
                        for event in self.completion_variable_events(
                            instance_key,
                            element_instance_key,
                            &element_id,
                            variables,
                            &[],
                        ) {
                            self.emit(&mut log, event);
                        }
                    }
                    // The parked user-task token resumes from ACTIVATED.
                    queue.push_back(Step::Complete {
                        instance_key,
                        element_instance_key,
                        element_id,
                    });
                }
            }

            Command::ActivateJobs {
                job_type,
                worker,
                max_jobs,
                timeout,
                now,
                fetch_variables,
                with_lease,
            } => {
                // #2578: one activation batch is bounded by the fan-out cap.
                let max_jobs = fanout_budget::truncate(max_jobs, self.fanout_cap);
                let keys = self.select_activatable_job_keys(&job_type, max_jobs, now, with_lease);
                self.apply_activation_plan(
                    &mut log,
                    ActivationPlan {
                        job_keys: keys,
                        worker,
                        timeout,
                        now,
                        options: crate::JobActivationOptions {
                            fetch_variables,
                            with_lease,
                        },
                        durable: false,
                    },
                );
            }
            Command::ActivateJobsByKey {
                mut job_keys,
                worker,
                timeout,
                now,
                fetch_variables,
                with_lease,
            } => {
                // #2578: a planned batch is bounded by the fan-out cap too.
                job_keys.truncate(self.activation_keys_within_cap(&job_keys).len());
                self.apply_activation_plan(
                    &mut log,
                    ActivationPlan {
                        job_keys,
                        worker,
                        timeout,
                        now,
                        options: crate::JobActivationOptions {
                            fetch_variables,
                            with_lease,
                        },
                        durable: true,
                    },
                );
            }

            Command::ExpireJobs { now } => {
                self.expire_job_locks(&mut log, now, None);
            }
            Command::ExpireJobsByDurability { now, durable } => {
                self.expire_job_locks(&mut log, now, Some(durable));
            }

            Command::TriggerTimers { now } => {
                let holds = std::mem::take(&mut self.timer_holds);
                // Collect every due timer (deterministic order by key) and fire
                // them ONE AT A TIME, each drained to quiescence before the next
                // fires (#1712, Zeebe parity): Zeebe writes one TIMER TRIGGER
                // command per due timer and processes each to completion in key
                // order, so an earlier-due catch timer's follow-ups (its
                // completion, the next element's activation and job) precede a
                // later boundary timer's interruption of its activity. The
                // fixpoint loop pops the next fire only at quiescence (see
                // `pending_timer_fires`). A boundary timer whose activity an
                // earlier fire interrupted is disarmed by then and skipped
                // (Zeebe rejects that second TRIGGER).
                let due: Vec<(u64, Key)> = self
                    .state
                    .timers
                    .values()
                    .filter(|t| {
                        t.state == state::TimerState::Created
                            && t.due_at <= now
                            // A suspended instance makes no progress: its timers
                            // do not fire until it is resumed (Camunda parity).
                            && !self.element_is_halted(t.instance_key, t.element_instance_key)
                            // Held by the host (#2104): stays armed, retried
                            // on a later tick.
                            && !holds.contains(&t.instance_key)
                    })
                    .map(|t| (t.due_at, t.key))
                    .collect();
                // Process-level start timers fire after the in-instance timers
                // (deterministic by key), each creating a new instance.
                // Under disk-pressure start shedding (#2277) a due start
                // timer is held: it stays armed and fires on the first tick
                // after pressure clears.
                let start_decision = start_admission::decide(
                    self.start_admission_shed,
                    start_admission::StartTrigger::Timer,
                );
                let due_starts: Vec<(u64, Key)> = if start_decision
                    == start_admission::StartDecision::Start
                {
                    self.state
                        .start_timers
                        .values()
                        .filter_map(|t| t.due_at.filter(|d| *d <= now).map(|d| (d, t.timer_key)))
                        .collect()
                } else {
                    Vec::new()
                };
                // Expiry candidates, each read at most the fan-out cap deep
                // (the deadline indexes, #2204), oldest deadline first.
                // Messages reserved by an in-flight remote delivery (#1949)
                // are skipped by the collector itself (#2578).
                let cap = fanout_budget::tick_budget(self.fanout_cap);
                let expired = self.state.expired_buffered_messages_by_deadline(now, cap);
                let expired_starts = self.state.expired_deferred_starts(now, cap);
                // Rotation: the source holding the oldest due item takes the
                // indivisible remainder (#2662 review). Starvation is ruled
                // out by the kernel clamping the budget to >= one per source.
                let rotate = fanout_budget::oldest_source([
                    due.iter().map(|&(at, _)| at).min(),
                    due_starts.iter().map(|&(at, _)| at).min(),
                    expired.first().map(|&(at, _)| at),
                    self.state.oldest_expired_deferred_start_deadline(now),
                ]);
                // #2662: the four sources share ONE fan-out budget per tick
                // (not a full cap each), split by the pure kernel so no
                // source starves another; each takes its oldest due items
                // first and the rest stays due for a later tick.
                let grant = fanout_budget::share_tick_budget(
                    [
                        due.len(),
                        due_starts.len(),
                        expired.len(),
                        expired_starts.len(),
                    ],
                    self.fanout_cap,
                    rotate,
                );
                let due = fanout::earliest_first_within(due, grant[0]);
                let due_starts = fanout::earliest_first_within(due_starts, grant[1]);
                let mut expired: Vec<Key> = expired
                    .into_iter()
                    .take(grant[2])
                    .map(|(_, key)| key)
                    .collect();
                expired.sort_unstable();
                let expired_starts = if grant[3] < expired_starts.len() {
                    self.state.expired_deferred_starts(now, grant[3])
                } else {
                    expired_starts
                };
                // Expire buffered messages past their deadline (#1874, Zeebe
                // `MessageTimeToLiveChecker` → `MessageIntent.EXPIRE`),
                // deterministic by message key.
                // Read from the deadline index (#2204): O(expired × log n),
                // not a scan of the whole buffer per sweep.
                for message_key in expired {
                    self.emit(
                        &mut log,
                        Event::MessageExpired {
                            message_key,
                            partition: self.partition_id,
                        },
                    );
                }
                // Expire deferred message starts (#2137) past their TTL even
                // while the lock's holder is still running: otherwise every
                // TTL publish against a long-lived holder would stay queued
                // (heap and snapshot growth) until the lock is released.
                for (process_id, correlation_key, message_key) in expired_starts {
                    self.emit(
                        &mut log,
                        Event::MessageStartDeferredRemoved {
                            partition: self.partition_id,
                            process_id,
                            correlation_key,
                            message_key,
                        },
                    );
                }
                self.pending_timer_fires.extend(
                    due.into_iter()
                        .map(PendingTimerFire::Timer)
                        .chain(due_starts.into_iter().map(PendingTimerFire::Start)),
                );
            }

            Command::FailJob {
                job_key,
                attribution,
                lease_token,
                retries,
                error_message,
                retry_back_off,
                variables,
            } => {
                // Idempotent replay (#1181): the same fence re-asserting the
                // outcome it already recorded is a no-op success on any replica.
                if self.is_settlement_replay(
                    job_key,
                    lease_token.as_deref(),
                    state::JobSettlementOutcome::Failed,
                ) {
                    return Ok((log, queue));
                }
                // The same fence asserting a DIFFERENT outcome is a conflict,
                // not a replay: the token settles one activation exactly once.
                if self.settlement_conflict(
                    job_key,
                    lease_token.as_deref(),
                    state::JobSettlementOutcome::Failed,
                ) {
                    return Err(EngineError::JobLeaseMismatch { job_key });
                }
                let job = self
                    .state
                    .jobs
                    .get(&job_key)
                    .ok_or(EngineError::JobNotFound { job_key })?;
                // Zeebe parity (#1401): a terminal-settled job is CONSUMED, so
                // settling it again is NOT_FOUND. Only a live-but-parked job
                // (`Failed` — no retries left, incident raised) is
                // INVALID_STATE.
                if matches!(
                    job.state,
                    state::JobState::Completed
                        | state::JobState::Errored
                        | state::JobState::Canceled
                ) {
                    return Err(EngineError::JobNotFound { job_key });
                }
                if job.state == state::JobState::Failed {
                    return Err(EngineError::JobNotActive { job_key });
                }
                Self::validate_job_lease(job, lease_token.as_deref(), true)?;
                // Like completion, failing a job requires that it was activated
                // (unless lenient completion allows leader-local activation).
                if !self.lenient_completion() && !job.activated {
                    return Err(EngineError::JobNotActivated { job_key });
                }
                let instance_key = job.instance_key;
                let element_instance_key = job.element_instance_key;
                let element_id = job.element_id.clone();
                let worker = Self::terminal_worker(job, attribution.as_ref());
                let retries = retries.max(0);
                // Camunda 8 v2 `retryBackOff` (#933): a positive backoff with
                // retries left defers re-activation until `now + backoff`;
                // zero/absent (negatives are clamped to zero at the boundary)
                // is retryable immediately; with no retries left the job parks
                // with an incident, so a backoff is meaningless and dropped.
                let retry_backoff_until = (retries > 0 && retry_back_off > 0)
                    .then(|| self.now.saturating_add(retry_back_off));

                // Camunda `JobFailRequest.variables` (#2614): instantiated at
                // the LOCAL scope of the job's element instance, before the
                // failure is recorded (Zeebe's JobFailProcessor order).
                // A task without a registered variable scope gets one first
                // (`local_element_variable_events` registers it), so the write
                // never collapses into — and overwrites — the enclosing scope.
                if !variables.is_empty() {
                    for event in self.local_element_variable_events(
                        instance_key,
                        element_instance_key,
                        variables,
                        &[],
                    ) {
                        self.emit(&mut log, event);
                    }
                }
                self.record_settlement(
                    &mut log,
                    job_key,
                    instance_key,
                    state::JobSettlementOutcome::Failed,
                );
                self.emit(
                    &mut log,
                    Event::JobFailed {
                        job_key,
                        instance_key,
                        retries,
                        worker,
                        error_message: Some(limit_error_message(error_message.clone())),
                        retry_backoff_until,
                    },
                );
                // No retries left: park the job and raise an incident so the
                // instance stops making progress on this token.
                if retries == 0 {
                    let incident_key = self.mint_key();
                    self.emit(
                        &mut log,
                        Event::IncidentRaised {
                            incident_key,
                            instance_key,
                            element_instance_key,
                            element_id,
                            kind: state::IncidentKind::JobNoRetries,
                            redrive: None,
                            reason: error_message,
                            job_key: Some(job_key),
                            created_at: self.now,
                        },
                    );
                }
            }

            Command::ThrowJobError {
                job_key,
                attribution,
                lease_token,
                error_code,
                error_message,
                variables,
            } => {
                // Idempotent replay (#1181): the same fence re-asserting the
                // outcome it already recorded is a no-op success on any replica.
                if self.is_settlement_replay(
                    job_key,
                    lease_token.as_deref(),
                    state::JobSettlementOutcome::ErrorThrown,
                ) {
                    return Ok((log, queue));
                }
                // The same fence asserting a DIFFERENT outcome is a conflict,
                // not a replay: the token settles one activation exactly once.
                if self.settlement_conflict(
                    job_key,
                    lease_token.as_deref(),
                    state::JobSettlementOutcome::ErrorThrown,
                ) {
                    return Err(EngineError::JobLeaseMismatch { job_key });
                }
                let job = self
                    .state
                    .jobs
                    .get(&job_key)
                    .ok_or(EngineError::JobNotFound { job_key })?;
                // Zeebe parity (#1401): a terminal-settled job is CONSUMED, so
                // settling it again is NOT_FOUND. Only a live-but-parked job
                // (`Failed` — no retries left, incident raised) is
                // INVALID_STATE.
                if matches!(
                    job.state,
                    state::JobState::Completed
                        | state::JobState::Errored
                        | state::JobState::Canceled
                ) {
                    return Err(EngineError::JobNotFound { job_key });
                }
                if job.state == state::JobState::Failed {
                    return Err(EngineError::JobNotActive { job_key });
                }
                if !self.lenient_completion() && !job.activated {
                    return Err(EngineError::JobNotActivated { job_key });
                }
                let instance_key = job.instance_key;
                let element_instance_key = job.element_instance_key;
                let task_element_id = job.element_id.clone();
                let worker = Self::terminal_worker(job, attribution.as_ref());

                Self::validate_job_lease(job, lease_token.as_deref(), true)?;
                // #4839: nothing is journaled, so the job keeps its lock and
                // retries and can still be completed or failed.
                if let Some(rejection) = self.listener_job_error_rejection(job) {
                    return Err(rejection);
                }
                // The job is consumed by the thrown error either way.
                self.record_settlement(
                    &mut log,
                    job_key,
                    instance_key,
                    state::JobSettlementOutcome::ErrorThrown,
                );
                self.emit(
                    &mut log,
                    Event::JobErrorThrown {
                        job_key,
                        instance_key,
                        error_code: error_code.clone(),
                        worker,
                        error_message: Some(limit_error_message(error_message.clone())),
                    },
                );

                match self.find_error_catch(
                    instance_key,
                    &task_element_id,
                    element_instance_key,
                    &error_code,
                ) {
                    // Caught by an error event sub-process (#1555): always
                    // interrupting — its host scope's other work (the throwing
                    // task included) is torn down and the event sub-process
                    // runs alone in it. The error's variables are seeded at the
                    // host scope, like a boundary catch seeds its scope.
                    Some(boundary::ThrowCatch::EventSubProcess {
                        scope_eik, esp_id, ..
                    }) => {
                        self.trigger_event_subprocess(
                            &mut log,
                            &mut queue,
                            instance_key,
                            scope_eik,
                            esp_id,
                            true,
                        );
                        if !variables.is_empty() {
                            for event in self.propagated_updates(
                                instance_key,
                                scope_eik,
                                variables,
                                true,
                                &[],
                            ) {
                                self.emit(&mut log, event);
                            }
                        }
                    }
                    // Caught: interrupt the catching activity (the throwing task
                    // itself, or an enclosing sub-process) and run the boundary
                    // event's error-handling path.
                    Some(boundary::ThrowCatch::Boundary {
                        boundary_id,
                        caught_eik,
                        caught_element_id,
                        ..
                    }) => {
                        // Capture the catching activity's scope before completing
                        // it (completion clears its scope entry); the boundary
                        // event runs in that same scope.
                        let boundary_scope = self.scope_of(instance_key, caught_eik);
                        // When caught at an enclosing sub-process, terminate its
                        // whole inner scope (including the throwing task) first.
                        let [terminating, terminated] = boundary::termination_events(
                            instance_key,
                            caught_eik,
                            caught_element_id,
                        );
                        self.emit(&mut log, terminating);
                        if caught_eik != element_instance_key {
                            self.terminate_subprocess_scope(&mut log, instance_key, caught_eik);
                        }
                        // Resolve any incident parked on the caught element
                        // instance itself (#1508): `terminate_subprocess_scope`
                        // resolves only *descendant* incidents, never the scope
                        // root's, and `ElementCompleted` touches no incident
                        // state — so a sub-process root carrying an incident
                        // (e.g. a FAILED listener job's `JobNoRetries`) would
                        // otherwise keep a stale ACTIVE incident after the catch
                        // completes it. The throwing job is already consumed
                        // (`JobErrorThrown` above).
                        //
                        // Cancel any still-live job on the caught root FIRST: an
                        // ad-hoc container's FAILED agent job would otherwise be
                        // flipped back to `Created` by the incident resolution
                        // below and become activatable against a completed
                        // container (job resurrection).
                        if let Some(job_key) = self.active_job_on(caught_eik) {
                            self.emit(
                                &mut log,
                                Event::JobCanceled {
                                    job_key,
                                    instance_key,
                                    canceled_at: self.now,
                                    deadline: None, // stamped centrally in `emit` (#1440)
                                },
                            );
                        }
                        for event in self.resolve_incidents_on(instance_key, caught_eik) {
                            self.emit(&mut log, event);
                        }
                        // A boundary caught at a multi-instance BODY: clear the
                        // body's active-child record too (only
                        // `MultiInstanceCompleted` does), or the loop hangs.
                        if self.is_multi_instance_body(instance_key, caught_eik) {
                            self.emit(
                                &mut log,
                                Event::MultiInstanceCompleted {
                                    instance_key,
                                    body_key: caught_eik,
                                },
                            );
                        }
                        self.emit(&mut log, terminated);
                        // An error boundary interrupting the activity also disarms
                        // any timer boundaries and message subscriptions on it.
                        for event in self.cancel_boundary_timers_on(caught_eik) {
                            self.emit(&mut log, event);
                        }
                        for event in self.cancel_boundary_message_subscriptions_on(caught_eik) {
                            self.emit(&mut log, event);
                        }
                        for event in self.cancel_boundary_signal_subscriptions_on(caught_eik) {
                            self.emit(&mut log, event);
                        }
                        for event in self.cancel_boundary_conditional_subscriptions_on(caught_eik) {
                            self.emit(&mut log, event);
                        }
                        // Seed the thrown error's variables at the local scope of
                        // the catch (the boundary event's scope), so the
                        // error-handling path downstream can read them (Camunda
                        // `JobErrorRequest.variables`).
                        if !variables.is_empty() {
                            for event in self.propagated_updates(
                                instance_key,
                                boundary_scope,
                                variables,
                                true,
                                &[],
                            ) {
                                self.emit(&mut log, event);
                            }
                        }
                        queue.push_back(Step::Activate {
                            instance_key,
                            element_id: boundary_id,
                            scope: boundary_scope,
                            via: None,
                        });
                    }
                    // Unhandled: the token parks on an incident.
                    None => {
                        let reason = if error_message.is_empty() {
                            format!("unhandled BPMN error '{error_code}'")
                        } else {
                            format!("unhandled BPMN error '{error_code}': {error_message}")
                        };
                        let incident_key = self.mint_key();
                        self.emit(
                            &mut log,
                            Event::IncidentRaised {
                                incident_key,
                                instance_key,
                                element_instance_key,
                                element_id: task_element_id,
                                kind: state::IncidentKind::UnhandledError,
                                redrive: None,
                                reason,
                                job_key: None,
                                created_at: self.now,
                            },
                        );
                    }
                }
            }

            Command::UpdateJobRetries {
                job_key,
                lease_token,
                retries,
            } => {
                self.update_job_properties(
                    &mut log,
                    job_key,
                    Some(retries),
                    None,
                    None,
                    lease_token.as_deref(),
                )?;
            }

            Command::UpdateJobTimeout {
                job_key,
                lease_token,
                timeout,
            } => {
                self.update_job_properties(
                    &mut log,
                    job_key,
                    None,
                    Some(timeout),
                    None,
                    lease_token.as_deref(),
                )?;
            }
            Command::UpdateJob {
                job_key,
                retries,
                timeout,
                priority,
                lease_token,
            } => {
                self.update_job_properties(
                    &mut log,
                    job_key,
                    retries,
                    timeout,
                    priority,
                    lease_token.as_deref(),
                )?;
            }

            Command::ResolveIncident { incident_key } => {
                let incident = self
                    .state
                    .incidents
                    .get(&incident_key)
                    .ok_or(EngineError::IncidentNotFound { incident_key })?;
                // Only an active incident can be resolved; a retained (resolved)
                // record is history, not a live parked token.
                if incident.state != state::IncidentState::Active {
                    return Err(EngineError::IncidentNotResolvable {
                        incident_key,
                        reason: "incident is already resolved".to_string(),
                    });
                }
                let instance_key = incident.instance_key;
                let element_instance_key = incident.element_instance_key;
                let element_id = incident.element_id.clone();
                let kind = incident.kind;
                let redrive = incident.redrive.clone();
                let job_key = incident.job_key;
                // A job-incident can only be resolved once the parked job has
                // retries again; otherwise it would immediately re-fail.
                if let Some(job_key) = job_key {
                    let retries = self.state.jobs.get(&job_key).map_or(0, |j| j.retries);
                    if retries <= 0 {
                        return Err(EngineError::IncidentNotResolvable {
                            incident_key,
                            reason: format!(
                                "job {job_key} still has no retries; update its retries first"
                            ),
                        });
                    }
                }
                self.emit(
                    &mut log,
                    Event::IncidentResolved {
                        incident_key,
                        instance_key,
                        job_key,
                        resolved_at: self.now,
                        operation_reference: None,
                    },
                );
                // Resolution retries the failed work rather than merely clearing
                // the record. If the retry fails again a fresh incident is raised
                // by the same code paths that raised the original.
                match kind {
                    // Job exhausted its retries: the applier already returned the
                    // job to the activatable pool, so a worker retries it via the
                    // normal activate/complete path. Nothing more to enqueue.
                    state::IncidentKind::JobNoRetries => {}
                    // Exclusive gateway matched no flow, or a condition/decision/
                    // called-element expression failed to evaluate: re-evaluate the
                    // element against the (possibly updated) variables by re-driving
                    // `Complete`.
                    state::IncidentKind::NoMatchingSequenceFlow
                    | state::IncidentKind::ExpressionEvaluation
                    | state::IncidentKind::DecisionEvaluation
                    | state::IncidentKind::CalledElementError => {
                        // A message intermediate catch event whose correlation
                        // key failed to evaluate parks ACTIVATED with no
                        // subscription; re-driving `Complete` would advance the
                        // token past the wait (skipping the message). Instead
                        // re-open its subscription so the token keeps waiting.
                        // A receive task is NOT special-cased here (#2751
                        // review): its incidents carry a phase descriptor
                        // (activation body / completion), dispatched below.
                        if matches!(
                            self.element_kind(instance_key, &element_id),
                            Some(ElementKind::MessageIntermediateCatchEvent { .. })
                        ) {
                            queue.push_back(Step::RerunActivationBody {
                                instance_key,
                                element_instance_key,
                                element_id,
                                pending: false,
                            });
                        } else if matches!(
                            redrive,
                            Some(
                                state::IoMappingRedrive::Activation
                                    | state::IoMappingRedrive::ActivationPending
                            )
                        ) {
                            // An activation-phase failure on these kinds — the
                            // split-gateway routing gate (#1402): the token is
                            // still ACTIVATING, so re-drive the gated activation
                            // (input re-application, routing gate, the unopened
                            // `start` listener chain). Re-driving `Complete`
                            // would bypass the gate: a still-failing retry would
                            // raise the routing incident AFTER `ElementActivated`,
                            // and a successful one would skip the listener jobs
                            // the failed attempt never created.
                            queue.push_back(Step::RetryActivation {
                                instance_key,
                                element_instance_key,
                                element_id,
                                pending: matches!(
                                    redrive,
                                    Some(state::IoMappingRedrive::ActivationPending)
                                ),
                            });
                        } else if matches!(
                            redrive,
                            Some(state::IoMappingRedrive::CallActivitySpawn)
                                | Some(state::IoMappingRedrive::AdHocCallActivitySpawn { .. })
                        ) {
                            // A failed call-activity spawn (bad `=calledElement`
                            // expression, unknown callee, or depth overflow — issue
                            // #1159) parks the still-activated call activity / ad-hoc
                            // tool with no child. Re-driving `Complete` would advance
                            // the token (or, for an ad-hoc tool, complete it through
                            // `complete_adhoc_tool` with a manufactured all-null
                            // result) without ever instantiating the callee. Re-attempt
                            // the spawn instead, so resolving the incident (after the
                            // operator fixes the callee) actually creates the child.
                            // An ad-hoc call-activity tool carries its single-pass
                            // input projection on the redrive (#1176) so the respawn
                            // reuses it verbatim instead of re-projecting chained
                            // input mappings against the already-mutated child scope.
                            let preserved_seed = match &redrive {
                                Some(state::IoMappingRedrive::AdHocCallActivitySpawn {
                                    child_seed,
                                }) => Some(child_seed.clone()),
                                _ => None,
                            };
                            queue.push_back(Step::RetryCallActivitySpawn {
                                instance_key,
                                element_instance_key,
                                element_id,
                                preserved_seed,
                            });
                        } else if let Some(state::IoMappingRedrive::TaskListenerJob {
                            user_task_key,
                            event_type,
                            listener_index,
                        }) = redrive
                        {
                            // A task-listener job property failed (#1398): the
                            // task still holds its deferred transition, so only
                            // the listener job is re-minted.
                            queue.push_back(Step::MintTaskListenerJob {
                                instance_key,
                                element_instance_key,
                                user_task_key,
                                event_type,
                                index: listener_index,
                            });
                        } else if let Some(state::IoMappingRedrive::ExecutionListenerJob {
                            event_type,
                            listener_index: _,
                            scope,
                        }) = redrive
                        {
                            // An execution-listener job property failed: restart
                            // the chain (Zeebe parity, #1406 finding 7).
                            queue.push_back(self.restart_listener_chain_step(
                                instance_key,
                                element_instance_key,
                                element_id,
                                event_type,
                                scope,
                            ));
                        } else if matches!(redrive, Some(state::IoMappingRedrive::AdHocAgentJob)) {
                            // An agent container's agent-job property failed
                            // (#1398 review): re-mint only the agent job.
                            queue.push_back(Step::MintAdHocAgentJob {
                                instance_key,
                                element_instance_key,
                                element_id,
                            });
                        } else if matches!(redrive, Some(state::IoMappingRedrive::JobCreation)) {
                            // A job-property expression (type/retries) failed when
                            // a job was re-created for an already-running element
                            // (`create_job_for`, #1390): re-attempt the job
                            // creation; re-driving `Complete` would skip the work.
                            queue.push_back(Step::CreateJob {
                                instance_key,
                                element_instance_key,
                                element_id,
                            });
                        } else if matches!(
                            redrive,
                            Some(
                                state::IoMappingRedrive::Activation
                                    | state::IoMappingRedrive::ActivationPending
                                    | state::IoMappingRedrive::ActivationBody
                                    | state::IoMappingRedrive::ActivationBodyPending
                            )
                        ) {
                            // An activation-time expression (job type/retries)
                            // failed in the activation body (#1390, Zeebe
                            // `JobWorkerTaskProcessor.onActivate`): the element is
                            // ACTIVATED with no job and no boundary subscriptions.
                            // Re-run the activation body, as Zeebe retries
                            // `onActivate` on resolve. `ActivationBody` /
                            // `ActivationBodyPending` (#1398 review) are the
                            // body-only re-drive, raised when the element's inputs
                            // and start listeners already succeeded — they must
                            // NOT be re-applied (a non-idempotent input mapping
                            // would compound, a completed start listener would run
                            // twice). The `*Pending` forms emit `ElementActivated`
                            // first (the failure parked the token in ACTIVATING).
                            queue.push_back(Step::RerunActivationBody {
                                instance_key,
                                element_instance_key,
                                element_id,
                                pending: matches!(
                                    redrive,
                                    Some(state::IoMappingRedrive::ActivationPending)
                                        | Some(state::IoMappingRedrive::ActivationBodyPending)
                                ),
                            });
                        } else if let Some(state::IoMappingRedrive::BoundaryTimer {
                            boundary_element_id,
                            base,
                        }) = redrive
                        {
                            // A timer boundary's expression failed while the host
                            // was activating (#1398 review): the host's job and
                            // other subscriptions stay live, so re-arm ONLY that
                            // boundary's timer — a full activation re-drive would
                            // duplicate the host job and re-arm the unrelated
                            // boundaries.
                            queue.push_back(Step::RetryBoundaryTimer {
                                instance_key,
                                element_instance_key,
                                element_id,
                                boundary_element_id,
                                base,
                            });
                        } else if let Some(state::IoMappingRedrive::TimerCycleRearm {
                            kind,
                            previous_due_at,
                            remaining,
                        }) = redrive
                        {
                            // A fired cycle's re-arm failed (#1596 review): retry
                            // only that re-arm, resuming its remaining count.
                            queue.push_back(Step::RetryTimerCycleRearm {
                                instance_key,
                                element_instance_key,
                                element_id,
                                kind,
                                previous_due_at,
                                remaining,
                            });
                        } else if let Some(state::IoMappingRedrive::MiChildCompletion {
                            body_key,
                            output_overlay,
                        }) = redrive
                        {
                            // An MI child's completion failed (outputElement /
                            // completionCondition, #1398 review): re-drive the
                            // child's completion, reusing the preserved
                            // already-projected call-activity outputs (a
                            // call-activity child's callee is gone by resolution
                            // time — re-deriving them would collect `null`).
                            queue.push_back(Step::RetryMiChildCompletion {
                                instance_key,
                                element_id,
                                body_key,
                                child_key: element_instance_key,
                                output_overlay,
                            });
                        } else if let Some(
                            state::IoMappingRedrive::MiChildActivation { body_key, index }
                            | state::IoMappingRedrive::MiChildBehaviour { body_key, index },
                        ) = redrive
                        {
                            // Same, for a multi-instance child. A job-property
                            // failure (`MiChildBehaviour`) re-runs only the
                            // behaviour: its inputs already applied.
                            let reapply_inputs = matches!(
                                redrive,
                                Some(state::IoMappingRedrive::MiChildActivation { .. })
                            );
                            queue.push_back(Step::RetryMiChildActivation {
                                instance_key,
                                element_id,
                                body_key,
                                child_key: element_instance_key,
                                index,
                                reapply_inputs,
                            });
                        } else if let Some(state::IoMappingRedrive::AdHocToolJobType {
                            element_id: tool_element_id,
                            variables,
                            path_root,
                        }) = &redrive
                        {
                            // An ad-hoc tool whose job-type expression failed
                            // (#1390): the tool child was never created, so
                            // re-activate the tool with its original seed
                            // variables — a clean retry. The incident sits on the
                            // CONTAINER (activation happens before the child
                            // exists), so `element_instance_key` is the container.
                            // The seed is overlaid with the operator's
                            // post-incident scope corrections (see
                            // [`Self::adhoc_tool_redrive_seed`]) so a seed value
                            // that IS the failure can be corrected.
                            let variables = self.adhoc_tool_redrive_seed(
                                instance_key,
                                element_instance_key,
                                variables.clone(),
                            );
                            queue.push_back(Step::ActivateAdHocTool {
                                instance_key,
                                container_key: element_instance_key,
                                element_id: tool_element_id.clone(),
                                variables,
                                path_root: *path_root,
                            });
                        } else if let Some(state::IoMappingRedrive::AdHocContainerCompletion {
                            cancel,
                        }) = redrive
                        {
                            // A container completion deferred on a missing
                            // `outputCollection` binding (#1630 review): retry
                            // the container completion itself.
                            queue.push_back(Step::CompleteAdHoc {
                                instance_key,
                                container_key: element_instance_key,
                                cancel,
                            });
                        } else if let Some(state::IoMappingRedrive::AdHocToolOutputCollection {
                            precomputed_output,
                        }) = &redrive
                        {
                            // An ad-hoc call-activity tool whose completion parked
                            // the output-collection *type* incident (#1176). Re-drive
                            // the tool's completion reusing the single-pass output
                            // projection captured on the redrive, rather than a plain
                            // `Step::Complete` that would re-evaluate the tool's
                            // (possibly chained) output mappings against the mutated
                            // child scope. Recover the container/inner element
                            // instances the leaf needs (the incident sits on the tool
                            // child); fall back to `Step::Complete` if the tool is no
                            // longer a live ad-hoc tool child.
                            match self.adhoc_tool_container_of(instance_key, element_instance_key) {
                                Some((container_key, inner_key)) => {
                                    queue.push_back(Step::CompleteAdHocCallActivityTool {
                                        instance_key,
                                        element_instance_key,
                                        element_id,
                                        container_key,
                                        inner_key,
                                        output_updates: precomputed_output.clone(),
                                    });
                                }
                                None => {
                                    queue.push_back(Step::Complete {
                                        instance_key,
                                        element_instance_key,
                                        element_id,
                                    });
                                }
                            }
                        } else {
                            queue.push_back(Step::Complete {
                                instance_key,
                                element_instance_key,
                                element_id,
                            });
                        }
                    }
                    // An *output* `zeebe:ioMapping` that failed at completion parks
                    // the element in the COMPLETING phase; re-driving `Complete`
                    // re-projects the now-fixed output mapping without re-running
                    // the element's behaviour — the same lifecycle as a
                    // script/decision output failure. This must NOT take the
                    // message-catch `RerunActivationBody` branch above: an output-mapping
                    // failure occurs *after* the message was already correlated and
                    // consumed, so reopening the subscription would strand the token
                    // waiting for a *second* message instead of retrying the mapping.
                    // `RerunActivationBody` is reserved for correlation-key (ACTIVATING)
                    // failures, which surface as `ExpressionEvaluation`.
                    // Uncaught business error: re-create a job for the still-active
                    // service task so a worker can attempt it again. An error END
                    // event (#1592) owns no job — its throw runs at completion — so
                    // resolving re-runs ONLY the catch walk (`RetryErrorEndThrow`)
                    // against the (possibly migrated) model: its outputs and end
                    // listeners already ran before the incident was raised. An
                    // error a previous release accepted from a LISTENER job
                    // creates that job again (#4839).
                    state::IncidentKind::UnhandledError => {
                        queue.push_back(self.unhandled_error_retry_step(
                            instance_key,
                            element_instance_key,
                            element_id,
                        ));
                    }
                    // A `zeebe:ioMapping` failure (input or output, any element
                    // type) or a job-type extraction failure (#1390, Zeebe
                    // `EXTRACT_VALUE_ERROR` — no job was created): recovery is
                    // **phase-driven** (#946). The re-drive is chosen from the
                    // [`state::IoMappingRedrive`] recorded on the incident — the
                    // element's lifecycle phase — rather than from the incident
                    // *kind*, so a single taxonomy covers every ioMapping failure
                    // (and the job-type site) while each specialized path replays
                    // its correct context-preserving step (Zeebe parity: ioMapping
                    // failures re-drive uniformly by lifecycle phase — `ACTIVATING`
                    // re-applies inputs, `COMPLETING` re-applies outputs).
                    // A join the activation budget refused to fire (#2301):
                    // its arrivals wait on the parked join; re-evaluate it
                    // without adding a token (a flow-borne activation).
                    state::IncidentKind::StepBudgetExceeded if redrive.is_none() => {
                        let scope = self.state.instances.get(&instance_key).and_then(|i| {
                            i.join_instances
                                .iter()
                                .find(|(_, eik)| **eik == element_instance_key)
                                .map(|(key, _)| key.scope)
                        });
                        if let Some(scope) = scope {
                            queue.push_back(Step::Activate {
                                instance_key,
                                element_id,
                                scope,
                                via: Some(IncomingFlow {
                                    from: String::new(),
                                    ordinal: 0,
                                }),
                            });
                        }
                    }
                    state::IncidentKind::IoMapping
                    | state::IncidentKind::ExtractValueError
                    | state::IncidentKind::StepBudgetExceeded => {
                        // A listener job-type failure (#1390) restarts its
                        // chain at listener 0 (Zeebe parity, #1406 finding 7)
                        // — see `restart_listener_chain_step`.
                        let step: Option<Step> = match redrive {
                            // Mainstream input: re-run the activation body so the
                            // now-fixed inputs are re-applied before the element's
                            // behaviour runs (re-driving `Complete` would advance the
                            // token past the activity without ever running it).
                            Some(state::IoMappingRedrive::Activation) | None => {
                                Some(Step::RetryActivation {
                                    instance_key,
                                    element_instance_key,
                                    element_id,
                                    pending: false,
                                })
                            }
                            // The same, for a token still in ACTIVATING: the
                            // successful re-run emits `ElementActivated`.
                            Some(state::IoMappingRedrive::ActivationPending) => {
                                Some(Step::RetryActivation {
                                    instance_key,
                                    element_instance_key,
                                    element_id,
                                    pending: true,
                                })
                            }
                            // The activation BODY failed after the element's
                            // inputs and start listeners already succeeded
                            // (#1398 review): re-run only the behaviour — never
                            // the (possibly non-idempotent) input mappings or
                            // the already-run listeners. The `Pending` form
                            // emits `ElementActivated` first (the failure
                            // parked the token in ACTIVATING).
                            Some(state::IoMappingRedrive::ActivationBody) => {
                                Some(Step::RerunActivationBody {
                                    instance_key,
                                    element_instance_key,
                                    element_id,
                                    pending: false,
                                })
                            }
                            Some(state::IoMappingRedrive::ActivationBodyPending) => {
                                Some(Step::RerunActivationBody {
                                    instance_key,
                                    element_instance_key,
                                    element_id,
                                    pending: true,
                                })
                            }
                            // A timer boundary's expression failed while its
                            // host activated: re-arm only that boundary's timer
                            // (the host job and other subscriptions stay live).
                            Some(state::IoMappingRedrive::BoundaryTimer {
                                boundary_element_id,
                                base,
                            }) => Some(Step::RetryBoundaryTimer {
                                instance_key,
                                element_instance_key,
                                element_id,
                                boundary_element_id,
                                base,
                            }),
                            // A fired cycle's re-arm failed (#1596 review):
                            // retry only that re-arm with its remaining count.
                            Some(state::IoMappingRedrive::TimerCycleRearm {
                                kind,
                                previous_due_at,
                                remaining,
                            }) => Some(Step::RetryTimerCycleRearm {
                                instance_key,
                                element_instance_key,
                                element_id,
                                kind,
                                previous_due_at,
                                remaining,
                            }),
                            // An MI child's completion failed: re-drive it,
                            // reusing the preserved call-activity output overlay.
                            Some(state::IoMappingRedrive::MiChildCompletion {
                                body_key,
                                output_overlay,
                            }) => Some(Step::RetryMiChildCompletion {
                                instance_key,
                                element_id,
                                body_key,
                                child_key: element_instance_key,
                                output_overlay,
                            }),
                            // Output re-projection. A mainstream leaf element
                            // (service task, etc.) re-drives `Complete`, which
                            // re-evaluates its output mapping against its own
                            // still-live scope. A *sub-process*, however, projects
                            // its output mapping in the drain sweep
                            // (`complete_drained_subprocesses`), not `complete` —
                            // by the time a resolve runs, its inner scope is torn
                            // down, so `Complete` would re-evaluate against an empty
                            // view. Enqueue nothing for it: `IncidentResolved`
                            // touches the instance, so the drain sweep that runs
                            // after this command's queue empties re-detects the
                            // still-drained sub-process and re-projects the
                            // now-fixed output mapping.
                            Some(state::IoMappingRedrive::Completion) => {
                                if self
                                    .element_kind(instance_key, &element_id)
                                    .as_ref()
                                    .is_some_and(ElementKind::owns_token_scope)
                                {
                                    // Re-driven by the drain sweep, not a step.
                                    None
                                } else {
                                    Some(Step::Complete {
                                        instance_key,
                                        element_instance_key,
                                        element_id,
                                    })
                                }
                            }
                            // A terminate end's end-listener chain parked on an
                            // incident (#985, #1430): re-drive its completion
                            // (outputs re-projected, chain restarted at listener 0,
                            // #1406). The retained marker suppresses a duplicate
                            // `ElementCompleting`.
                            Some(state::IoMappingRedrive::TerminateEndCompletion { .. }) => {
                                Some(Step::Complete {
                                    instance_key,
                                    element_instance_key,
                                    element_id,
                                })
                            }
                            // MI child input: re-apply the child's inputs and
                            // re-enact its behaviour for the same child instance.
                            Some(state::IoMappingRedrive::MiChildActivation {
                                body_key,
                                index,
                            }) => Some(Step::RetryMiChildActivation {
                                instance_key,
                                element_id,
                                body_key,
                                child_key: element_instance_key,
                                index,
                                reapply_inputs: true,
                            }),
                            // Job-property failures surface as
                            // `ExpressionEvaluation` (handled above); this arm keeps
                            // the `IoMapping` match exhaustive.
                            Some(state::IoMappingRedrive::MiChildBehaviour { body_key, index }) => {
                                Some(Step::RetryMiChildActivation {
                                    instance_key,
                                    element_id,
                                    body_key,
                                    child_key: element_instance_key,
                                    index,
                                    reapply_inputs: false,
                                })
                            }
                            // MI body input/collection: re-run the body fan-out.
                            Some(state::IoMappingRedrive::MiBodyActivation) => {
                                let scope = self.scope_of(instance_key, element_instance_key);
                                Some(Step::RetryMiBodyActivation {
                                    instance_key,
                                    element_id,
                                    body_key: element_instance_key,
                                    scope,
                                })
                            }
                            // Legacy, replay-compat only: since #1999 no incident
                            // carries this redrive (body completion applies no
                            // output mappings, so it cannot fail there). It still
                            // decodes from pre-#1999 journals/snapshots; its
                            // re-drive completes the body (aggregate only, no
                            // body-level output mappings). Pinned by
                            // `tests/legacy_mi_body_completion_redrive.rs`, which
                            // replays a pre-#1999 journal and resolves it.
                            Some(state::IoMappingRedrive::MiBodyCompletion) => {
                                Some(Step::CompleteMiBody {
                                    instance_key,
                                    body_key: element_instance_key,
                                })
                            }
                            // Ad-hoc tool input: re-activate the tool child with its
                            // original seed variables (a clean retry).
                            Some(state::IoMappingRedrive::AdHocToolActivation {
                                element_id: tool_element_id,
                                variables,
                                path_root,
                            }) => Some(Step::ActivateAdHocTool {
                                instance_key,
                                container_key: element_instance_key,
                                element_id: tool_element_id,
                                variables,
                                path_root,
                            }),
                            // Call-activity input: re-attempt the child-process spawn
                            // (boundary events stay armed; not re-emitted).
                            Some(state::IoMappingRedrive::CallActivitySpawn) => {
                                Some(Step::RetryCallActivitySpawn {
                                    instance_key,
                                    element_instance_key,
                                    element_id,
                                    preserved_seed: None,
                                })
                            }
                            // Ad-hoc call-activity tool spawn (#1176): re-attempt the
                            // spawn reusing the tool's preserved single-pass input
                            // projection. (Spawn incidents surface as
                            // `ExpressionEvaluation`/`CalledElementError`, handled
                            // above; this arm keeps the `IoMapping` match exhaustive.)
                            Some(state::IoMappingRedrive::AdHocCallActivitySpawn {
                                child_seed,
                            }) => Some(Step::RetryCallActivitySpawn {
                                instance_key,
                                element_instance_key,
                                element_id,
                                preserved_seed: Some(child_seed),
                            }),
                            // Ad-hoc tool output-collection type incident (#1176):
                            // re-drive the tool completion reusing the preserved
                            // single-pass output projection. (Surfaces as
                            // `ExpressionEvaluation`, handled above; this arm keeps
                            // the `IoMapping` match exhaustive.)
                            Some(state::IoMappingRedrive::AdHocToolOutputCollection {
                                precomputed_output,
                            }) => self
                                .adhoc_tool_container_of(instance_key, element_instance_key)
                                .map(|(container_key, inner_key)| {
                                    Step::CompleteAdHocCallActivityTool {
                                        instance_key,
                                        element_instance_key,
                                        element_id: element_id.clone(),
                                        container_key,
                                        inner_key,
                                        output_updates: precomputed_output.clone(),
                                    }
                                })
                                .or(Some(Step::Complete {
                                    instance_key,
                                    element_instance_key,
                                    element_id,
                                })),
                            // Deferred container completion (#1630 review);
                            // surfaces as `ExpressionEvaluation`, handled above.
                            Some(state::IoMappingRedrive::AdHocContainerCompletion { cancel }) => {
                                Some(Step::CompleteAdHoc {
                                    instance_key,
                                    container_key: element_instance_key,
                                    cancel,
                                })
                            }
                            // Ad-hoc tool job-type failure (#1390): re-activate the
                            // tool with its preserved seed, overlaid with the
                            // operator's post-incident scope corrections (see
                            // [`Self::adhoc_tool_redrive_seed`]). (Surfaces as
                            // `ExtractValueError`, handled above; this arm keeps the
                            // `IoMapping` match exhaustive.)
                            Some(state::IoMappingRedrive::AdHocToolJobType {
                                element_id: tool_element_id,
                                variables,
                                path_root,
                            }) => Some(Step::ActivateAdHocTool {
                                instance_key,
                                container_key: element_instance_key,
                                element_id: tool_element_id,
                                variables: self.adhoc_tool_redrive_seed(
                                    instance_key,
                                    element_instance_key,
                                    variables,
                                ),
                                path_root,
                            }),
                            // Call-activity output: re-project the captured child
                            // result through the output mappings and complete.
                            Some(state::IoMappingRedrive::CallActivityCompletion {
                                child_variables,
                            }) => Some(Step::CompleteCallActivity {
                                instance_key,
                                element_instance_key,
                                element_id,
                                child_variables,
                            }),
                            // Job-property expression failures surface as
                            // `ExpressionEvaluation` (handled above); this arm keeps
                            // the `IoMapping` match exhaustive.
                            Some(state::IoMappingRedrive::TaskListenerJob {
                                user_task_key,
                                event_type,
                                listener_index,
                            }) => Some(Step::MintTaskListenerJob {
                                instance_key,
                                element_instance_key,
                                user_task_key,
                                event_type,
                                index: listener_index,
                            }),
                            Some(state::IoMappingRedrive::ExecutionListenerJob {
                                event_type,
                                listener_index: _,
                                scope,
                            }) => Some(self.restart_listener_chain_step(
                                instance_key,
                                element_instance_key,
                                element_id,
                                event_type,
                                scope,
                            )),
                            Some(state::IoMappingRedrive::AdHocAgentJob) => {
                                Some(Step::MintAdHocAgentJob {
                                    instance_key,
                                    element_instance_key,
                                    element_id,
                                })
                            }
                            Some(state::IoMappingRedrive::JobCreation) => Some(Step::CreateJob {
                                instance_key,
                                element_instance_key,
                                element_id,
                            }),
                        };
                        if let Some(step) = step {
                            queue.push_back(step);
                        }
                    }
                    // An off-heap orphan's spilled variables are **gone** (#1384):
                    // there is no failed work to retry, so resolving the incident
                    // only clears the record (the applier transitions it to
                    // `Resolved`). The instance keeps its surviving resident
                    // variables and continues; nothing is enqueued.
                    state::IncidentKind::VariablesLost => {}
                }
            }

            Command::SetVariables {
                scope_key,
                variables,
                local,
            } => {
                let instance_key = self
                    .resolve_scope(scope_key)
                    .ok_or(EngineError::ScopeNotFound { scope_key })?;
                if !variables.is_empty() {
                    // Resolve the requested scope within the instance and write:
                    // `local` keeps the values in that scope; otherwise they
                    // propagate to the nearest ancestor defining each name, else
                    // root. A root-scoped (or root-only-instance) write collapses
                    // to the flat `VariablesUpdated`.
                    for event in
                        self.propagated_updates(instance_key, scope_key, variables, local, &[])
                    {
                        self.emit(&mut log, event);
                    }
                }
            }

            Command::CorrelateMessage {
                message_name,
                correlation_key,
                variables,
                business_id,
                message_key,
                time_to_live,
                message_id,
                deadline,
                synchronous_correlation: _,
            } => {
                check_business_id(business_id.as_deref())?;
                // Only the partition owning `hash(correlation_key)` buffers (and
                // so deduplicates): the partition-0 copy of a multi-partition
                // publish exists for message starts alone (#1874).
                let buffers_here =
                    self.subscription_partition(&correlation_key) == self.partition_id;
                let time_to_live = time_to_live.unwrap_or(0);
                // Collector (#2213): gather the durable facts, then let the
                // pure kernel `publication_decision` decide. Zeebe
                // `MessagePublishProcessor`: a messageId still buffered for
                // the same name + correlation key is ALREADY_EXISTS (an
                // expired-but-unswept message no longer counts; indexed
                // lookup, O(log n)). A retry must repeat the original
                // publication (#1943): one changing the payload or the TTL is
                // a conflicting publication. Only the partition owning
                // `hash(correlation_key)` buffers (and so deduplicates); the
                // partition-0 copy of a buffered publication with a
                // `message_id` is delivered at most once per publication key,
                // whatever TTL the retry carries (only CREATING a record needs
                // a positive TTL), and an expired delivery (the buffering
                // partition's absolute deadline) never correlates or starts an
                // instance, however late it arrives (#1943 review).
                let existing = match (buffers_here, message_id.as_deref()) {
                    (true, Some(id)) => self
                        .state
                        .live_buffered_message_by_id(&message_name, &correlation_key, id, now)
                        .map(|m| {
                            (
                                m.key,
                                m.deadline,
                                m.variables == variables,
                                m.time_to_live,
                                m.business_id.as_deref() == business_id.as_deref(),
                            )
                        }),
                    _ => None,
                };
                let recorded_deadline = match (buffers_here, message_id.is_some(), message_key) {
                    (false, true, Some(key)) => self.state.message_delivery_deadline(key, now),
                    _ => None,
                };
                let (variables_equal, original_ttl, business_id_equal) = existing
                    .map(|(_, _, v, t, b)| (v, t, b))
                    .unwrap_or((true, 0, true));
                let decision = publication_decision::publication_decision(
                    publication_decision::PublicationFacts {
                        buffers_here,
                        message_id_present: message_id.is_some(),
                        message_key_present: message_key.is_some(),
                        retry_ttl_positive: time_to_live > 0,
                        buffered_existing: existing.is_some(),
                        variables_equal,
                        original_ttl_zero: original_ttl == 0,
                        ttl_equal: original_ttl == time_to_live,
                        business_id_equal,
                        delivery_expired: delivery_expired(deadline, now),
                        delivery_recorded: recorded_deadline.is_some(),
                    },
                );
                use publication_decision::PublicationDecision as D;
                let id = message_id.clone().unwrap_or_default();
                let mismatch = |field: &str| EngineError::MessageRetryMismatch {
                    message_name: message_name.clone(),
                    correlation_key: correlation_key.clone(),
                    message_id: id.clone(),
                    field: field.to_string(),
                };
                let records_delivery = match decision {
                    D::RejectVariablesMismatch => return Err(mismatch("variables")),
                    D::RejectTimeToLiveMismatch => return Err(mismatch("timeToLive")),
                    D::RejectBusinessIdMismatch => return Err(mismatch("businessId")),
                    D::RejectBuffered | D::RejectDelivered => {
                        let (key, dl) = match (existing, message_key, recorded_deadline) {
                            (Some((key, dl, ..)), _, _) => (key, dl),
                            (None, Some(key), Some(dl)) => (key, dl),
                            _ => return Err(mismatch("messageId")),
                        };
                        return Err(EngineError::MessageAlreadyExists {
                            message_name,
                            correlation_key,
                            message_id: id,
                            message_key: key,
                            // The original publication's remaining window: a
                            // resumed delivery must never outlive it.
                            remaining_ttl: dl.saturating_sub(now),
                            deadline: Some(dl),
                        });
                    }
                    D::SkipExpired => return Ok((log, queue)),
                    D::Publish => false,
                    D::PublishRecordingDelivery => true,
                };
                // Always record a message key (Zeebe records every published
                // message); it is returned to the host and, carried on the
                // MessagePublished event, restores the key generator on replay.
                // A key pre-minted by another partition of the same publication
                // (#1434) is reused, so the whole fan-out shares one identity;
                // a foreign key never advances this partition's allocator
                // (the replay fold is partition-scoped).
                let message_key = match message_key {
                    Some(k) => k,
                    None => self.mint_key(),
                };
                self.emit(
                    &mut log,
                    Event::MessagePublished {
                        message_key,
                        message_name: message_name.clone(),
                        correlation_key: correlation_key.clone(),
                    },
                );
                if records_delivery {
                    self.emit(
                        &mut log,
                        Event::MessageDeliveryRecorded {
                            message_key,
                            partition: self.partition_id,
                            deadline: delivery_deadline(deadline, now, time_to_live),
                            recorded_at: now,
                        },
                    );
                }

                // Correlate to every matching open subscription, deterministic by
                // subscription key. Without a time-to-live (see `MessageBuffered`
                // below) a message with no match is simply dropped.
                let mut matched: Vec<Key> = self
                    .state
                    .message_subscriptions
                    .values()
                    .filter(|s| {
                        s.state == state::MessageSubscriptionState::Open
                            && s.message_name == message_name
                            && s.correlation_key == correlation_key
                            // A message never correlates into the instance it
                            // started (#2198): with partition 0 starting the
                            // instance, its catch can open here BEFORE this
                            // (message) partition sees the same publication.
                            && !start_message_guard::is_starting_message(
                                s.start_message_key,
                                message_key,
                            )
                    })
                    .map(|s| s.key)
                    .collect();
                matched.sort_unstable();

                // Zeebe prefers an already-open subscription on a running
                // instance over creating a fresh instance from a message start
                // event. If any matching subscription is still open when this
                // message arrives, it takes precedence and the message-start-event
                // instance creation below is suppressed (issue #1156).
                let mut correlated_to_subscription = false;
                // Message cardinality (Zeebe `MessageCorrelator`, #1676): one
                // message correlates to at most ONE subscription per process
                // instance — the lowest-keyed open one. Two tokens armed on the
                // same catch (e.g. two activations of one event-based gateway)
                // are resumed one per message, never both by the first.
                let mut correlated_instances: BTreeSet<Key> = BTreeSet::new();

                for subscription_key in matched {
                    // A boundary correlation earlier in this batch may have
                    // interrupted an activity that cancelled this subscription;
                    // re-check it is still open.
                    let subscription = match self.state.message_subscriptions.get(&subscription_key)
                    {
                        Some(s) if s.state == state::MessageSubscriptionState::Open => s,
                        _ => continue,
                    };
                    // An open subscription for this message name and correlation
                    // key exists on a running instance: it claims the message, so
                    // no new instance is started from a message start event.
                    correlated_to_subscription = true;
                    let instance_key = subscription.instance_key;
                    if correlated_instances.contains(&instance_key) {
                        continue;
                    }
                    // Zeebe `CORRELATING` (#1874): a subscription awaiting the
                    // instance partition's ack for a buffered delivery takes
                    // nothing now; a TTL message stays buffered for it, so it
                    // is delivered in publish order once the ack arrives.
                    //
                    // A one-shot re-opened by a deferral (#1949) likewise
                    // takes nothing until the resume handshake: an unpaced
                    // delivery would settle it while the suspended instance
                    // drops the message, stranding the deferred backlog.
                    if subscription.awaiting_ack.is_some() || subscription.deferred {
                        continue;
                    }
                    let element_instance_key = subscription.element_instance_key;
                    let element_id = subscription.element_id.clone();
                    let kind = subscription.kind.clone();

                    if state::partition_of(instance_key) == self.partition_id {
                        // A suspended instance makes no progress: it does not
                        // correlate messages (Camunda parity with its gated jobs
                        // and timers). Because the message model is unbuffered
                        // (see the note above), the correlation is *dropped* — the
                        // subscription stays `Open` for a future message but this
                        // one does not re-correlate on resume. Drop-on-suspend is
                        // the documented suspension semantics for messages.
                        if self.element_is_halted(instance_key, element_instance_key)
                            || self.subscription_frozen(instance_key, element_instance_key)
                        {
                            continue;
                        }
                        // The instance lives on this partition: correlate and
                        // advance its token inline. This is the only path a
                        // single-partition host ever takes, so its log is
                        // byte-identical to the pre-placement engine.
                        correlated_instances.insert(instance_key);
                        self.advance_correlated_token(
                            &mut log,
                            &mut queue,
                            subscription_key,
                            message_key,
                            instance_key,
                            element_instance_key,
                            element_id,
                            kind,
                            &variables,
                        );
                    } else {
                        // The instance lives on another partition: settle the
                        // canonical subscription here and hand the token-advance to
                        // the host, which routes a `CorrelateMessageSubscription`
                        // continuation to `partition_of(instance_key)`. Mint the
                        // stable delivery identity (#1497) on THIS (the message)
                        // partition so the instance partition dedups a re-driven
                        // continuation after a lost ack.
                        correlated_instances.insert(instance_key);
                        let delivery_key = self.mint_key();
                        self.emit(
                            &mut log,
                            Event::RemoteMessageCorrelation {
                                subscription_key,
                                message_key,
                                instance_key,
                                element_instance_key,
                                element_id,
                                kind,
                                variables: variables.clone(),
                                delivery_key,
                                ack_partition: None,
                            },
                        );
                    }
                }

                let starts_from = log.len();
                // Message start events: a matching message also creates a new
                // instance of every process subscribed at the process level —
                // but only when the message was not already claimed by an open
                // subscription on a running instance. An already-open
                // subscription takes precedence over starting a fresh instance
                // for the same publish (Zeebe parity, issue #1156).
                // Deterministic by process-definition key.
                // The message's variables seed the new instance.
                // Under disk-pressure start shedding (#2277) a message start
                // is dropped; the publish still correlates and buffers.
                let start_decision = start_admission::decide(
                    self.start_admission_shed,
                    start_admission::StartTrigger::Message,
                );
                let mut started: Vec<(String, ElementId, Key)> = if correlated_to_subscription
                    || start_decision != start_admission::StartDecision::Start
                {
                    Vec::new()
                } else {
                    self.state
                        .message_start_subscriptions
                        .values()
                        .filter(|s| s.message_name == message_name)
                        // A suspended definition starts no instance (#2177);
                        // the message still buffers below.
                        .filter(|s| {
                            definition_suspension::creation_allowed(
                                self.state
                                    .suspended_process_definitions
                                    .contains(&s.process_definition_key),
                            )
                        })
                        .map(|s| {
                            (
                                s.process_id.clone(),
                                s.start_element_id.clone(),
                                s.process_definition_key,
                            )
                        })
                        .collect()
                };
                started.sort_unstable();
                for (process_id, start_element_id, process_definition_key) in started {
                    // One active instance per (process, correlation key)
                    // (#2137, Zeebe `MessageCorrelationKeyCheck`).
                    let lock_held = self
                        .state
                        .message_start_locks
                        .get(&process_id)
                        .is_some_and(|m| m.contains_key(&correlation_key))
                        // #3645 (r4979433946): a pending drain reserves the
                        // queue, so a publication never overtakes the older
                        // deferred starts still behind its dead prefix.
                        // r4980592719: only while the queue still holds
                        // entries — expiry may empty it between chunks,
                        // leaving a stale drain that reserves nothing.
                        || (self
                            .state
                            .deferred_start_drain_pending(&process_id, &correlation_key)
                            && self
                                .state
                                .message_start_deferred
                                .get(&process_id)
                                .and_then(|m| m.get(&correlation_key))
                                .is_some_and(|q| !q.is_empty()));
                    let decision = message_start_lock::publish_decision(
                        correlation_key.is_empty(),
                        lock_held,
                        time_to_live,
                    );
                    let lock_partition = match decision {
                        message_start_lock::PublishDecision::StartUnlocked => None,
                        message_start_lock::PublishDecision::StartAndLock => {
                            self.emit(
                                &mut log,
                                Event::MessageStartLockAcquired {
                                    partition: self.partition_id,
                                    process_id: process_id.clone(),
                                    correlation_key: correlation_key.clone(),
                                    message_key,
                                },
                            );
                            Some(self.partition_id)
                        }
                        message_start_lock::PublishDecision::Defer => {
                            self.emit(
                                &mut log,
                                Event::MessageStartDeferred {
                                    partition: self.partition_id,
                                    process_id,
                                    correlation_key: correlation_key.clone(),
                                    message_key,
                                    message_name: message_name.clone(),
                                    start_element_id,
                                    process_definition_key,
                                    variables: variables.clone(),
                                    business_id: business_id.clone(),
                                    deadline: delivery_deadline(deadline, now, time_to_live),
                                },
                            );
                            continue;
                        }
                        message_start_lock::PublishDecision::Drop => continue,
                    };
                    self.start_or_dispatch_instance(
                        &mut log,
                        &mut queue,
                        process_id,
                        start_element_id,
                        variables.clone(),
                        Vec::new(),
                        business_id.clone(),
                        Some(MessageStartCorrelation {
                            message_key,
                            process_definition_key,
                            message_name: message_name.clone(),
                            correlation_key: correlation_key.clone(),
                            lock_partition,
                        }),
                        process_definition_key,
                    );
                }
                // Buffer the message until its deadline (#1874): a subscription
                // opened before then correlates it (see
                // `correlate_buffered_messages`). TTL 0 never buffers. Emitted
                // AFTER the message starts so the per-instance ledger also
                // records every instance this publication started inline: a
                // catch in that instance must wait for ANOTHER message, never
                // consume the one that created it (Zeebe
                // `existMessageCorrelation`).
                if buffers_here && time_to_live > 0 {
                    for e in &log[starts_from..] {
                        if let Event::MessageStartEventCorrelated {
                            message_key: k,
                            instance_key,
                            ..
                        } = e
                        {
                            if *k == message_key {
                                correlated_instances.insert(*instance_key);
                            }
                        }
                    }
                    // Reset the resume cursors when a message is
                    // buffered (cheap; they rebuild lazily on next use).
                    self.buffer_candidates.clear();
                    self.emit(
                        &mut log,
                        Event::MessageBuffered {
                            message_key,
                            partition: self.partition_id,
                            message_name: message_name.clone(),
                            correlation_key: correlation_key.clone(),
                            deadline: now.saturating_add(time_to_live),
                            message_id: message_id.clone(),
                            variables: variables.clone(),
                            correlated_instances: correlated_instances.iter().copied().collect(),
                            time_to_live,
                            business_id: business_id.clone(),
                        },
                    );
                    // Subscriptions opened later in THIS command (by the tokens
                    // the publish advanced or the instances it started) may
                    // take it too; they are all still queued, so scan from here.
                    self.buffer_scan_from = log.len();
                }
            }

            Command::BroadcastSignal {
                signal_name,
                variables,
                signal_key,
            } => {
                // Mint a signal key (returned to the host; carried on the
                // SignalBroadcast event it restores the key generator on replay).
                // A key pre-minted by another partition of the same broadcast
                // (#2168) is reused, so the whole fan-out shares one identity;
                // a foreign key never advances this partition's allocator (the
                // replay fold is partition-scoped).
                let signal_key = match signal_key {
                    Some(k) => k,
                    None => self.mint_key(),
                };
                self.emit(
                    &mut log,
                    Event::SignalBroadcast {
                        signal_key,
                        signal_name: signal_name.clone(),
                    },
                );

                // Correlate to every matching open subscription, deterministic by
                // subscription key. Signals are not buffered: with no match the
                // signal is simply dropped. #2578: at most the fan-out cap per
                // command; the rest is delivered by `ContinueFanout` chunks to
                // the subscriptions that exist now (snapshot semantics).
                self.broadcast_signal_chunk(
                    &mut log,
                    &mut queue,
                    signal_key,
                    &signal_name,
                    &variables,
                    None,
                    None,
                );
            }

            Command::EvaluateConditionalStartEvents {
                variables,
                process_definition_key,
            } => {
                // One resolution, shared with authorization (#3409 review):
                // the starts authorized are exactly the starts minted, even
                // when conditions consume replicated `random number()` draws.
                let planned =
                    self.resolve_conditional_starts(&variables, process_definition_key)?;
                for (definition_key, definition_id, start_ids) in planned {
                    for start_id in start_ids {
                        self.start_instance(
                            &mut log,
                            &mut queue,
                            definition_id.clone(),
                            start_id,
                            variables.clone(),
                            Vec::new(),
                            None,
                            definition_key,
                        );
                    }
                }
            }

            // These three commands are routed by the host between the instance
            // partition (where a token waits) and the message partition
            // (`hash(correlation_key)`, where the canonical subscription lives and
            // where published messages correlate). A single-partition host never
            // emits the events that drive them, so they only fire in a cluster.
            Command::OpenMessageSubscription {
                subscription_key,
                instance_key,
                element_instance_key,
                element_id,
                message_name,
                correlation_key,
                kind,
                delivery_key,
                start_message_key,
                process_id,
            } => {
                // At-least-once ⇒ exactly-once (#1497): a re-delivered open whose
                // `delivery_key` this partition already recorded is acknowledged
                // without being re-applied.
                if delivery_key != 0 && self.state.routed_deliveries.contains(delivery_key) {
                    return Ok((log, queue));
                }
                // Close tombstone (#1497): a `CloseMessageSubscription` for this
                // subscription that landed BEFORE its delayed open (the instance
                // was cancelled while the open backed off) recorded the
                // `subscription_key`; the late open must NOT resurrect a live
                // subscription for the dead instance.
                if self.state.routed_deliveries.is_tombstoned(subscription_key) {
                    return Ok((log, queue));
                }
                // Idempotent: re-delivering an open for a subscription we already
                // hold (at-least-once retry, or a duplicate) is a no-op.
                if !self
                    .state
                    .message_subscriptions
                    .contains_key(&subscription_key)
                {
                    self.emit(
                        &mut log,
                        Event::MessageSubscriptionCreated {
                            subscription_key,
                            instance_key,
                            element_instance_key,
                            element_id,
                            message_name,
                            correlation_key,
                            kind,
                            start_message_key,
                            process_id,
                        },
                    );
                }
                if delivery_key != 0 {
                    self.emit(
                        &mut log,
                        Event::RoutedDeliveryRecorded {
                            delivery_key,
                            recipient_partition: self.partition_id,
                            subscription_key: Some(subscription_key),
                            close_tombstone: false,
                            awaiting_ack: false,
                        },
                    );
                }
            }

            Command::CorrelateMessageSubscription {
                subscription_key,
                message_key,
                instance_key,
                element_instance_key,
                element_id,
                kind,
                variables,
                delivery_key,
                ack_partition,
            } => {
                // At-least-once ⇒ exactly-once (#1497): a re-delivered
                // continuation whose `delivery_key` this partition already
                // recorded is acknowledged without being re-applied. This is the
                // guard that keeps a retried **non-interrupting** boundary
                // correlation — whose `Opening` record intentionally stays open,
                // so the state check below alone would re-fire it — from
                // spawning a second token after a lost ack.
                if delivery_key != 0 && self.state.routed_deliveries.contains(delivery_key) {
                    // A re-driven ack-paced delivery (#1949: the first ack, or
                    // the delivery's reply, was lost) is answered again, from
                    // durable state, so the message partition's in-flight
                    // delivery settles exactly as it would have.
                    if let Some(target_partition) = ack_partition {
                        let ack = PendingCorrelationAck {
                            subscription_key,
                            message_key,
                            instance_key,
                            target_partition,
                            delivery_key,
                        };
                        match self.state.routed_deliveries.receipt(delivery_key) {
                            // The ORIGINAL answer, never one recomputed from
                            // the subscription's later state (#1949).
                            Some(receipt) => {
                                let deferred = receipt.deferred;
                                self.emit_receipt(&mut log, &ack, receipt);
                                // A deferral answered while suspended whose
                                // instance has since resumed: the message
                                // partition re-opens the subscription on this
                                // ack, then needs the resume handshake the
                                // earlier resume could not complete (it found
                                // the delivery still awaiting this ack).
                                if deferred && !self.instance_is_halted(instance_key) {
                                    self.emit_subscription_resuming(&mut log, subscription_key);
                                }
                            }
                            None => self.emit_correlation_ack(&mut log, ack),
                        }
                    }
                    return Ok((log, queue));
                }
                // Advance only while the local record is still `Opening` (a parked
                // token). Once it settles to `Correlated`/`Canceled` — or the
                // instance is gone — a redelivered continuation is safely ignored,
                // which is what makes the routed delivery at-least-once safe. A
                // non-interrupting boundary keeps its `Opening` record open, so
                // every routed message spawns another token.
                //
                // A suspended instance makes no progress (Camunda parity with its
                // gated jobs and timers): the routed correlation is *dropped*. The
                // message model is unbuffered, so a dropped correlation does not
                // re-correlate on resume — drop-on-suspend is the documented
                // suspension semantics for messages. An ack-paced buffered
                // delivery is the exception: it is *deferred* (see
                // `emit_pending_correlation_ack`), so the message stays
                // buffered and the persistent subscription stays open (#1874).
                //
                // A persistent subscription (non-interrupting boundary / event
                // sub-process) never settles, so it instead dedupes on delivery
                // identity: a `message_key` it already correlated is a
                // redelivery and is ignored, while each distinct message still
                // advances.
                let advance = self
                    .state
                    .message_subscriptions
                    .get(&subscription_key)
                    .is_some_and(|s| {
                        s.state == state::MessageSubscriptionState::Opening
                            && !s.correlated_message_keys.contains(&message_key)
                            && !self.scope_teardown_halts(instance_key, s.element_instance_key)
                    })
                    && !self.instance_is_halted(instance_key)
                    && !self.subscription_frozen(instance_key, element_instance_key);
                if advance {
                    // The continuation metadata the canonical (message-partition)
                    // record forwards can be stale: a migration re-points the
                    // local `Opening` record's host and boundary ids but never the
                    // remote copy. The local record is the source of truth for
                    // where the token sits, so resolve the ids from it.
                    let (element_id, kind) = self
                        .state
                        .message_subscriptions
                        .get(&subscription_key)
                        .map(|s| (s.element_id.clone(), s.kind.clone()))
                        .unwrap_or((element_id, kind));
                    self.advance_correlated_token(
                        &mut log,
                        &mut queue,
                        subscription_key,
                        message_key,
                        instance_key,
                        element_instance_key,
                        element_id,
                        kind,
                        &variables,
                    );
                }
                // Ack-paced buffered drain (#1874, Zeebe `CORRELATING`): answer
                // the message partition once this command has drained (see
                // `emit_pending_correlation_ack`).
                if let Some(target_partition) = ack_partition {
                    self.pending_correlation_ack = Some(PendingCorrelationAck {
                        subscription_key,
                        message_key,
                        instance_key,
                        target_partition,
                        delivery_key,
                    });
                }
                if delivery_key != 0 {
                    self.emit(
                        &mut log,
                        Event::RoutedDeliveryRecorded {
                            delivery_key,
                            recipient_partition: self.partition_id,
                            subscription_key: Some(subscription_key),
                            close_tombstone: false,
                            awaiting_ack: false,
                        },
                    );
                }
            }

            Command::AcknowledgeMessageCorrelation {
                subscription_key,
                message_key,
                delivery_key,
                accepted,
                consumed,
                deferred,
                element_id,
            } => {
                // Either way — applied now, or a duplicate / stale ack of a
                // delivery no longer awaited — no re-drive of this delivery
                // can change its reservation any more, so the instance
                // partition may unpin its receipt (#1949). Emitted for a
                // duplicate too: that is how a lost settlement is re-driven.
                if delivery_key != 0 {
                    self.emit(
                        &mut log,
                        Event::MessageCorrelationSettled {
                            subscription_key,
                            delivery_key,
                            partition: self.partition_id,
                        },
                    );
                }
                // Idempotent: only the exact delivery this subscription awaits
                // (message AND delivery key) is acknowledged; a duplicate or a
                // delayed ack of an earlier delivery of the same message is a
                // no-op (#1949).
                let Some(subscription) = self
                    .state
                    .message_subscriptions
                    .get(&subscription_key)
                    .filter(|s| {
                        s.awaiting_ack.is_some_and(|a| {
                            a.message_key == message_key && a.delivery_key == delivery_key
                        })
                    })
                else {
                    return Ok((log, queue));
                };
                let instance_key = subscription.instance_key;
                let index_key = (
                    subscription.message_name.clone(),
                    subscription.correlation_key.clone(),
                );
                // A reservation released while this subscription awaited its
                // own ack (#1949): read before the ack's apply clears it.
                let rescan_from = subscription.rescan_from;
                // The reserved message is gone (the self-routed release of an
                // orphaned reservation, see `pending_buffered_deliveries`):
                // the subscription is offered its backlog again even though
                // the release keeps it open like a deferral.
                let orphaned = !self.state.buffered_messages.contains_key(&message_key);
                self.emit(
                    &mut log,
                    Event::MessageCorrelationAcknowledged {
                        subscription_key,
                        message_key,
                        accepted,
                        consumed,
                        deferred,
                        partition: self.partition_id,
                        element_id,
                    },
                );
                if consumed {
                    // Resume this instance's candidate scan right after the
                    // message just consumed (#1949): every earlier entry was
                    // ineligible when it was chosen, so draining N buffered
                    // messages through ack commands visits O(N) entries in
                    // total, not O(N^2).
                    //
                    // An entry released earlier while this subscription
                    // awaited its ack was skipped by every scan since, so
                    // the cursor then resumes just BEFORE it instead (#1949).
                    if let Some(seq) = self
                        .state
                        .buffered_messages
                        .get(&message_key)
                        .map(|m| m.seq)
                    {
                        let consumed_entry = (seq, message_key);
                        let cursor = match rescan_from {
                            Some(floor) if floor < consumed_entry => self
                                .state
                                .buffered_by_correlation
                                .get(&index_key)
                                .and_then(|set| set.range(..floor).next_back().copied()),
                            _ => Some(consumed_entry),
                        };
                        let cursor_key = (instance_key, index_key.0, index_key.1);
                        match cursor {
                            Some(c) => {
                                self.buffer_candidates.insert(cursor_key, c);
                            }
                            None => {
                                self.buffer_candidates.remove(&cursor_key);
                            }
                        }
                    }
                } else if !deferred {
                    // The reservation was released: the message is available
                    // again, so every OTHER open subscription of this instance
                    // on the same (name, correlation key) — which skipped it
                    // while it was reserved — gets another turn.
                    let others: Vec<Key> = self
                        .state
                        .message_subscriptions
                        .values()
                        .filter(|s| {
                            s.key != subscription_key
                                && s.instance_key == instance_key
                                && s.state == state::MessageSubscriptionState::Open
                                && s.message_name == index_key.0
                                && s.correlation_key == index_key.1
                        })
                        .map(|s| s.key)
                        .collect();
                    self.buffer_requeue.extend(others);
                }
                // A deferral releases the message too, but the WHOLE instance
                // is suspended: a sibling would bounce off it just the same,
                // ping-ponging deliveries without progress (#1949). The resume
                // handshake re-offers every subscription of the instance.
                // Still open (accepted, scope alive): offer it the next
                // buffered message on this command's quiescent pass. A
                // deferred (suspended) subscription is not re-offered: it
                // would bounce off the suspended instance again.
                if (!deferred || orphaned)
                    && self
                        .state
                        .message_subscriptions
                        .get(&subscription_key)
                        .is_some_and(|s| s.state == state::MessageSubscriptionState::Open)
                {
                    self.buffer_requeue.push_back(subscription_key);
                }
            }

            Command::ResumeMessageSubscription {
                subscription_key,
                generation,
            } => {
                // The resume handshake (#1949): re-offer the backlog to an
                // open subscription with nothing in flight. A settled
                // (closed / unknown) subscription is a no-op: its instance
                // record already left `Opening` via the routed close or
                // correlation, so nothing is owed.
                let Some(s) = self
                    .state
                    .message_subscriptions
                    .get(&subscription_key)
                    .filter(|s| s.state == state::MessageSubscriptionState::Open)
                else {
                    return Ok((log, queue));
                };
                // A delivery still awaits its ack (e.g. the original deferred
                // ack is delayed): do NOT confirm. That ack may clear
                // `awaiting_ack` without re-offering anything, so the instance
                // partition must keep re-driving the handshake until it lands
                // on a subscription with nothing in flight.
                if s.awaiting_ack.is_some() {
                    return Ok((log, queue));
                }
                self.buffer_requeue.push_back(subscription_key);
                // Confirm (whatever the backlog holds): from here this
                // partition's own durable state re-drives any re-offered
                // delivery, so the instance partition must stop re-driving
                // the handshake — an empty backlog would otherwise never
                // clear its `resume_pending`.
                let event = Event::MessageSubscriptionResumed {
                    subscription_key,
                    instance_key: s.instance_key,
                    partition: self.partition_id,
                    generation,
                };
                self.emit(&mut log, event);
            }

            Command::SettleMessageCorrelationReceipt {
                subscription_key,
                delivery_key,
            } => {
                // Only a still-pinned receipt is settled: a duplicate
                // settlement is a no-op.
                if self.state.routed_deliveries.receipt(delivery_key).is_some() {
                    self.emit(
                        &mut log,
                        Event::MessageCorrelationReceiptSettled {
                            subscription_key,
                            delivery_key,
                        },
                    );
                }
            }

            Command::ConfirmMessageSubscriptionResume {
                subscription_key,
                generation,
            } => {
                // Only the CURRENT generation's confirmation counts: a delayed
                // confirmation of an older resume is a no-op.
                if let Some(s) = self
                    .state
                    .message_subscriptions
                    .get(&subscription_key)
                    .filter(|s| s.resume_pending && s.resume_generation == generation)
                {
                    let event = Event::MessageSubscriptionResumeConfirmed {
                        subscription_key,
                        instance_key: s.instance_key,
                        generation,
                    };
                    self.emit(&mut log, event);
                }
            }

            Command::CloseMessageSubscription {
                subscription_key,
                instance_key,
                element_instance_key,
                element_id,
                delivery_key,
            } => {
                // At-least-once ⇒ exactly-once (#1497): a re-delivered close
                // whose `delivery_key` is already recorded is acknowledged
                // without being re-applied.
                if delivery_key != 0 && self.state.routed_deliveries.contains(delivery_key) {
                    return Ok((log, queue));
                }
                // Disarm the canonical subscription because the instance partition
                // tore down the waiting element. Idempotent: only an open
                // subscription is cancelled — or a one-shot RESERVED by an
                // ack-paced delivery still in flight (#1949): its reservation
                // marked it `Correlated`, but a deferred answer would re-open
                // it into a phantom wait. Cancelling keeps `awaiting_ack`, so
                // the late ack still settles (and releases) the delivery.
                let open = self
                    .state
                    .message_subscriptions
                    .get(&subscription_key)
                    .is_some_and(|s| match s.state {
                        state::MessageSubscriptionState::Open => true,
                        state::MessageSubscriptionState::Correlated => s.awaiting_ack.is_some(),
                        _ => false,
                    });
                if open {
                    self.emit(
                        &mut log,
                        Event::MessageSubscriptionCanceled {
                            subscription_key,
                            instance_key,
                            element_instance_key,
                            element_id,
                        },
                    );
                }
                // Close tombstone (#1497): record the delivery EVEN WHEN no
                // canonical record existed (the close landed before its delayed
                // open). The recorded key then rejects the late
                // `OpenMessageSubscription` for the same `subscription_key`, so
                // a cancelled instance's subscription is never resurrected.
                if delivery_key != 0 {
                    self.emit(
                        &mut log,
                        Event::RoutedDeliveryRecorded {
                            delivery_key,
                            recipient_partition: self.partition_id,
                            subscription_key: Some(subscription_key),
                            close_tombstone: true,
                            awaiting_ack: false,
                        },
                    );
                }
            }

            Command::CancelInstance {
                instance_key,
                terminate_suspended,
            } => {
                // #2578: chunked past the fan-out cap (see `fanout.rs`).
                self.cancel_instance(&mut log, instance_key, terminate_suspended)?;
            }

            Command::ContinueFanout { key } => {
                self.continue_fanout(&mut log, &mut queue, key);
            }

            Command::FenceEnforcementPolicy => {
                self.emit_enforcement_policy_fence(&mut log);
            }

            Command::DeleteResource {
                resource_key,
                distributed: Some(kind),
                delete_history,
                drain,
                ..
            } => {
                // A per-partition copy (#1954): the deletion was decided on the
                // deployment partition; apply it here at this log position
                // unless the tombstone is already present. Gather: the
                // tombstone, a drain already under way and the definition's
                // live instances resident here (#3209).
                let tombstoned = self.state.deleted_resources.contains_key(&resource_key);
                let draining = self
                    .state
                    .draining_resource_deletions
                    .contains_key(&resource_key);
                // An unstamped (pre-#3209) copy never reads it: it deletes.
                let live = if !drain
                    || tombstoned
                    || draining
                    || kind != resource_deletion::DeletedResourceKind::Process
                {
                    0
                } else {
                    self.state.live_instances_of_definition(resource_key)
                };
                // Decide: the pure kernel.
                match resource_deletion::distributed_step(tombstoned, draining, kind, live, drain) {
                    resource_deletion::DeletionStep::Delete => {
                        self.emit(
                            &mut log,
                            Event::ResourceDeleted {
                                resource_key,
                                kind,
                                delete_history,
                            },
                        );
                    }
                    resource_deletion::DeletionStep::Drain => {
                        self.emit(
                            &mut log,
                            Event::ResourceDeletionDraining {
                                partition: self.partition_id,
                                resource_key,
                                kind,
                                delete_history,
                            },
                        );
                    }
                    // Not yet finalized here: the deployment partition's
                    // outbox keeps the copy owed until it is (#3209).
                    resource_deletion::DeletionStep::StillDraining => {
                        return Err(EngineError::ResourceDeletionDraining { resource_key });
                    }
                    resource_deletion::DeletionStep::AlreadyDeleted
                    | resource_deletion::DeletionStep::RejectLiveInstances
                    | resource_deletion::DeletionStep::NotFound => {}
                }
            }

            Command::CompleteDeferredHistoryCleanup { resource_key } => {
                // Gather (#3273) and decide through the pure kernel: the
                // deferral completes only once every partition finalized.
                if self.state.deferred_history_cleanup_step(resource_key)
                    == resource_deletion::DeferredCleanupStep::Complete
                {
                    self.emit(
                        &mut log,
                        Event::HistoryCleanupDeferral {
                            partition: self.partition_id,
                            resource_key,
                            pending: false,
                            operation_reference: None,
                        },
                    );
                }
            }

            Command::FinalizeResourceDeletion { resource_key } => {
                // Gather (#3209): the tombstone, the drain and, only while
                // draining, the live instances of the definition at this log
                // position (a cold witness is paged in by the storage layer).
                let tombstoned = self.state.deleted_resources.contains_key(&resource_key);
                let draining = self
                    .state
                    .draining_resource_deletions
                    .get(&resource_key)
                    .copied();
                let live =
                    if resource_deletion::finalize_consults_live(tombstoned, draining.is_some()) {
                        self.state.live_instances_of_definition(resource_key)
                    } else {
                        0
                    };
                // Decide: the pure kernel.
                if let (resource_deletion::FinalizeStep::Finalize, Some(d)) = (
                    resource_deletion::finalize_step(tombstoned, draining.is_some(), live),
                    draining,
                ) {
                    self.emit(
                        &mut log,
                        Event::ResourceDeleted {
                            resource_key,
                            kind: d.kind,
                            delete_history: d.delete_history,
                        },
                    );
                }
            }

            Command::FenceResourceDeletion {
                resource_key,
                release,
                attempt,
                drain,
            } => {
                // Gather (#2279, #2447): the tombstone, the held fence and its
                // attempt, the released high-water mark and the live instances
                // of the definition resident on this partition at this log
                // position.
                let tombstoned = self.state.deleted_resources.contains_key(&resource_key);
                let held = self.state.deletion_fence_held_attempt(resource_key);
                let released = self.state.deletion_fence_released_attempt(resource_key);
                if release {
                    // Decide: the pure kernel (#2432). The tombstone wins: a
                    // release ordered after the deciding entry releases
                    // nothing, whatever its proposer saw locally.
                    let step = resource_deletion::release_step(
                        self.partition_id,
                        tombstoned,
                        held,
                        released,
                        attempt,
                    );
                    if matches!(
                        step,
                        resource_deletion::ReleaseStep::Release
                            | resource_deletion::ReleaseStep::ReleaseAndQueue
                    ) {
                        self.emit(
                            &mut log,
                            Event::ResourceDeletionFenceChanged {
                                partition: self.partition_id,
                                resource_key,
                                fenced: false,
                                attempt,
                            },
                        );
                        // On the deployment partition this release is the
                        // attempt's logged abort: the releases it owes every
                        // other partition are queued in the same command, so
                        // they are durable the moment the abort is (#2447).
                        if step == resource_deletion::ReleaseStep::ReleaseAndQueue {
                            let mut target = 1;
                            while target < self.num_partitions {
                                self.emit(
                                    &mut log,
                                    Event::ResourceDeletionReleaseQueued {
                                        partition: self.partition_id,
                                        resource_key,
                                        target,
                                        through: attempt,
                                        tombstone: false,
                                        drain: false,
                                    },
                                );
                                target += 1;
                            }
                        }
                    }
                } else {
                    // Only an unstamped (pre-#3209) fence reads the live
                    // count: a stamped one drains them instead.
                    let live = if resource_deletion::fence_consults_live(
                        tombstoned, held, released, attempt, drain,
                    ) {
                        self.state.live_instances_of_definition(resource_key)
                    } else {
                        0
                    };
                    // Decide: the pure kernel.
                    match resource_deletion::fence_step(
                        tombstoned, held, released, attempt, live, drain,
                    ) {
                        resource_deletion::FenceStep::RejectLiveInstances => {
                            return Err(EngineError::ResourceHasLiveInstances {
                                resource_key,
                                live_instances: live,
                            });
                        }
                        resource_deletion::FenceStep::Fence => {
                            self.emit(
                                &mut log,
                                Event::ResourceDeletionFenceChanged {
                                    partition: self.partition_id,
                                    resource_key,
                                    fenced: true,
                                    attempt,
                                },
                            );
                        }
                        resource_deletion::FenceStep::AlreadyFenced
                        | resource_deletion::FenceStep::Stale
                        | resource_deletion::FenceStep::AlreadyDeleted => {}
                    }
                }
            }

            Command::BeginResourceDeletion {
                resource_key,
                drain,
            } => {
                // Gather (#2447): as for a fence, on the deployment partition.
                let tombstoned = self.state.deleted_resources.contains_key(&resource_key);
                // An unknown key opens no attempt (#2447 review): its abort
                // would leave released-attempt entries that only a tombstone
                // clears, so distinct unknown keys would grow state forever.
                // A tombstoned key still begins (retries re-drive the copies).
                if !tombstoned && self.state.deployed_resource_kind(resource_key).is_none() {
                    return Err(EngineError::ResourceNotFound { resource_key });
                }
                // A deletion already decided and draining here (#3209) opens
                // no new attempt: it completes once its instances end.
                if !tombstoned
                    && self
                        .state
                        .draining_resource_deletions
                        .contains_key(&resource_key)
                {
                    return Err(EngineError::ResourceDeletionDraining { resource_key });
                }
                let held = self.state.deletion_fence_held_attempt(resource_key);
                let released = self.state.deletion_fence_released_attempt(resource_key);
                let attempt = resource_deletion::next_attempt(held, released);
                // Only an unstamped (pre-#3209) begin reads the live count.
                let live = if resource_deletion::fence_consults_live(
                    tombstoned, held, released, attempt, drain,
                ) {
                    self.state.live_instances_of_definition(resource_key)
                } else {
                    0
                };
                // Decide: the pure kernel. A fresh attempt is never stale.
                match resource_deletion::fence_step(
                    tombstoned, held, released, attempt, live, drain,
                ) {
                    resource_deletion::FenceStep::RejectLiveInstances => {
                        return Err(EngineError::ResourceHasLiveInstances {
                            resource_key,
                            live_instances: live,
                        });
                    }
                    resource_deletion::FenceStep::Fence => {
                        self.emit(
                            &mut log,
                            Event::ResourceDeletionFenceChanged {
                                partition: self.partition_id,
                                resource_key,
                                fenced: true,
                                attempt,
                            },
                        );
                    }
                    resource_deletion::FenceStep::AlreadyFenced
                    | resource_deletion::FenceStep::Stale
                    | resource_deletion::FenceStep::AlreadyDeleted => {}
                }
            }

            Command::ReleaseResourceDeletionFenceThrough {
                resource_key,
                through,
            } => {
                // Gather (#2447): the tombstone, the held fence and the
                // released high-water mark at this log position.
                let tombstoned = self.state.deleted_resources.contains_key(&resource_key);
                let held = self.state.deletion_fence_held_attempt(resource_key);
                let released = self.state.deletion_fence_released_attempt(resource_key);
                // Decide: the pure kernel.
                if !tombstoned && resource_deletion::release_through_emits(held, released, through)
                {
                    self.emit(
                        &mut log,
                        Event::ResourceDeletionFenceReleasedThrough {
                            partition: self.partition_id,
                            resource_key,
                            through,
                        },
                    );
                }
            }

            Command::AckResourceDeletionRelease {
                resource_key,
                target,
                through,
                tombstone,
            } => {
                // Gather (#2447): the owed outbox entry; decide: the kernel.
                let owed = self.state.deletion_release_owed(resource_key, target);
                if resource_deletion::outbox_ack_clears(owed, through, tombstone) {
                    self.emit(
                        &mut log,
                        Event::ResourceDeletionReleaseAcked {
                            partition: self.partition_id,
                            resource_key,
                            target,
                            through,
                            tombstone,
                        },
                    );
                }
            }

            Command::DeleteResource {
                resource_key,
                distributed: None,
                delete_history,
                attempt,
                drain,
            } => {
                // An attempt aborted on this (the deployment) partition
                // refuses its deciding entry (#2447): the other partitions'
                // fences are being released, so it must never delete.
                if !resource_deletion::decide_admitted(
                    self.state.deletion_fence_held_attempt(resource_key),
                    self.state.deletion_fence_released_attempt(resource_key),
                    attempt,
                ) && !self.state.deleted_resources.contains_key(&resource_key)
                {
                    return Err(EngineError::ResourceDeletionInProgress { resource_key });
                }
                // Already decided and draining here (#3209): not decided twice.
                if self
                    .state
                    .draining_resource_deletions
                    .contains_key(&resource_key)
                {
                    return Err(EngineError::ResourceDeletionDraining { resource_key });
                }
                // Gather: classify the key and count the definition's live
                // instances resident on this partition.
                let kind = self.state.deployed_resource_kind(resource_key);
                let live = match kind {
                    Some(resource_deletion::DeletedResourceKind::Process) => {
                        self.state.live_instances_of_definition(resource_key)
                    }
                    _ => 0,
                };
                // Decide: the pure kernel.
                let step = resource_deletion::deletion_step(kind, live, drain);
                match (step, kind) {
                    (
                        resource_deletion::DeletionStep::Delete
                        | resource_deletion::DeletionStep::Drain,
                        Some(kind),
                    ) => {
                        if step == resource_deletion::DeletionStep::Drain {
                            // #3209 (Camunda 8.10): accepted while instances
                            // run; finalized here once the last one ends.
                            self.emit(
                                &mut log,
                                Event::ResourceDeletionDraining {
                                    partition: self.partition_id,
                                    resource_key,
                                    kind,
                                    delete_history,
                                },
                            );
                        } else {
                            self.emit(
                                &mut log,
                                Event::ResourceDeleted {
                                    resource_key,
                                    kind,
                                    delete_history,
                                },
                            );
                        }
                        // #3273: a drain-stamped `deleteHistory` deletion
                        // defers its history cleanup until every partition
                        // has finalized the drain, durably with the decision.
                        if resource_deletion::defers_history_cleanup(kind, delete_history, drain) {
                            self.emit(
                                &mut log,
                                Event::HistoryCleanupDeferral {
                                    partition: self.partition_id,
                                    resource_key,
                                    pending: true,
                                    operation_reference: self.operation_reference,
                                },
                            );
                        }
                        // The deletion copies every other partition is owed
                        // are queued with the decision itself (#2447), so a
                        // crash before the fan-out never strands a fence.
                        if resource_deletion::queues_releases(self.partition_id, attempt) {
                            let mut target = 1;
                            while target < self.num_partitions {
                                self.emit(
                                    &mut log,
                                    Event::ResourceDeletionReleaseQueued {
                                        partition: self.partition_id,
                                        resource_key,
                                        target,
                                        through: attempt,
                                        tombstone: true,
                                        drain,
                                    },
                                );
                                target += 1;
                            }
                        }
                    }
                    (resource_deletion::DeletionStep::RejectLiveInstances, _) => {
                        return Err(EngineError::ResourceHasLiveInstances {
                            resource_key,
                            live_instances: live,
                        });
                    }
                    _ => return Err(EngineError::ResourceNotFound { resource_key }),
                }
            }

            Command::SetProcessDefinitionSuspension {
                process_definition_key,
                suspended,
            } => {
                // Gather: the version must be deployed on this partition.
                // `process_by_key` also covers pre-retention snapshots, whose
                // `process_versions` is empty while `processes` is not.
                if self.state.process_by_key(process_definition_key).is_none() {
                    return Err(EngineError::ProcessNotFound {
                        process_id: process_definition_key.to_string(),
                    });
                }
                let currently = self
                    .state
                    .suspended_process_definitions
                    .contains(&process_definition_key);
                // Decide: the pure kernel.
                if definition_suspension::suspension_step(currently, suspended)
                    == definition_suspension::SuspensionStep::Change
                {
                    self.emit(
                        &mut log,
                        Event::ProcessDefinitionSuspensionChanged {
                            process_definition_key,
                            suspended,
                            revision: definition_suspension::next_revision(
                                self.state
                                    .definition_suspension_revision(process_definition_key),
                            ),
                        },
                    );
                }
            }

            Command::InstallDeployment {
                events,
                stage,
                fragment,
            } => {
                // Every carried deployment record, unconditionally (#2284): the
                // emitted events depend on the command and the log-derived
                // staging buffer alone, so every replica journals the same
                // records whatever definitions it already holds.
                let carried: Vec<Event> = events.into_iter().filter(Event::is_deployment).collect();
                // Gather (the staging buffer, its unit and publication mode),
                // then decide: the pure kernel. A batch of a unit other than
                // the staged one stages and publishes nothing (#2387).
                // A record fragment (#2420): its last slice reassembles,
                // with the pending ones, into ONE deployment record. The
                // pending slices are dropped when this batch discards the
                // buffer (a `Begin` of another unit).
                let shape = install_stage::InstallFragment::shape(fragment.as_ref());
                let pending = !self.state.staged_deployment_install_fragment.is_empty();
                let has_staged = !self.state.staged_deployment_install.is_empty()
                    || self.state.staged_deployment_install_unit != 0;
                let completed: Option<Event> = match &fragment {
                    Some(f) if f.last => {
                        let mut whole = if has_staged
                            && self.state.staged_deployment_install_unit == stage.unit()
                        {
                            self.state.staged_deployment_install_fragment.clone()
                        } else {
                            String::new()
                        };
                        whole.push_str(&f.bytes);
                        crate::event::decode_install_fragment_record(&whole)
                    }
                    _ => None,
                };
                let step = install_stage::install_step_fragmented(
                    stage,
                    has_staged,
                    self.state.staged_deployment_install_unit,
                    self.state.staged_deployment_install_seq,
                    self.state.staged_deployment_install_marked,
                    install_stage::FragmentInput {
                        shape,
                        carries_records: !carried.is_empty(),
                        pending,
                        valid: shape != install_stage::FragmentShape::Last || completed.is_some(),
                    },
                );
                // A LEGACY unit's `Commit` re-emits every staged record into
                // ONE atomic journal frame, so refuse a staged batch that
                // would grow the unit past what that frame can carry (#2387).
                // A marker-published unit (#2423) commits through a
                // fixed-size `DeploymentInstallCommitted`, so it is unbounded
                // here.
                if install_stage::staged_bound_applies(stage)
                    && (step.stage_carried || step.publish_staged)
                {
                    let staged_bytes = if step.publish_staged
                        || matches!(stage, install_stage::InstallStage::Continue { .. })
                    {
                        self.state.staged_deployment_install_bytes
                    } else {
                        0
                    };
                    let carried_bytes = carried
                        .iter()
                        .map(Event::install_record_frame_bytes)
                        .fold(0u64, u64::saturating_add);
                    if !install_stage::staged_total_fits(staged_bytes, carried_bytes) {
                        return Err(EngineError::StagedInstallTooLarge {
                            staged_bytes,
                            carried_bytes,
                            limit: install_stage::MAX_STAGED_INSTALL_BYTES,
                        });
                    }
                }
                if step.discard_staged {
                    self.emit(&mut log, Event::DeploymentInstallStagingCleared {});
                }
                if step.stage_carried && shape == install_stage::FragmentShape::Partial {
                    if let Some(f) = fragment {
                        self.emit(
                            &mut log,
                            Event::DeploymentInstallFragmentStaged {
                                unit: stage.unit(),
                                seq: stage.seq(),
                                bytes: f.bytes,
                                identity: f.identity,
                                model_capabilities: f.model_capabilities,
                                revision: f.revision,
                            },
                        );
                    }
                } else if step.stage_carried {
                    // A record completed from fragments (#2420) is staged
                    // like a carried one.
                    let carried = match completed {
                        Some(record) => vec![record],
                        None => carried,
                    };
                    // A staged unit publishes only on its commit batch (#2387),
                    // so a create between batches never sees part of it. Every
                    // accepted staged batch emits (even empty) so the buffer
                    // takes its unit id, position and publication mode.
                    self.emit(
                        &mut log,
                        Event::DeploymentInstallStaged {
                            records: carried,
                            unit: stage.unit(),
                            seq: stage.seq(),
                            marked: stage.is_marked(),
                        },
                    );
                } else if step.publish_carried {
                    if step.publish_staged {
                        if stage.is_marked() {
                            // #2423: one small durable marker publishes the
                            // staged records wherever they are applied
                            // (engine, replay, read model).
                            self.emit(
                                &mut log,
                                Event::DeploymentInstallCommitted {
                                    unit: stage.unit(),
                                    seq: stage.seq(),
                                },
                            );
                        } else {
                            let staged = self.state.staged_deployment_install.clone();
                            self.emit(&mut log, Event::DeploymentInstallStagingCleared {});
                            for event in staged {
                                self.emit(&mut log, event);
                            }
                        }
                    }
                    for event in carried {
                        self.emit(&mut log, event);
                    }
                }
            }

            Command::SuspendInstance { instance_key } => {
                // Camunda parity: only an `Active` instance can be suspended.
                // Suspending an already-suspended instance is an idempotent
                // no-op; an unknown key is a clean 404; any terminal state is an
                // illegal transition.
                match self.state.instances.get(&instance_key) {
                    Some(instance) => match instance.state {
                        ProcessInstanceState::Active => {
                            self.emit(
                                &mut log,
                                Event::ProcessInstanceSuspended {
                                    instance_key,
                                    at: now,
                                },
                            );
                        }
                        ProcessInstanceState::Suspended => {
                            // Already suspended — no-op.
                        }
                        other => {
                            return Err(EngineError::InstanceTransitionInvalid {
                                instance_key,
                                from: other.as_str(),
                                to: "SUSPENDED",
                            })
                        }
                    },
                    None => return Err(EngineError::InstanceNotFound { instance_key }),
                }
            }

            Command::ResumeInstance { instance_key } => {
                // Camunda parity: only a `Suspended` instance can be resumed.
                // Resuming an already-active instance is an idempotent no-op; an
                // unknown key is a clean 404; any terminal state is illegal.
                match self.state.instances.get(&instance_key) {
                    Some(instance) => match instance.state {
                        ProcessInstanceState::Suspended => {
                            self.emit(&mut log, Event::ProcessInstanceResumed { instance_key });
                            self.reoffer_buffered_after_resume(&mut log, instance_key);
                        }
                        ProcessInstanceState::Active => {
                            // Already active — no-op.
                        }
                        other => {
                            return Err(EngineError::InstanceTransitionInvalid {
                                instance_key,
                                from: other.as_str(),
                                to: "ACTIVE",
                            })
                        }
                    },
                    None => return Err(EngineError::InstanceNotFound { instance_key }),
                }
            }

            Command::MigrateInstance {
                instance_key,
                target_process_definition_key,
                mapping_instructions,
            } => {
                // 1. Only an active instance can be migrated; unknown or finished
                //    is a clean 404 (mirrors CancelInstance).
                let source_process_id = match self.state.instances.get(&instance_key) {
                    Some(i) if i.state == ProcessInstanceState::Active => i.process_id.clone(),
                    _ => return Err(EngineError::InstanceNotFound { instance_key }),
                };

                // 2. The target definition must be deployed. `state.processes` is
                //    keyed by process id and retains only the latest version, so
                //    the target key must belong to a currently-deployed latest
                //    version (Phase 1 limitation, matches the model).
                let target = self
                    .state
                    .processes
                    .values()
                    .find(|dp| dp.key == target_process_definition_key)
                    .ok_or(EngineError::TargetProcessDefinitionNotFound {
                        process_definition_key: target_process_definition_key,
                    })?;
                let target_process_id = target.definition.id.clone();
                // A migration lands a live instance on the target exactly like a
                // create does, so a target fenced by an in-flight deletion
                // refuses it retryably (#2279).
                if self
                    .state
                    .creation_blocked_by_deletion(&target_process_definition_key)
                {
                    return Err(self.creation_refusal(target_process_definition_key));
                }

                // The instance's current definition is the source of truth for its
                // active elements' types (only the latest version is retained).
                // Resolved through the instance's pinned definition key, never
                // the latest-by-id index: a same-process-id migration (v1 -> v2)
                // must plan against the version the instance actually runs.
                let source_def = self
                    .state
                    .instances
                    .get(&instance_key)
                    .and_then(|i| self.state.definition_for(i))
                    .ok_or(EngineError::ProcessNotFound {
                        process_id: source_process_id.clone(),
                    })?;

                // 3. No duplicate source ids; every mapped source/target element
                //    exists; each mapped pair keeps the same BPMN type (compared
                //    by discriminant only, so a service task may map to one with a
                //    different job type — Zeebe parity).
                let mut mapped: BTreeMap<String, String> = BTreeMap::new();
                for (src, tgt) in &mapping_instructions {
                    if mapped.contains_key(src) {
                        return Err(EngineError::DuplicateMappingSourceElement {
                            instance_key,
                            element_id: src.clone(),
                        });
                    }
                    let src_el = migration::migration_node(&source_def.definition, src)
                        .ok_or_else(|| EngineError::MappingSourceElementNotFound {
                            instance_key,
                            element_id: src.clone(),
                        })?;
                    let tgt_el =
                        migration::migration_node(&target.definition, tgt).ok_or_else(|| {
                            EngineError::MappingTargetElementNotFound {
                                target_process_definition_key,
                                element_id: tgt.clone(),
                            }
                        })?;
                    // A compensation boundary mapped onto a boundary of another
                    // event type gets Zeebe's dedicated rejection (#1631).
                    if let Some(target_event_type) =
                        migration::compensation_boundary_type_change(&src_el, &tgt_el)
                    {
                        return Err(EngineError::MigrationCompensationBoundaryTypeChanged {
                            instance_key,
                            process_id: source_process_id.clone(),
                            source_boundary_id: src.clone(),
                            target_boundary_id: tgt.clone(),
                            target_event_type,
                        });
                    }
                    if !src_el.same_type_as(&source_def.definition, &tgt_el, &target.definition) {
                        return Err(EngineError::MappedElementTypeChanged {
                            instance_key,
                            source_element_id: src.clone(),
                            target_element_id: tgt.clone(),
                        });
                    }
                    mapped.insert(src.clone(), tgt.clone());
                }
                // 3a. Ad-hoc sub-process inner instances (#1630): each activated
                //     tool runs beneath a `<container>#innerInstance` element
                //     instance that has no definition element of its own, so
                //     it cannot be named in a mapping instruction (an explicit
                //     one fails the source-element lookup above, Zeebe parity).
                //     Like Zeebe, derive its mapping from the container's.
                let mut mapping_instructions = mapping_instructions;
                let mut inner_mappings: Vec<(String, String)> = mapping_instructions
                    .iter()
                    .filter(|(src, _)| migration::is_adhoc_container(&source_def.definition, src))
                    .map(|(src, tgt)| (adhoc_inner_instance_id(src), adhoc_inner_instance_id(tgt)))
                    .collect();
                inner_mappings.sort();
                for (src, tgt) in &inner_mappings {
                    mapped.insert(src.clone(), tgt.clone());
                }
                mapping_instructions.extend(inner_mappings);

                // 4. Reject element classes Zeebe does not migrate yet: an
                //    active element instance whose kind is listed in
                //    `unsupported_migration_reason` (currently none).
                //    Embedded sub-processes and boundary / intermediate catch
                //    events are migrated (#1374): their flow scopes and
                //    subscriptions are planned in `engine/migration.rs`. Call
                //    activities are migrated (#1553): the parent element
                //    instance is remapped and its child instance keeps the
                //    parent link untouched (Zeebe `MigrateCallActivityTest`).
                #[allow(clippy::expect_used, reason = "instance existence checked above")]
                let instance = self
                    .state
                    .instances
                    .get(&instance_key)
                    .expect("instance existence checked above");
                // `active` is a BTreeMap (#1662): already in key order.
                let mut active_elements: Vec<(Key, String)> = instance
                    .active
                    .iter()
                    .map(|(k, e)| (*k, e.clone()))
                    .collect();
                let mut active_ids: Vec<String> =
                    active_elements.iter().map(|(_, e)| e.clone()).collect();
                active_ids.sort();
                active_ids.dedup();
                for eid in &active_ids {
                    if let Some(el) = source_def.definition.element(eid) {
                        if let Some(reason) = unsupported_migration_reason(&el.kind) {
                            return Err(EngineError::UnsupportedMigration {
                                instance_key,
                                element_id: eid.clone(),
                                reason: reason.to_string(),
                            });
                        }
                    }
                }

                // 4a. Compensation subscriptions (#1631, Zeebe
                //     `ProcessInstanceMigrationCatchEventBehavior`): a completed
                //     compensable activity whose compensation boundary is mapped
                //     follows it (with its flow-scope chain) to the target; an
                //     unmapped one is deleted. In-flight waits are keyed by
                //     active elements, which the general mapping re-points.
                let compensation_subscriptions = migration::plan_compensation_migration(
                    instance_key,
                    &source_process_id,
                    &target_process_id,
                    &source_def.definition,
                    &target.definition,
                    &mapped,
                    &instance.compensable,
                )?;

                // 4b. LEGACY event-based gateway races (#1554 / #1676): before
                //     the `event-gateway-runtime-v1` latch (#2004) — or for a
                //     legacy race still recorded in `races` — validate where
                //     mapped catch events land and collect unmapped race
                //     members to withdraw (exempt from the step-5 mapping
                //     requirement). The check is keyed by element id; the
                //     persisted per-activation membership (`races`) keeps twin
                //     activations of one gateway independent. Once latched, a
                //     gateway waits on its own subscriptions and is migrated
                //     with them (`plan_migration`).
                let legacy_races = !self.state.event_gateway_runtime_latched
                    || !self
                        .state
                        .instances
                        .get(&instance_key)
                        .is_none_or(|i| i.races.is_empty());
                let withdrawn = if legacy_races {
                    Self::check_migrated_event_gateway_races(
                        instance_key,
                        &source_def.definition,
                        &target.definition,
                        &mapped,
                        &active_elements,
                        |eik| self.scope_of(instance_key, eik),
                        |eik| {
                            self.state
                                .instances
                                .get(&instance_key)
                                .and_then(|i| i.races.get(&eik).copied())
                        },
                    )?
                } else {
                    Vec::new()
                };
                active_elements.retain(|e| !withdrawn.contains(e));
                active_ids.retain(|id| active_elements.iter().any(|(_, e)| e == id));
                // 4c. Event sub-process triggers (#1555) rest on their host
                //     *scope*, not on an active element: they are reconciled
                //     per scope against the target by `plan_migration`
                //     (`plan_event_subprocess_migration`, #1379).

                // 5. Every active element instance must have a mapping.
                for eid in &active_ids {
                    if !mapped.contains_key(eid) {
                        return Err(EngineError::UnmappedActiveElement {
                            instance_key,
                            element_id: eid.clone(),
                        });
                    }
                }

                // 5b'. A triggered event-based gateway that is still active
                //      (an end listener or a completion incident holds it,
                //      #2004) has RECORDED its winning catch but not yet
                //      activated it: finishing the gateway activates that
                //      catch under the target, so it must be mapped like an
                //      active element. Mapping the gateway then keeps it a
                //      target of the mapped gateway (step 5's catch check).
                let pending_catches: Vec<String> = self
                    .state
                    .instances
                    .get(&instance_key)
                    .map(|i| {
                        i.gateway_triggers
                            .iter()
                            .filter(|(gw, t)| {
                                i.active.contains_key(gw)
                                    && !i.active.contains_key(&t.catch_element_instance_key)
                            })
                            .map(|(_, t)| t.catch_element_id.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                for catch in &pending_catches {
                    if !mapped.contains_key(catch) {
                        return Err(EngineError::UnmappedActiveElement {
                            instance_key,
                            element_id: catch.clone(),
                        });
                    }
                }

                // 5b. A parked ad-hoc tool retry (#1630 review): an
                //     activation / job-type incident names a PENDING tool
                //     that has no active element instance yet, so step 5
                //     cannot see it. Resolving the incident re-activates
                //     that tool under the target, so it must be mapped like
                //     an active element and stay in its mapped container.
                let mut pending_tools: Vec<String> = self
                    .state
                    .incidents
                    .values()
                    .filter(|i| {
                        i.instance_key == instance_key
                            && i.state == crate::state::IncidentState::Active
                    })
                    .filter_map(|i| match &i.redrive {
                        Some(crate::state::IoMappingRedrive::AdHocToolActivation {
                            element_id,
                            ..
                        })
                        | Some(crate::state::IoMappingRedrive::AdHocToolJobType {
                            element_id,
                            ..
                        }) => Some(element_id.clone()),
                        _ => None,
                    })
                    .collect();
                pending_tools.sort();
                pending_tools.dedup();
                for tool in &pending_tools {
                    let Some(tgt_tool) = mapped.get(tool) else {
                        return Err(EngineError::UnmappedActiveElement {
                            instance_key,
                            element_id: tool.clone(),
                        });
                    };
                    let container_of = |def: &ProcessDefinition, id: &str| {
                        def.adhoc
                            .iter()
                            .find(|ad| ad.tools.iter().any(|t| t.element_id == id))
                            .map(|ad| ad.container_id.clone())
                    };
                    let source_container = container_of(&source_def.definition, tool);
                    let expected = source_container
                        .as_ref()
                        .and_then(|c| mapped.get(c).cloned())
                        .or(source_container);
                    let actual = container_of(&target.definition, tgt_tool);
                    if expected != actual {
                        return Err(EngineError::MigrationFlowScopeChanged {
                            instance_key,
                            element_id: tool.clone(),
                            source_flow_scope_id: expected,
                            target_flow_scope_id: actual,
                        });
                    }
                }

                // 5a. Zeebe `requireUnchangedFlowScope`: the target element's
                //     flow scope must be the mapped target of the source
                //     element's flow scope (the process itself for a
                //     process-level element). The applier re-points the scope
                //     tree by the same mapping, so this keeps it consistent.
                //     Then the catch-event preconditions: mapped boundaries stay
                //     attached and are not merged.
                for (_, eid) in &active_elements {
                    #[allow(
                        clippy::expect_used,
                        reason = "step 5 guarantees every active element is mapped"
                    )]
                    let tgt = mapped.get(eid).expect("step 5 guarantees a mapping");
                    // Loop-kind changes are rejected (plain <-> multi-instance
                    // and parallel <-> sequential): the preserved scope carries
                    // (or lacks) MI bookkeeping — e.g. N concurrent inner
                    // instances — that the target's loop characteristics would
                    // contradict. `None` = plain, `Some(sequential)` = MI.
                    let source_mi = source_def
                        .definition
                        .element(eid)
                        .and_then(|e| e.multi_instance.as_ref().map(|m| m.sequential));
                    let target_mi = target
                        .definition
                        .element(tgt)
                        .and_then(|e| e.multi_instance.as_ref().map(|m| m.sequential));
                    match (source_mi, target_mi) {
                        (Some(s), Some(t)) if s != t => {
                            return Err(EngineError::MigrationLoopCharacteristicsChanged {
                                instance_key,
                                source_element_id: eid.clone(),
                                target_element_id: tgt.clone(),
                            });
                        }
                        (Some(_), None) | (None, Some(_)) => {
                            // Zeebe reports the element-instance types: an MI
                            // body is `MULTI_INSTANCE_BODY`, a plain activity
                            // its own BPMN type.
                            let type_of = |def: &ProcessDefinition, id: &str, mi: bool| {
                                if mi {
                                    "MULTI_INSTANCE_BODY".to_string()
                                } else {
                                    def.element(id)
                                        .map(|e| e.kind.type_name().to_string())
                                        .unwrap_or_default()
                                }
                            };
                            return Err(EngineError::MigrationMultiInstanceMismatch {
                                instance_key,
                                source_element_id: eid.clone(),
                                source_element_type: type_of(
                                    &source_def.definition,
                                    eid,
                                    source_mi.is_some(),
                                ),
                                target_element_id: tgt.clone(),
                                target_element_type: type_of(
                                    &target.definition,
                                    tgt,
                                    target_mi.is_some(),
                                ),
                            });
                        }
                        _ => {}
                    }
                    let expected =
                        match migration::migration_flow_scope(&source_def.definition, eid) {
                            Some(scope) => mapped.get(&scope).cloned(),
                            None => Some(target_process_id.clone()),
                        };
                    let actual = migration::migration_flow_scope(&target.definition, tgt)
                        .unwrap_or_else(|| target_process_id.clone());
                    if expected.as_deref() != Some(actual.as_str()) {
                        return Err(EngineError::MigrationFlowScopeChanged {
                            instance_key,
                            element_id: eid.clone(),
                            source_flow_scope_id: expected,
                            target_flow_scope_id: Some(actual),
                        });
                    }
                    Self::check_migrated_catch_events(
                        instance_key,
                        &source_def.definition,
                        &target.definition,
                        &mapped,
                        eid,
                        tgt,
                    )?;
                }
                // 5a'. Event sub-processes of a live scope may not merge onto
                //      one target event sub-process (#1379).
                Self::check_migrated_event_subprocesses(
                    instance_key,
                    &source_def.definition,
                    &target.definition,
                    &mapped,
                    &active_elements,
                )?;

                // 5b. An already-*open* parallel-gateway join (a token has
                //     arrived on some but not all of its incoming flows) carries
                //     durable count-vs-threshold state: `join_flow_arrivals`
                //     (and, for pre-#1233 journals, `join_counts`) holds the
                //     tokens counted per incoming flow, but the set of flows it
                //     must cover is read *live from the definition* at fire time
                //     (`activate_join` calls `incoming_count`, which
                //     resolves against the instance's current process). Migration
                //     swaps that definition, so mapping an open join onto a target
                //     gateway with a different incoming-flow count silently
                //     re-interprets the partial count against a new threshold:
                //     the join can early-fire (target arity <= tokens already
                //     arrived) or deadlock (target arity is unreachable because
                //     the missing source flows do not exist in the target). The
                //     discriminant-only type check in step 3 does not catch this
                //     — both are `ParallelGateway`. Require incoming-flow-count
                //     parity for every open join. This is the general guard for
                //     the failure-mode class "durable count state whose threshold
                //     lives in the definition being migrated away"; parallel-join
                //     is the only such element today. Only *open* joins are
                //     guarded: a join with no arrivals yet has no durable count to
                //     re-interpret, so it may safely adopt the target's arity.
                #[allow(clippy::expect_used, reason = "instance existence checked above")]
                let instance = self
                    .state
                    .instances
                    .get(&instance_key)
                    .expect("instance existence checked above");
                // Joins are keyed per flow-scope instance (#1580): every open
                // join of every scope instance is checked.
                // `join_instances` is a BTreeMap (#1662): keys iterate in order.
                let open_joins: Vec<state::JoinKey> =
                    instance.join_instances.keys().cloned().collect();
                for join in open_joins {
                    let src = join.element_id.clone();
                    let join_kind = source_def.definition.elements.get(&src).map(|e| &e.kind);
                    let is_parallel_join = matches!(join_kind, Some(ElementKind::ParallelGateway));
                    let is_inclusive_join =
                        matches!(join_kind, Some(ElementKind::InclusiveGateway));
                    if !is_parallel_join && !is_inclusive_join {
                        continue;
                    }
                    #[allow(
                        clippy::expect_used,
                        reason = "step 5 guarantees an open join is mapped"
                    )]
                    let tgt = mapped
                        .get(&src)
                        .expect("an open join is active, so step 5 guarantees it is mapped");
                    // An inclusive join accepts when its taken flows cover its
                    // incoming flows, or when no active path can still reach it
                    // (#1241). Every *identified* arrival must name an incoming
                    // flow of the target (the per-flow check below), so the
                    // covering test cannot early-fire under a different arity —
                    // an open inclusive join with only identified arrivals may
                    // migrate across an arity change. An *unidentified* arrival
                    // (`join_counts`) counts as one taken flow of the arity it
                    // was recorded under, so it needs parity just like a
                    // parallel join.
                    let has_unidentified = instance.join_counts.get(&join).is_some_and(|n| *n > 0);
                    if is_parallel_join || has_unidentified {
                        let source_incoming_count = source_def.definition.incoming_count(&src);
                        let target_incoming_count = target.definition.incoming_count(tgt);
                        if source_incoming_count != target_incoming_count {
                            return Err(EngineError::MigratedParallelJoinArityChanged {
                                instance_key,
                                source_element_id: src,
                                target_element_id: tgt.clone(),
                                source_incoming_count,
                                target_incoming_count,
                            });
                        }
                    }
                    // Each flow a parallel or inclusive join has counted a token
                    // on must still be an incoming flow of the target join (after
                    // the applier renames its source by the same mapping). A
                    // parallel join would otherwise count a flow that no longer
                    // exists and fire early; an inclusive join would carry a token
                    // no flow can consume. Zeebe requires a target for every taken
                    // sequence flow into either gateway
                    // (`requireNonNullTargetSequenceFlowId`, #1233, #1237).
                    //
                    // Unidentified arrivals (`join_counts`: a pre-#1233 journal,
                    // or a modification that activated the join directly) name
                    // no flow, so there is nothing to look up. Each counts as
                    // one taken flow, exactly as before #1233, and the arity
                    // parity check above keeps that reading valid in the target.
                    // Rejecting them instead would strand every half-open
                    // legacy join on its old definition.
                    if let Some(arrivals) = instance.join_flow_arrivals.get(&join) {
                        for (flow, _) in arrivals.iter() {
                            let migrated = IncomingFlow {
                                from: mapped.get(&flow.from).unwrap_or(&flow.from).clone(),
                                ordinal: flow.ordinal,
                            };
                            if !target.definition.has_incoming_flow(tgt, &migrated) {
                                return Err(EngineError::MigratedJoinFlowMissing {
                                    instance_key,
                                    source_element_id: src,
                                    target_element_id: tgt.clone(),
                                    flow_source_element_id: flow.from.clone(),
                                    flow_ordinal: flow.ordinal,
                                });
                            }
                        }
                    }
                }

                // 5c. A split gateway paused mid-activation (a `start` listener
                //     chain is draining) carries its activation-time outgoing-flow
                //     selection as SOURCE-definition indices (`gateway_routes`,
                //     #1402), which the applier cannot remap — a sequence-flow
                //     index is a document-order position, not an id, and the
                //     mapping instructions name elements, not flows. Migration
                //     swaps the definition those indices are read against, so a
                //     reordered, removed, or rewired target flow would complete
                //     the migrated gateway onto the wrong branch (or panic
                //     `take_flow` on an index the target no longer has). Require
                //     the target gateway's outgoing list to carry the SAME flows
                //     in the SAME order — each target flow's condition, default
                //     flag, and (mapped) target equal to the source's — so every
                //     carried index resolves identically. This is the flow-level
                //     analogue of the `MigratedJoinFlowMissing` guard above; a
                //     migration that rewires a paused gateway's flows is rejected
                //     until flow-index remapping lands.
                let mut carried: Vec<(String, Vec<usize>)> = instance
                    .gateway_routes
                    .iter()
                    .filter(|(_, flows)| !flows.is_empty())
                    .filter_map(|(eik, flows)| {
                        instance
                            .active
                            .get(eik)
                            .map(|eid| (eid.clone(), flows.clone()))
                    })
                    .collect();
                carried.sort();
                for (src, carried_flows) in carried {
                    #[allow(
                        clippy::expect_used,
                        reason = "a carried route's gateway is active, so step 5 guarantees it is mapped"
                    )]
                    let tgt = mapped.get(&src).expect(
                        "a carried route's gateway is active, so step 5 guarantees it is mapped",
                    );
                    let source_flows = source_def
                        .definition
                        .element(&src)
                        .map(|e| e.outgoing.clone())
                        .unwrap_or_default();
                    let target_flows = target
                        .definition
                        .element(tgt)
                        .map(|e| e.outgoing.clone())
                        .unwrap_or_default();
                    // The source flow's target migrates by the element mapping;
                    // an unmapped flow target keeps its id (the applier's
                    // `remap_id` does the same).
                    let remap_target =
                        |to: &str| mapped.get(to).cloned().unwrap_or_else(|| to.to_string());
                    let same_flow = |sf: &SequenceFlow, tf: &SequenceFlow| {
                        remap_target(&sf.to) == tf.to
                            && sf.is_default == tf.is_default
                            && sf.condition.as_ref().map(|c| &c.expression)
                                == tf.condition.as_ref().map(|c| &c.expression)
                    };
                    let flows_preserved = source_flows.len() == target_flows.len()
                        && source_flows
                            .iter()
                            .zip(target_flows.iter())
                            .all(|(sf, tf)| same_flow(sf, tf));
                    if !flows_preserved {
                        // Name the lowest-declared carried flow with no equal
                        // flow at its index on the target: independent of the
                        // order the route was journaled in (execution order,
                        // #1244).
                        let missing = |i: &usize| {
                            !source_flows
                                .get(*i)
                                .zip(target_flows.get(*i))
                                .is_some_and(|(sf, tf)| same_flow(sf, tf))
                        };
                        let flow_index = carried_flows
                            .iter()
                            .copied()
                            .filter(missing)
                            .min()
                            .unwrap_or(carried_flows[0]);
                        return Err(EngineError::MigratedGatewayRouteMissing {
                            instance_key,
                            source_element_id: src.clone(),
                            target_element_id: tgt.clone(),
                            flow_index,
                        });
                    }
                }

                // 5b. An interrupting timer boundary deferred behind a resting
                //     user task's `canceling` listeners (#3464) resumes by id
                //     on the target definition once the last chain drains: its
                //     mapped boundary must still be an interrupting timer boundary
                //     attached to the interrupted element's mapped target, or
                //     the resumption would take a flow the target lacks.
                for deferral in self
                    .state
                    .user_tasks
                    .values()
                    .filter(|t| t.instance_key == instance_key)
                    .filter_map(|t| t.pending.as_ref()?.interrupting_boundary.as_ref())
                {
                    let target_element = mapped
                        .get(&deferral.element_id)
                        .unwrap_or(&deferral.element_id);
                    let target_boundary = mapped
                        .get(&deferral.boundary_element_id)
                        .unwrap_or(&deferral.boundary_element_id);
                    let attached = target.definition.element(target_boundary).is_some_and(|e| {
                        e.kind.attached_to() == Some(target_element.as_str())
                            && matches!(
                                e.kind,
                                ElementKind::TimerBoundaryEvent {
                                    interrupting: true,
                                    ..
                                }
                            )
                    });
                    if !attached {
                        return Err(EngineError::MigrationCatchEventDetached {
                            instance_key,
                            element_id: deferral.element_id.clone(),
                            target_element_id: target_element.clone(),
                            catch_event_id: deferral.boundary_element_id.clone(),
                            target_catch_event_id: target_boundary.clone(),
                        });
                    }
                }

                // 6. All preconditions hold: emit the migration fact. The applier
                //    rewrites the instance's process id and re-points every active
                //    element instance and its attached runtime.
                //    Subscriptions whose trigger changed (or whose catch event is
                //    unmapped) are disarmed first, under their source ids; new
                //    ones are armed after, under the target ids.
                let source_definition = source_def.definition.clone();
                let target_definition = target.definition.clone();
                let plan = self.plan_migration(
                    instance_key,
                    &source_definition,
                    &target_definition,
                    &mapped,
                )?;
                // The persisted race membership (#1676) needs NO re-keying: the
                // `races` value is an opaque per-activation identity the legacy
                // withdrawal only compares for EQUALITY. The withdrawn members'
                // entries are dropped by their `ElementCompleted` reducers.
                let withdrawals: Vec<Event> = withdrawn
                    .into_iter()
                    .flat_map(|(eik, eid)| self.withdraw_catch_instance(instance_key, eik, eid))
                    .collect();
                for event in withdrawals.into_iter().chain(plan.before) {
                    self.emit(&mut log, event);
                }
                self.emit(
                    &mut log,
                    Event::ProcessInstanceMigrated {
                        instance_key,
                        target_process_id,
                        target_process_definition_key,
                        element_mappings: mapping_instructions,
                        migrated_flow_scopes: plan.migrated_flow_scopes,
                        subscriptions: plan.subscriptions,
                        child_instances: plan.child_instances,
                        join_scoped: true,
                        compensation_subscriptions,
                        compensation_migrated: true,
                    },
                );
                // Refresh each ad-hoc container's advertised tool catalog
                // (`adHocSubProcessElements`) from the TARGET definition
                // (#1630 review): the tools may have been renamed, and the
                // next agent turn reads this engine-owned variable. Emitted as
                // a scoped variable update (not mutated in the applier) so
                // read-model projections observe the refreshed value too.
                let mut catalog_refresh: Vec<(Key, Value)> = self
                    .state
                    .instances
                    .get(&instance_key)
                    .map(|inst| {
                        inst.adhoc_instances
                            .iter()
                            .filter_map(|(container_key, adhoc)| {
                                target_definition
                                    .adhoc
                                    .iter()
                                    .find(|a| a.container_id == adhoc.element_id)
                                    .map(|spec| {
                                        (
                                            *container_key,
                                            Value::List(Self::advertised_adhoc_catalog(spec)),
                                        )
                                    })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                catalog_refresh.sort_by_key(|(k, _)| *k);
                for (scope_key, catalog) in catalog_refresh {
                    self.emit(
                        &mut log,
                        Event::ScopedVariablesUpdated {
                            instance_key,
                            scope_key,
                            variables: BTreeMap::from([(
                                "adHocSubProcessElements".to_string(),
                                catalog,
                            )]),
                        },
                    );
                }
                for event in plan.after {
                    self.emit(&mut log, event);
                }
            }

            Command::ModifyInstance {
                instance_key,
                activate_instructions,
                terminate_instructions,
                terminate_element_ids,
                move_instructions,
            } => {
                // Only an active instance can be modified (Zeebe parity): an
                // unknown or finished instance is not found (404); a live but
                // suspended one is in the wrong state (409).
                match self.state.instances.get(&instance_key) {
                    Some(instance) if instance.state == ProcessInstanceState::Active => {}
                    Some(instance) if instance.state == ProcessInstanceState::Suspended => {
                        return Err(EngineError::InstanceNotActive {
                            instance_key,
                            process_id: instance.process_id.clone(),
                            state: instance.state.as_str(),
                        })
                    }
                    _ => return Err(EngineError::InstanceNotFound { instance_key }),
                }

                // Move instructions (Camunda 8.9, #1552) desugar into the
                // activate/terminate pairs they abbreviate — one terminate of
                // each moved source element instance plus one activation of the
                // target per moved instance — so the existing all-or-nothing
                // validation/apply covers them unchanged (Zeebe
                // `ProcessInstanceModificationModifyProcessor` builds the same
                // final instruction lists).
                let mut activate_instructions = activate_instructions;
                let mut terminate_instructions = terminate_instructions;
                self.desugar_move_instructions(
                    instance_key,
                    &move_instructions,
                    &mut activate_instructions,
                    &mut terminate_instructions,
                )?;

                // Validate everything up front so the command is all-or-nothing,
                // then apply (see `modify.rs`).
                let plan = self.plan_modification(
                    instance_key,
                    &activate_instructions,
                    &terminate_instructions,
                    &terminate_element_ids,
                )?;
                self.apply_modification(&mut log, &mut queue, instance_key, plan);
            }

            Command::DispatchStartInstance {
                process_id,
                start_element_id,
                variables,
                tags,
                business_id,
                message_start,
                delivery_key,
                source_definition_key,
                ack_protocol,
            } => {
                // At-least-once ⇒ exactly-once (#1497): a re-delivered dispatch
                // is acknowledged WITHOUT minting a second process instance.
                // The decision is the pure `start_dispatch::receive_gate`
                // kernel (#2452): a duplicate is re-acknowledged (#2404) only
                // past the `start-dispatch-ack-v1` latch, so before it the
                // previous release's (silent) dedup runs unchanged; an
                // `ack_protocol` dispatch reaching a partition that cannot pin
                // its dedup entry is rejected retryably, recording nothing,
                // so the sender's re-drive delivers it once the protocol
                // activates here. The not-yet-latched check records no latch:
                // a later validation error discards this command's events, so
                // a latch applied here would stay set live with no journaled
                // activation (r4792555115). `receipt_plan` below records it.
                // A late copy below the sender's low watermark (#2501) is a
                // duplicate too, even once its ledger entry is evicted
                // (`start_dispatch_dedup::dispatch_gate`).
                let already_recorded = start_dispatch_dedup::dispatch_gate(
                    delivery_key,
                    ack_protocol,
                    self.state.routed_deliveries.contains(delivery_key),
                    self.state
                        .start_dispatch_watermarks
                        .get(&crate::partition_of(delivery_key))
                        .copied()
                        .unwrap_or(0),
                ) == start_dispatch_dedup::DispatchGate::Duplicate;
                match start_dispatch::receive_gate(
                    delivery_key != 0,
                    already_recorded,
                    ack_protocol,
                    self.start_dispatch_ack_envelope,
                    self.state.start_dispatch_ack_latched,
                ) {
                    start_dispatch::ReceiveGate::Duplicate {
                        record_activation,
                        reack,
                    } => {
                        self.record_start_dispatch_latch(&mut log, record_activation);
                        if reack {
                            self.emit(
                                &mut log,
                                Event::StartInstanceDispatchDelivered {
                                    delivery_key,
                                    partition: self.partition_id,
                                },
                            );
                        }
                        return Ok((log, queue));
                    }
                    start_dispatch::ReceiveGate::RejectAckPending => {
                        return Err(EngineError::StartDispatchAckPending { delivery_key });
                    }
                    start_dispatch::ReceiveGate::Proceed => {}
                }
                // Disk-pressure start shedding (#2277): the sender already
                // admitted this start, so it is refused retryably (nothing
                // recorded) and re-driven until this partition has room. A
                // duplicate above is still answered, so shedding never
                // re-opens an exactly-once delivery. Only a dispatch the
                // sender retains as pending (keyed AND ack-protocol, the same
                // `retains_pending` predicate the sender's apply uses) has a
                // durable re-drive; any other (unkeyed, or keyed but legacy
                // non-ack) dispatch would be lost on a sender restart, so the
                // kernel admits it rather than lose it (r4835722751).
                let trigger = if !start_dispatch::retains_pending(delivery_key != 0, ack_protocol) {
                    start_admission::StartTrigger::DispatchedUnkeyed
                } else {
                    start_admission::StartTrigger::Dispatched
                };
                if start_admission::decide(self.start_admission_shed, trigger)
                    == start_admission::StartDecision::RejectRetryable
                {
                    return Err(EngineError::StartAdmissionShed { delivery_key });
                }
                check_business_id(business_id.as_deref())?;
                // Recheck suspension at the RECEIVING creation boundary (#2177):
                // the sender checked when it dispatched, but a suspension
                // applied here before delivery must still win. The resolution
                // mirrors `start_instance`: the pinned message-start key, else
                // the latest deployed version. A suspended target mints no
                // instance, yet the delivery is still recorded below so a
                // re-delivery stays deduplicated.
                let pinned = message_start
                    .as_ref()
                    .map_or(0, |m| m.process_definition_key);
                // A pinned start resolves ONLY its pinned version: falling
                // back to the latest would run a different (older) version
                // when the pinned one has not reached this partition yet, and
                // record the delivery so the correct re-delivery is lost.
                let target = if pinned != 0 {
                    // `process_by_key` keeps exact-key resolution and the
                    // legacy-snapshot fallback (empty `process_versions`).
                    self.state.process_by_key(pinned)
                } else {
                    self.state.processes.get(&process_id)
                }
                .map(|d| d.key);
                let target_key = target.unwrap_or(pinned);
                // Recheck deletion at the same boundary (#1954): a start
                // pinned to a version deleted after it was dispatched must
                // not fall back to the latest surviving version, and a start
                // whose process has no surviving definition mints nothing.
                // Both are suppressed exactly like a suspended target (lock
                // released, delivery still recorded).
                // The originating definition is checked independently of
                // the message-start metadata, so a timer start (which pins
                // nothing) of a since-deleted version is suppressed too.
                let deleted = |k: Key| k != 0 && self.state.deleted_resources.contains_key(&k);
                // A dispatch that pins no key (a pre-#1954 record decodes
                // `source_definition_key = 0`; a plain/timer start pins no
                // message-start key) cannot be matched to a tombstone by key,
                // so a deleted version of this process id also proves the
                // start final: otherwise it would be rejected retryably
                // forever once every version is deleted. Restricted to
                // key-less dispatches with NO surviving target: a keyed
                // dispatch is judged by its own tombstones, and a surviving
                // (or redeployed) version still runs (r4781698695).
                // Only gathered when the kernel can use it (key-less, no
                // surviving target): the archive scan is linear.
                let id_tombstoned = pinned == 0
                    && source_definition_key == 0
                    && target.is_none()
                    && self
                        .state
                        .deleted_resource_archive
                        .processes
                        .values()
                        .any(|d| d.definition.id == process_id);
                let step = resource_deletion::dispatched_start_step(
                    resource_deletion::DispatchedStartInputs {
                        target_present: target.is_some(),
                        pinned_tombstoned: deleted(pinned),
                        source_tombstoned: deleted(source_definition_key),
                        keyless: pinned == 0 && source_definition_key == 0,
                        id_tombstoned,
                        target_suspended: self
                            .state
                            .suspended_process_definitions
                            .contains(&target_key),
                        target_fenced: self.state.creation_blocked_by_deletion(&target_key),
                    },
                );
                // A start held back by an in-flight deletion (#2279): reject
                // retryably, like a not-yet-installed target, so the delivery
                // is NOT recorded and the sender re-delivers once the deletion
                // has resolved (suppressed when it completed, started when it
                // was rejected).
                if step == resource_deletion::DispatchedStartStep::DeletionInProgress {
                    return Err(EngineError::ResourceDeletionInProgress {
                        resource_key: target_key,
                    });
                }
                // A definition this partition has never installed (no
                // surviving version, no deletion tombstone) is not final: the
                // deployment may simply not have reached this partition yet.
                // Reject retryably so the delivery is NOT recorded and the
                // sender re-delivers, rather than losing the start (#1954).
                if step == resource_deletion::DispatchedStartStep::NotYetInstalled {
                    return Err(EngineError::DefinitionNotYetInstalled { process_id });
                }
                // Routed from the deploy partition's StartInstanceDispatched: mint
                // the start-triggered instance here, in this partition's namespace,
                // so start-triggered load spreads across the cluster.
                if step == resource_deletion::DispatchedStartStep::Suppress {
                    // The suppressed start mints no holder, so release the
                    // message-start lock it carries (r4749974872); otherwise
                    // the key stays locked forever.
                    if let Some(m) = message_start.as_ref() {
                        if let Some(lock_partition) = m.lock_partition {
                            self.release_message_start_lock(
                                &mut log,
                                lock_partition,
                                process_id.clone(),
                                m.correlation_key.clone(),
                                m.message_key,
                                0,
                            );
                        }
                    }
                } else {
                    self.start_message_or_plain_instance(
                        &mut log,
                        &mut queue,
                        process_id,
                        start_element_id,
                        variables,
                        tags,
                        business_id,
                        message_start,
                    );
                }
                // The acknowledgement protocol (#2404) runs only past the
                // replicated `start-dispatch-ack-v1` latch, so a mixed-version
                // cluster journals the previous release's events for the same
                // command (`start_dispatch::receipt_plan`, #2452).
                let plan = start_dispatch::receipt_plan(
                    delivery_key != 0,
                    self.start_dispatch_ack_envelope,
                    self.state.start_dispatch_ack_latched,
                );
                self.record_start_dispatch_latch(&mut log, plan.record_activation);
                if plan.record_delivery {
                    self.emit(
                        &mut log,
                        Event::RoutedDeliveryRecorded {
                            delivery_key,
                            recipient_partition: self.partition_id,
                            subscription_key: None,
                            close_tombstone: false,
                            // Pinned until the sender acknowledges the
                            // receipt: it re-drives the dispatch until then,
                            // so the dedup entry must outlive the cap (#2404).
                            awaiting_ack: plan.awaiting_ack,
                        },
                    );
                }
                if plan.emit_receipt {
                    // Tell the sender to stop re-driving it (#2404).
                    self.emit(
                        &mut log,
                        Event::StartInstanceDispatchDelivered {
                            delivery_key,
                            partition: self.partition_id,
                        },
                    );
                }
            }

            Command::AcknowledgeStartInstanceDispatch {
                delivery_key,
                partition,
            } => {
                // Every receipt is answered, pending or not: the target
                // re-drives its receipt until the answer settles its pinned
                // dedup entry, so a lost answer must be re-sent. The apply
                // drops the dispatch from the pending set (a no-op once
                // already acknowledged). A key not minted here is foreign
                // and ignored.
                if start_dispatch::answers_receipt(
                    delivery_key != 0,
                    crate::partition_of(delivery_key) == self.partition_id,
                ) {
                    // The watermark the target may reject late copies below
                    // (#2501), as of this acknowledgement. The keys are
                    // ordered and the kernel excludes only the acknowledged
                    // key, so the two smallest suffice: this bounds the work
                    // per receipt instead of scanning the whole pending set.
                    let pending: Vec<Key> = self
                        .state
                        .pending_start_dispatches
                        .keys()
                        .take(2)
                        .copied()
                        .collect();
                    let low_watermark = start_dispatch_dedup::low_watermark(
                        &pending,
                        delivery_key,
                        self.peek_next_key(),
                    );
                    self.emit(
                        &mut log,
                        Event::StartInstanceDispatchAcknowledged {
                            delivery_key,
                            partition,
                            low_watermark,
                        },
                    );
                }
            }

            Command::SettleStartInstanceDispatch {
                delivery_key,
                low_watermark,
            } => {
                // Only a still-pinned entry is settled, and only when the
                // settlement unpins it or raises the sender's watermark
                // (#2501): a duplicate settlement is a no-op.
                let watermark = self
                    .state
                    .start_dispatch_watermarks
                    .get(&crate::partition_of(delivery_key))
                    .copied()
                    .unwrap_or(0);
                if start_dispatch_dedup::settlement_changes(
                    start_dispatch::settles(
                        self.state.routed_deliveries.is_awaiting_ack(delivery_key),
                    ),
                    delivery_key,
                    low_watermark,
                    watermark,
                ) {
                    self.emit(
                        &mut log,
                        Event::StartInstanceDispatchSettled {
                            delivery_key,
                            partition: self.partition_id,
                            low_watermark,
                        },
                    );
                }
            }

            Command::ReleaseMessageStartLock {
                process_id,
                correlation_key,
                message_key,
                instance_key,
            } => {
                // Routed from the instance partition (#2137). Idempotent: only
                // the holder's release frees the lock.
                let held_by_it = self
                    .state
                    .message_start_locks
                    .get(&process_id)
                    .and_then(|m| m.get(&correlation_key))
                    == Some(&message_key);
                if held_by_it {
                    self.emit(
                        &mut log,
                        Event::MessageStartLockReleased {
                            partition: self.partition_id,
                            process_id: process_id.clone(),
                            correlation_key: correlation_key.clone(),
                            message_key,
                            instance_key,
                        },
                    );
                    self.start_next_deferred_message_start(
                        &mut log,
                        &mut queue,
                        process_id,
                        correlation_key,
                    );
                }
            }

            Command::ActivateAdHocActivities {
                ad_hoc_instance_key,
                activate_elements,
                cancel_remaining,
            } => {
                // External (non-agent-job) ad-hoc activation (#614 gap 3, Zeebe
                // `AdHocSubProcessInstructionActivateProcessor`). Resolve the
                // owning process instance + the container's element id from the
                // element-instance key the caller supplied
                // (`adHocSubProcessInstanceKey`); an unknown/inactive key is
                // rejected NOT_FOUND.
                //
                // An empty activation with no cancel is a no-op the caller never
                // means: it would let `enqueue_adhoc_turn` implicitly complete a
                // parked container (it completes when `already_active + requested
                // == 0`), so an external client could accidentally finish an
                // instance by POSTing `{ "elements": [] }`. Only the agent-job
                // completion seam (#614 gap 4) may end a turn by activating
                // nothing; the external command rejects it as INVALID_ARGUMENT
                // (Zeebe parity). Completion via this command is only expressible
                // through `cancelRemainingInstances`.
                if activate_elements.is_empty() && !cancel_remaining {
                    return Err(EngineError::AdHocNoActivationTargets {
                        ad_hoc_instance_key,
                    });
                }
                let container_key = ad_hoc_instance_key;
                let (instance_key, element_id) = self
                    .state
                    .instances
                    .iter()
                    .find_map(|(ik, inst)| {
                        inst.adhoc_instances
                            .get(&container_key)
                            .map(|a| (*ik, a.element_id.clone()))
                    })
                    .ok_or(EngineError::AdHocSubProcessNotFound {
                        ad_hoc_instance_key,
                    })?;
                let def = self.adhoc_def_of(instance_key, &element_id).ok_or(
                    EngineError::AdHocSubProcessNotFound {
                        ad_hoc_instance_key,
                    },
                )?;
                // An interrupted container only closes (#4717): it takes no more
                // tools until then, but can still be cancelled.
                if !cancel_remaining && self.adhoc_is_interrupted(instance_key, container_key) {
                    return Err(EngineError::AdHocSubProcessNotFound {
                        ad_hoc_instance_key,
                    });
                }
                // Same target validation as the agent-job path (unknown id →
                // NOT_FOUND, atomic), then drive the same activation turn.
                Self::validate_adhoc_activation_targets(&def, instance_key, &activate_elements)?;
                self.enqueue_adhoc_turn(
                    &mut queue,
                    instance_key,
                    container_key,
                    activate_elements,
                    cancel_remaining,
                );
            }
            // AgentInstance lifecycle commands (slice S3). Each processor
            // validates against the stable/8.10 rules, applies any history batch
            // via the attributed pending-history behavior,
            // and emits the CREATED/UPDATED/COMPLETED record event. Validation
            // failures return an `EngineError` and apply nothing.
            Command::CreateAgentInstance {
                element_instance_key,
                job_key,
                job_lease,
                definition,
                limits,
                history,
            } => {
                self.process_create_agent_instance(
                    &mut log,
                    element_instance_key,
                    job_key,
                    job_lease,
                    definition,
                    limits,
                    history,
                )?;
            }
            Command::UpdateAgentInstance {
                agent_instance_key,
                element_instance_key,
                element_id,
                process_instance_key,
                job_key,
                job_lease,
                status,
                metrics,
                tools,
                history,
            } => {
                self.process_update_agent_instance(
                    &mut log,
                    agent_instance_key,
                    element_instance_key,
                    element_id,
                    process_instance_key,
                    job_key,
                    job_lease,
                    status,
                    metrics,
                    tools,
                    history,
                )?;
            }
            Command::CompleteAgentInstance { agent_instance_key } => {
                self.process_complete_agent_instance(&mut log, agent_instance_key)?;
            }

            Command::QuarantineOffheapOrphan {
                instance_key,
                stamp: None,
            } => {
                self.process_quarantine_offheap_orphan(&mut log, instance_key);
            }
            Command::QuarantineOffheapOrphan {
                instance_key,
                stamp: Some(stamp),
            } => {
                // Replicated form (#1447): no residency branch — that reads
                // replica-local state. The leader decided the incident metadata. The idempotency
                // guard, however, reads ONLY replicated state (the dedup
                // tombstone every replica applies identically), so it is safe
                // here and required: two committed stamped proposals for the same
                // outstanding loss (a promoted member re-proposing its parked
                // report before an inherited quarantine entry applies) must not
                // mint a second incident (#1574 review).
                //
                // A duplicate (the guard already holds this loss episode) is a
                // complete no-op.
                //
                // The guard reads ONLY the replicated tombstone, never the hot
                // incident map: the latter is residency-dependent (a cold-tiered
                // replica has drained it), so it would split replicas.
                //
                // Terminal gate (#1574 review, cancellation race): a report
                // queued before a cancel/complete can commit after it and must
                // not raise an incident on the finished instance. Decided from
                // REPLICATED state only, so every replica agrees. The decision
                // uses the TARGET's own replicated lifecycle validity, never the
                // global epoch distance (review 5899722557): the global
                // `terminal_epoch` counts EVERY terminal transition, so an
                // unrelated instance completing between the stamp and the
                // commitment would otherwise be misread as the target's
                // termination and wrongly suppress a LIVE orphan report.
                //
                // The terminal gate must be REPLICA-UNIFORM: every replica
                // applies the same committed command, so the decision must be a
                // pure function of replicated state, never of replica-local
                // residency. The rule is target-specific (review 5899722557):
                // no-op iff the TARGET is provably terminal — its own
                // replicated `terminated_epoch` is set (a resident terminal
                // instance), or its key is in the replicated terminal ring, or
                // the leader recovered its terminal epoch into the stamp. The
                // global epoch DISTANCE is deliberately NOT used: it counts
                // EVERY terminal transition, so an unrelated instance completing
                // between the stamp and the commitment would be misread as the
                // target's termination and wrongly suppress a LIVE orphan
                // report (the review's finding). A live orphan (no terminal
                // record anywhere) always raises, identically on every replica.
                //
                // The resident record's `terminated_epoch` is deliberately NOT
                // consulted: whether a terminal instance is still resident is
                // replica-local (eviction), so once the ring wraps past a
                // stamp-before-cancel target it would split replicas (one
                // no-ops, one raises and mints a key). Only replicated inputs —
                // the stamp and the ring — decide; past the ring's reach every
                // replica uniformly fails open (raises).
                let target_terminated = stamp.target_terminated_epoch > 0
                    || self.state.recently_terminated.contains(&instance_key);
                if target_terminated {
                    return Ok((log, queue));
                }
                // Episode gate (#1587). The stamp carries the replicated
                // loss-episode id the leader resolved at stamp time. Decide
                // from the replicated tombstone alone (never the residency-
                // dependent hot incident map), so every replica agrees:
                //
                // - A live tombstone for this instance means the episode is
                //   still open: a duplicate of it is a no-op. (A stamp whose
                //   episode DIFFERS from the live tombstone's cannot be
                //   produced by the leader — `orphan_incident_stamp` returns
                //   `None` while a tombstone is live — so any such frame is a
                //   legacy/episode-0 frame, handled below.)
                // - NO live tombstone + a NONZERO episode means this proposal's
                //   episode already ran its course: its incident was resolved
                //   and the tombstone lifted, so this is a DELAYED DUPLICATE of
                //   a resolved episode. It must be a deterministic no-op — it
                //   must NOT raise a fresh incident (today's tombstone-less
                //   behaviour re-reported it as a new episode). A genuinely new
                //   loss after resolution stamps a FRESH, distinct episode id
                //   (the leader mints it from its advanced allocator), so it
                //   still applies and is reported.
                //
                // `episode == 0` is a legacy (pre-#1587) stamp: keep the
                // episode-blind #1574 dedup (tombstone-presence only).
                //
                // STALE-STAMP SUPERSERVE (#1587 review): the gate compares the
                // episode against the allocator's CURRENT position, which
                // unrelated key-minting work can advance between the leader
                // stamping the report and the proposal committing. A mismatch
                // then means one of two things the gate cannot tell apart from
                // replicated state alone: a delayed duplicate of a RESOLVED
                // episode (the common case — no-op), or a FRESH report whose
                // stamp went stale in flight (its loss is still outstanding
                // and must still be reported). So a mismatch never silently
                // clears the pending report: it emits
                // [`Event::OrphanStampSuperseded`] — journaled, so the decision
                // is replica-deterministic. The leader's journal observes that
                // event, keeps the report in its backlog, and re-drains it
                // through the gated backlog drain (leader-only, one in-flight
                // proposal per key), which re-stamps it at the allocator's
                // now-current position and re-proposes it. A delayed
                // duplicate's report is already settled out of the backlog, so
                // it is not re-proposed; a genuinely fresh report is never
                // silently cleared.
                let tombstone = self.state.variables_lost_quarantined.get(&instance_key);
                match (tombstone, stamp.episode) {
                    // An open episode: dedup any repeat of it.
                    (Some(_), _) => return Ok((log, queue)),
                    // A delayed duplicate of a resolved episode OR a fresh
                    // report whose stamp went stale in flight: supersede it —
                    // journal the decision so the leader's journal re-stamps
                    // the still-pending report. Equality — the episode IS the next key — means a
                    // FRESH proposal at the allocator's current position:
                    // apply it.
                    (None, episode) if episode > 0 => {
                        if episode != self.peek_next_key() {
                            self.emit(
                                &mut log,
                                Event::OrphanStampSuperseded {
                                    instance_key,
                                    episode,
                                    // #1608: the tier the pending report was
                                    // detected against, so recovery and
                                    // snapshot-adoption can rebuild the
                                    // in-memory backlog from this journaled
                                    // supersede alone.
                                    kind: Some(stamp.kind),
                                },
                            );
                            return Ok((log, queue));
                        }
                    }
                    // Legacy episode-blind stamp with no live tombstone: apply.
                    (None, _) => {}
                }
                let incident_key = self.emit_variables_lost(
                    &mut log,
                    instance_key,
                    stamp.element_id,
                    stamp.reason,
                );
                // Record the replicated dedup tombstone (with its episode id,
                // #1587). Deliberately NO variable install and no off-heap row
                // cleanup (#1574): the command must be replica-deterministic,
                // and a leader-snapshotted payload is not (it can roll back an
                // intervening SetVariables).
                self.emit(
                    &mut log,
                    Event::VariablesLostQuarantined {
                        instance_key,
                        incident_key,
                        episode: stamp.episode,
                    },
                );
            }
            Command::QuarantineColdOrphan { instance_key } => {
                self.process_quarantine_cold_orphan(&mut log, instance_key);
            }
            Command::RecoverStrandedCompletions {
                instance_keys,
                call_releases,
            } => {
                self.process_recover_stranded_completions(
                    &mut log,
                    &mut queue,
                    &instance_keys,
                    &call_releases,
                );
            }
            Command::SetLenientCompletion { lenient } => {
                // One-way (#1661): lenience can only be enabled. A `false`
                // command is a no-op, so no replica can ever clear the flag and
                // strand a leader-local activation it never saw.
                if lenient {
                    self.emit(&mut log, Event::LenientCompletionSet { lenient });
                }
            }
            Command::SetExportingPhase { phase, revision } => {
                // Idempotent (#3276): a repeat of the current phase is a no-op.
                // A stale revision is ignored (#3427).
                if exporting_phase::applies(
                    self.state.exporting_phase,
                    self.state.exporting_revision,
                    phase,
                    revision,
                ) {
                    self.emit(&mut log, Event::ExportingPhaseSet { phase, revision });
                }
            }
            Command::ActivateDeploymentInstallStaging {} => {
                // One-way (#2387): the latch is recorded once; a repeat is a
                // no-op, so a re-proposal after a lost ack is harmless.
                if !self.state.staged_deployment_install_ever_used {
                    let partition = self.partition_id;
                    self.emit(
                        &mut log,
                        Event::DeploymentInstallStagingActivated { partition },
                    );
                }
            }
        }

        Ok((log, queue))
    }

    /// Drains the work queue, applying events and enqueuing follow-up steps until
    /// the instance is quiescent. This is the production run-to-completion (RTC)
    /// path: a thin wrapper over [`Engine::run_with`] with a driver that never
    /// pauses. The debugger uses the same `run_with` with a pausing driver, so
    /// the step semantics (`process_step`) are shared, never forked.
    pub(super) fn run(&mut self, log: &mut Vec<Event>, queue: VecDeque<Step>) {
        let paused = self.run_with(log, queue, 0, &mut RunToCompletion);
        debug_assert!(
            paused.is_none(),
            "RunToCompletion must always drain to quiescence"
        );
    }

    /// The engine's single fixpoint loop, parameterised by a [`StepDriver`] that
    /// is consulted after every processed [`Step`]. When the driver returns
    /// [`Drive::Pause`] the loop returns the captured mid-drain state ([`Paused`])
    /// so a debugger can resume exactly where it left off; when it drains to
    /// quiescence it returns `None`.
    ///
    /// Production code (`run`) passes [`RunToCompletion`], which always continues.
    /// Because this function is generic over the driver, that call site
    /// monomorphizes and the `#[inline]` `Continue` collapses away, so the RTC
    /// instantiation optimizes back down to the old drain loop — same codegen, no
    /// vtable, no per-step overhead. Pausing is strictly additive and only
    /// reachable through the debug entrypoints (which pass their own concrete
    /// drivers) — the RTC contract for real workers is unchanged.
    pub(super) fn run_with<D: StepDriver>(
        &mut self,
        log: &mut Vec<Event>,
        queue: VecDeque<Step>,
        cursor: usize,
        driver: &mut D,
    ) -> Option<Paused> {
        // Every FEEL evaluation while draining sees the command's replicated
        // environment (#1642); the advanced RNG state is carried back so a
        // paused debug session resumes the same stream.
        let mut env = self.feel_env;
        let result =
            crate::feel::with_env(&mut env, || self.run_with_inner(log, queue, cursor, driver));
        self.feel_env = env;
        result
    }

    pub(super) fn run_with_inner<D: StepDriver>(
        &mut self,
        log: &mut Vec<Event>,
        mut queue: VecDeque<Step>,
        mut cursor: usize,
        driver: &mut D,
    ) -> Option<Paused> {
        // How much of `log` was searched for ended ad-hoc paths (#4798).
        let mut sealed_to = cursor;
        loop {
            while let Some(step) = queue.pop_front() {
                // A seeded join interleaves state-dependent writes with its
                // guarded activation, so it emits directly into the log.
                if let Step::ActivateSeededJoin {
                    instance_key,
                    element_id,
                    scope,
                    locals,
                } = step
                {
                    let emitted_from = log.len();
                    self.activate_seeded_join(
                        log,
                        &mut queue,
                        instance_key,
                        element_id,
                        scope,
                        locals,
                    );
                    if let Drive::Pause = driver.after_step(&log[emitted_from..]) {
                        return Some(Paused { queue, cursor });
                    }
                    continue;
                }
                if let Step::TriggerEventSubProcess {
                    instance_key,
                    scope,
                    ref esp_element_id,
                } = step
                {
                    let emitted_from = log.len();
                    if !self.step_targets_dead_scope(&step) {
                        let esp_element_id = esp_element_id.clone();
                        self.trigger_event_subprocess(
                            log,
                            &mut queue,
                            instance_key,
                            scope,
                            esp_element_id,
                            true,
                        );
                    }
                    if let Drive::Pause = driver.after_step(&log[emitted_from..]) {
                        return Some(Paused { queue, cursor });
                    }
                    continue;
                }
                if let Step::InterruptViaBoundary {
                    instance_key,
                    element_instance_key,
                    ref element_id,
                    ref boundary_element_id,
                } = step
                {
                    let emitted_from = log.len();
                    if !self.step_targets_dead_scope(&step) {
                        let element_id = element_id.clone();
                        let boundary_element_id = boundary_element_id.clone();
                        self.take_interrupting_boundary(
                            log,
                            &mut queue,
                            instance_key,
                            element_instance_key,
                            &element_id,
                            boundary_element_id,
                        );
                    }
                    if let Drive::Pause = driver.after_step(&log[emitted_from..]) {
                        return Some(Paused { queue, cursor });
                    }
                    continue;
                }
                let emitted_from = log.len();
                self.seal_adhoc_paths_before(log, &queue, &step);
                let (events, followups) = self.process_step(step, &queue);
                for event in events {
                    self.emit(log, event);
                }
                // Zeebe's command semantics: a follow-up *command* goes to the
                // back of the log, but a gateway completes *inside* its
                // activation's batch, so its completion runs next (#1244).
                let mut inline = Vec::new();
                for f in followups {
                    if self.completes_inline(&f) {
                        inline.push(f);
                    } else {
                        queue.push_back(f);
                    }
                }
                for f in inline.into_iter().rev() {
                    queue.push_front(f);
                }
                self.seal_ended_adhoc_paths(log, &queue, &mut sealed_to);
                // Consult the driver with exactly the events this step emitted.
                if let Drive::Pause = driver.after_step(&log[emitted_from..]) {
                    return Some(Paused { queue, cursor });
                }
            }
            // The queue is drained. Any embedded sub-process whose inner scope has
            // emptied completes now and routes along its outgoing flow; that may
            // enqueue more work (and, in turn, drain an enclosing sub-process), so
            // loop until nothing more completes.
            let drain_from = log.len();
            // A sweep pass that completed a scope while enqueueing no follow-up
            // (a drained event sub-process has no outgoing flow, #1555) may have
            // drained the ENCLOSING scope — but its output mappings may also
            // satisfy a conditional trigger armed on that enclosing scope. The
            // re-sweep must therefore go through the conditional re-evaluation
            // below first (never recurse inside the sweep: that would complete
            // the freshly-drained host and disarm the trigger before it can
            // fire, r4557686184). Carried across the re-evaluation, which does
            // not clear it: a fire enqueues work, and the sweep re-runs once
            // that work drains.
            let mut needs_resweep = false;
            // Re-evaluate any conditional-event subscriptions whose condition may
            // now hold: those opened, or whose referenced variables changed, since
            // the last pass. A satisfied condition fires (advancing a catch token,
            // interrupting an activity, or spawning a non-interrupting token),
            // which enqueues more work — so this runs inside the same fixpoint loop.
            //
            // It runs BEFORE the drained-scope sweep: a scope whose inner flow
            // has already drained is still live here, so a trigger it owns (a
            // conditional event sub-process armed with the scope, #1555) gets its
            // initial evaluation before the sweep completes the scope and
            // disarms it. A fire enqueues work, which the loop drains before the
            // sweep reconsiders the scope.
            cursor = self.reevaluate_conditionals(log, &mut queue, cursor);
            // A subscription opened during this drain may take a buffered
            // message (#1874). Like the conditional re-evaluation above, this
            // runs BEFORE the drained-scope / instance-completion sweeps: a
            // message event sub-process armed with a scope whose main flow has
            // already drained gets its buffered-correlation opportunity before
            // the sweep completes the scope and disarms it. A correlation
            // enqueues work; drain it (the sweeps re-run after).
            // A message-start lock released during this drain (#2137) starts
            // the next deferred message start for it.
            if queue.is_empty() && !self.pending_lock_releases.is_empty() {
                let released_from = log.len();
                if self.start_next_deferred_message_starts(log, &mut queue) {
                    if let Drive::Pause = driver.after_step(&log[released_from..]) {
                        return Some(Paused { queue, cursor });
                    }
                    continue;
                }
            }
            if queue.is_empty() {
                let buffered_from = log.len();
                self.correlate_buffered_messages(log, &mut queue);
                if log.len() > buffered_from {
                    if let Drive::Pause = driver.after_step(&log[drain_from..]) {
                        return Some(Paused { queue, cursor });
                    }
                    continue;
                }
            }
            let mut swept = false;
            if queue.is_empty() {
                let sweep_from = log.len();
                let followups = self.complete_drained_subprocesses(log);
                queue.extend(followups);
                self.seal_ended_adhoc_paths(log, &queue, &mut sealed_to);
                // The sweep's own events (a completed scope's output mappings)
                // may satisfy a conditional: loop to re-evaluate them.
                swept = log.len() > sweep_from;
                // A pass that completed something with no follow-up work left a
                // possibly-drained enclosing scope behind; re-sweep on the next
                // pass, after the conditional re-evaluation above.
                needs_resweep = swept && queue.is_empty();
            }
            // Consult the driver on the events the drain sweep itself emitted
            // (a sub-process's own `ElementCompleted`, a conditional/boundary
            // firing) — these do not pass through `process_step`, so without this a
            // breakpoint on such an event would be silently missed. Both sweeps are
            // idempotent (a completed sub-process leaves `instance.active`;
            // `reevaluate_conditionals` advances `cursor`), so a pause here resumes
            // safely: re-entering re-runs them to a no-op. `RunToCompletion` never
            // pauses, so the production path is unchanged.
            if log.len() > drain_from {
                if let Drive::Pause = driver.after_step(&log[drain_from..]) {
                    return Some(Paused { queue, cursor });
                }
            }
            if !queue.is_empty() || swept || needs_resweep {
                continue;
            }
            // Token quiescence. Complete any instance whose tokens have all
            // retired — the terminal tail shared with `apply_command_at`, folded
            // into the loop (rather than run post-return) so a
            // `ProcessCompleted` breakpoint can observe the completion through the
            // driver, exactly like every other event. Idempotent: a completed
            // instance is no longer `Active`, so a resume pass and
            // later pass finds nothing left to complete, and
            // the production (`RunToCompletion`) log is byte-identical — completion
            // is still emitted once, at the same quiescence point.
            let completed_from = log.len();
            let followups = self.complete_finished_instances(log);
            if log.len() > completed_from {
                if let Drive::Pause = driver.after_step(&log[completed_from..]) {
                    return Some(Paused { queue, cursor });
                }
            }
            // A completion may have released a parked call-activity token; run its
            // completion (and any cascade up the parent chain) before quiescing.
            if !followups.is_empty() {
                queue.extend(followups);
                continue;
            }
            // A completion may have released a message-start lock (#2137):
            // start the next deferred message start before quiescing.
            if !self.pending_lock_releases.is_empty() {
                continue;
            }
            // Quiescent: fire the next due timer of a `TriggerTimers` batch, if
            // any, and drain it to completion before the one after (#1712).
            //
            // The same guard covers a byte-bounded signal chunk (#2584): its
            // recipients are also drained one at a time, so an earlier
            // recipient's drain may have ended an instance whose children hold
            // a later recipient's subscription.
            if !self.pending_timer_fires.is_empty() || self.signal_delivery_pending() {
                // An earlier fire may have ended an instance (a top-level
                // terminate end, an interrupted call activity's child): tear its
                // call-activity descendants down NOW, transitively, so a later
                // timer of the batch never fires inside a dead child
                // (r4642239002). Idempotent on resume (terminated children are
                // no longer swept), so a pause here is safe.
                let window = self.sweep_from;
                let cascade_from = log.len();
                self.cascade_cancel_children(log, window);
                if log.len() > cascade_from {
                    if let Drive::Pause = driver.after_step(&log[cascade_from..]) {
                        return Some(Paused { queue, cursor });
                    }
                }
            }
            // Quiescent with a byte-bounded broadcast chunk pending (#2584):
            // measure what the command has emitted, then admit the next
            // recipient (drained to completion before the one after) or
            // record the continuation.
            if self.signal_delivery_pending() {
                let delivered_from = log.len();
                // Everything before this point is at a fixpoint (the cascade
                // above swept the previous recipient's window): later sweeps
                // need only consider what this recipient touches, as for a
                // timer fire, so a large broadcast never rescans the log.
                self.sweep_from = delivered_from;
                self.drain_watch.new_window();
                self.deliver_next_signal_recipient(log, &mut queue);
                if log.len() > delivered_from {
                    if let Drive::Pause = driver.after_step(&log[delivered_from..]) {
                        return Some(Paused { queue, cursor });
                    }
                }
                continue;
            }
            if let Some(fire) = self.pending_timer_fires.pop_front() {
                let fired_from = log.len();
                // Everything before this point is at a fixpoint: later sweeps
                // need only consider instances this fire touches.
                self.sweep_from = fired_from;
                self.drain_watch.new_window();
                match fire {
                    PendingTimerFire::Timer(key) => self.fire_due_timer(log, &mut queue, key),
                    PendingTimerFire::Start(key) => self.fire_start_timer(log, &mut queue, key),
                }
                if log.len() > fired_from {
                    if let Drive::Pause = driver.after_step(&log[fired_from..]) {
                        return Some(Paused { queue, cursor });
                    }
                }
                continue;
            }
            self.debug_assert_join_bookkeeping_coherent(log);
            self.drain_watch.settle();
            return None;
        }
    }

    /// Whether `step` is a gateway's own completion, which Zeebe runs inline in
    /// the activation's command batch rather than as a queued
    /// `COMPLETE_ELEMENT` command: `ExclusiveGatewayProcessor`,
    /// `ParallelGatewayProcessor` and `InclusiveGatewayProcessor` transition
    /// `ACTIVATED -> COMPLETING -> COMPLETED` and take their flows in
    /// `onActivate`, while start, none end and none throw events append
    /// `COMPLETE_ELEMENT`. So the gateway's outgoing `SEQUENCE_FLOW_TAKEN`
    /// records exist, and its targets' activations are queued, before any
    /// other queued step runs; a join guard evaluated in between therefore sees
    /// the same live paths as Zeebe's (#1244).
    pub(super) fn completes_inline(&self, step: &Step) -> bool {
        // An interrupting event sub-process queued by a throw fires right
        // after the throw's completion is applied, before any sibling step
        // (#1555): a parallel sibling throw must not complete first and
        // purge this handler's activation.
        if matches!(step, Step::TriggerEventSubProcess { .. }) {
            return true;
        }
        let Step::Complete {
            instance_key,
            element_id,
            ..
        } = step
        else {
            return false;
        };
        matches!(
            self.element_kind(*instance_key, element_id),
            Some(
                ElementKind::ExclusiveGateway
                    | ElementKind::ParallelGateway
                    | ElementKind::InclusiveGateway
            )
        )
    }

    /// Completes every active sub-process element instance whose inner token
    /// scope has drained (no remaining child element instances), emitting its
    /// completion events and returning the follow-up activations for its outgoing
    /// flows. Deterministic in `(instance_key, element_instance_key)` order.
    pub(super) fn complete_drained_subprocesses(&mut self, log: &mut Vec<Event>) -> Vec<Step> {
        let emitted_from = log.len();
        // Only an instance whose tokens moved this command can have a *newly*
        // drained sub-process scope (draining requires consuming a child token,
        // which emits an event), so restrict the sweep to the instances touched in
        // the log — exactly as `complete_finished_instances` does. Scanning every
        // active instance instead made this O(total active backlog) per command:
        // under a large undrained backlog that scan dominated the engine thread
        // (per-command cost grew linearly with the backlog).
        let window_from = self.sweep_from.max(self.drain_watch.swept_to());
        let window = log.get(window_from..).unwrap_or_default();
        self.count_entries_examined(window.len());
        let touched: BTreeSet<Key> = window.iter().filter_map(|e| e.instance_key()).collect();
        let mut drained: Vec<(Key, Key, ElementId)> = Vec::new();
        for instance_key in &touched {
            let Some(instance) = self.state.instances.get(instance_key) else {
                continue;
            };
            // A descendant halted by a chunked cancel (#2661) stays `Active`
            // until its chunk tears it down; completing its drained scopes would
            // recreate end-listener jobs a chunk just canceled.
            if instance.state != ProcessInstanceState::Active
                || self.cancel_is_pending(*instance_key)
            {
                continue;
            }
            let Some(process) = self.state.definition_for(instance) else {
                continue;
            };
            // #3075: past a fixpoint boundary (a broadcast recipient, a timer
            // fire) only the element instances this window drained or
            // re-armed can newly be drained; visit those, with the live child
            // counts, instead of every active sub-process times every scope.
            let targeted = self.drain_watch.bounded() && self.drain_watch.tracks(*instance_key);
            let candidates: Vec<Key> = if targeted {
                self.drain_watch.candidates_of(*instance_key)
            } else {
                instance.active.keys().copied().collect()
            };
            let has_children: Vec<bool> = {
                let children = self
                    .drain_watch
                    .children_of(*instance_key, &instance.scopes);
                candidates
                    .iter()
                    .map(|eik| children.has_child(*eik))
                    .collect()
            };
            #[cfg(debug_assertions)]
            let first_drained = drained.len();
            for (eik, has_child) in candidates.iter().zip(has_children) {
                #[cfg(test)]
                super::drain_watch::note_drain_sweep_visit();
                let Some(element_id) = instance.active.get(eik) else {
                    continue;
                };
                let is_subprocess = process
                    .definition
                    .element(element_id)
                    .is_some_and(|e| e.kind.owns_token_scope());
                if !is_subprocess {
                    continue;
                }
                // A sub-process parked on an open incident (an input-mapping failure
                // raised during activation, before its start event ran) has no inner
                // token either, but it is NOT drained: it never entered its body.
                // Completing it here would advance the token past the sub-process
                // with its work silently skipped (and strand the incident on a
                // completed element). Leave it parked; resolving the incident
                // re-drives the activation (`RetryActivation`, #946).
                let parked_on_incident = instance.incidents.iter().any(|k| {
                    self.state
                        .incidents
                        .get(k)
                        .is_some_and(|i| i.element_instance_key == *eik)
                });
                // A scope frozen by a deferred interrupting boundary (#3464)
                // must not complete or propagate outputs while its `canceling`
                // listeners run, e.g. after a nested incident is resolved.
                if !has_child
                    && !parked_on_incident
                    && self.active_job_on(*eik).is_none()
                    && !self.in_deferred_boundary_scope(instance.key, *eik)
                {
                    // A sub-process resting in COMPLETING while its `end`
                    // execution-listener chain runs (ADR 0037) has also drained its
                    // children, but carries a parked listener job on its own
                    // instance — the only kind of job a sub-process instance can
                    // host, since it creates none of its own. Skip it so the sweep
                    // does not re-fire its completion; `finalize_subprocess` emits
                    // the deferred `ElementCompleted` when the chain drains.
                    drained.push((instance.key, *eik, element_id.clone()));
                }
            }
            // The watch is an accelerator, never a second source of truth:
            // every debug build (the whole engine suite) pins the targeted
            // sweep to the full scan.
            #[cfg(debug_assertions)]
            if targeted {
                let mut full: Vec<Key> = Vec::new();
                for (eik, element_id) in &instance.active {
                    let drained_here = process
                        .definition
                        .element(element_id)
                        .is_some_and(|e| e.kind.owns_token_scope())
                        && !instance.scopes.values().any(|parent| parent == eik)
                        && !instance.incidents.iter().any(|k| {
                            self.state
                                .incidents
                                .get(k)
                                .is_some_and(|i| i.element_instance_key == *eik)
                        })
                        && self.active_job_on(*eik).is_none()
                        && !self.in_deferred_boundary_scope(instance.key, *eik);
                    if drained_here {
                        full.push(*eik);
                    }
                }
                // A sub-process a pending scope teardown halts (#3559) is
                // dropped below on both paths; its chunks drained it in an
                // earlier window the watch no longer replays (#3698).
                let halted = |eik: &Key| self.scope_teardown_halts(instance.key, *eik);
                full.retain(|eik| !halted(eik));
                let got: Vec<Key> = drained[first_drained..]
                    .iter()
                    .map(|d| d.1)
                    .filter(|eik| !halted(eik))
                    .collect();
                debug_assert_eq!(got, full, "#3075: targeted drain sweep diverged");
            }
        }
        // #3559: a scope halted by a pending teardown is torn down by its
        // chunks and then its trigger; it must not complete in between.
        drained.retain(|(instance_key, eik, _)| !self.scope_teardown_halts(*instance_key, *eik));
        drained.sort();

        let mut followups = Vec::new();
        for (instance_key, eik, element_id) in drained {
            // The sub-process completes in its own (parent) scope, captured before
            // its scope entry is cleared by `ElementCompleted`.
            let scope = self.scope_of(instance_key, eik);

            // A drained sub-process whose enclosing scope is a multi-instance body
            // (with a matching element id) is a MULTI-INSTANCE CHILD: its
            // completion must feed the loop's output collection + join / next
            // child rather than take the activity's outgoing flow. `complete`
            // detects this and delegates to `complete_mi_child`, so route it
            // there via `Step::Complete` (which emits its `ElementCompleted` and
            // tears down the child scope). Cancel any boundary events armed on the
            // child first — the MI completion path does not follow the normal
            // boundary-cleanup branch below. Its `output_element` (the MI output),
            // not the sub-process's `zeebe:ioMapping` outputs, is what aggregates.
            let is_mi_child = self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| i.multi_instances.get(&scope))
                .map(|mi| mi.element_id == element_id)
                .unwrap_or(false);
            if is_mi_child {
                for event in self.cancel_boundary_timers_on(eik) {
                    self.emit(log, event);
                }
                for event in self.cancel_boundary_message_subscriptions_on(eik) {
                    self.emit(log, event);
                }
                for event in self.cancel_boundary_signal_subscriptions_on(eik) {
                    self.emit(log, event);
                }
                for event in self.disarm_event_subprocess_events(instance_key, eik) {
                    self.emit(log, event);
                }
                for event in self.cancel_boundary_conditional_subscriptions_on(eik) {
                    self.emit(log, event);
                }
                followups.push(Step::Complete {
                    instance_key,
                    element_instance_key: eik,
                    element_id,
                });
                continue;
            }

            // A drained sub-process that is an embedded-subProcess ad-hoc TOOL
            // (#872): it hangs off an `#innerInstance` whose own scope is the
            // ad-hoc container that still lists it active. Its completion must feed
            // the container's `outputCollection` + activate-element loop and tear
            // down the inner instance — not take an outgoing flow (it has none). It
            // routes there via `Step::Complete`, which `complete` dispatches to
            // `complete_adhoc_tool` by the same scope-chain check the leaf-tool
            // completion path uses. Disarm any boundary events on the tool first,
            // mirroring the multi-instance-child branch above (the ad-hoc
            // completion path does not run the normal boundary-cleanup branch).
            let is_adhoc_tool = {
                let container = self.scope_of(instance_key, scope);
                container != 0
                    && self
                        .state
                        .instances
                        .get(&instance_key)
                        .and_then(|i| i.adhoc_instances.get(&container))
                        .map(|a| a.active.contains(&eik))
                        .unwrap_or(false)
            };
            if is_adhoc_tool {
                for event in self.cancel_boundary_timers_on(eik) {
                    self.emit(log, event);
                }
                for event in self.cancel_boundary_message_subscriptions_on(eik) {
                    self.emit(log, event);
                }
                for event in self.cancel_boundary_signal_subscriptions_on(eik) {
                    self.emit(log, event);
                }
                for event in self.cancel_boundary_conditional_subscriptions_on(eik) {
                    self.emit(log, event);
                }
                followups.push(Step::Complete {
                    instance_key,
                    element_instance_key: eik,
                    element_id,
                });
                continue;
            }
            // the enclosing (parent) scope. Capture the values now; emit them as
            // scoped writes after `ElementCompleted` has dropped the local scope.
            let outputs = self.io_outputs(instance_key, &element_id);
            let output_updates = if outputs.is_empty() {
                BTreeMap::new()
            } else {
                let visible = self.variables_for_element(instance_key, eik);
                match self.eval_io_mappings_in(&visible, &outputs) {
                    Ok(updates) => updates,
                    Err(failure) => {
                        // An output mapping that fails to evaluate halts the
                        // sub-process in COMPLETING with an incident rather than
                        // completing it with the target unset (#939). Skip this
                        // sub-process for the rest of the sweep; it stays active
                        // parked on the incident (re-driven by `Complete` on
                        // resolution).
                        let event = self.io_mapping_incident(
                            instance_key,
                            eik,
                            element_id.clone(),
                            failure,
                            state::IoMappingRedrive::Completion,
                        );
                        self.emit(log, event);
                        continue;
                    }
                }
            };
            // The sub-process scope is completing: disarm the start-event
            // triggers of the event sub-processes it contains (#1555).
            for event in self.disarm_event_subprocess_events(instance_key, eik) {
                self.emit(log, event);
            }
            self.emit(
                log,
                Event::ElementCompleting {
                    instance_key,
                    element_instance_key: eik,
                    element_id: element_id.clone(),
                },
            );

            // End-listener gate (ADR 0037): the sub-process rests in COMPLETING
            // while its `end` chain runs. Its boundary events disarm and its
            // output mappings project at completing-time (Zeebe: before the
            // listeners); `finalize_subprocess` emits the deferred
            // `ElementCompleted` + outgoing flows once the chain drains. The
            // parked listener job keeps the sub-process instance active, and the
            // sweep guard above skips it so it is not re-detected as drained.
            // Only build the (cloned) listener variable view when the sub-process
            // actually declares `end` listeners — the listener-free path stays
            // allocation-free, matching the pre-listener engine operationally.
            let has_end_listeners = !self
                .listeners_of(
                    instance_key,
                    &element_id,
                    crate::model::ListenerEventType::End,
                )
                .is_empty();
            if has_end_listeners {
                let mut listener_vars = (*self.variables_for_element(instance_key, eik)).clone();
                // Zeebe runs `end` listeners after output mappings, so the first
                // listener resolves its own FEEL (job type / retries) against the
                // mapped values — the same post-output view every subsequent
                // listener sees (they re-read the scope after the propagation
                // below is applied).
                listener_vars.extend(output_updates.clone());
                if let Some(job) = self.begin_end_listener_chain(
                    instance_key,
                    eik,
                    &element_id,
                    scope,
                    &listener_vars,
                ) {
                    for event in self.cancel_boundary_timers_on(eik) {
                        self.emit(log, event);
                    }
                    for event in self.cancel_boundary_message_subscriptions_on(eik) {
                        self.emit(log, event);
                    }
                    for event in self.cancel_boundary_signal_subscriptions_on(eik) {
                        self.emit(log, event);
                    }
                    for event in self.cancel_boundary_conditional_subscriptions_on(eik) {
                        self.emit(log, event);
                    }
                    if !output_updates.is_empty() {
                        for event in
                            self.propagated_updates(instance_key, scope, output_updates, false, &[])
                        {
                            self.emit(log, event);
                        }
                    }
                    self.emit(log, job);
                    continue;
                }
            }

            self.seal_adhoc_paths_before_sweep(log, instance_key, scope);
            self.emit(
                log,
                Event::ElementCompleted {
                    instance_key,
                    element_instance_key: eik,
                    element_id: element_id.clone(),
                    ended_at: 0,
                },
            );
            // #901: a completing sub-process that holds compensable
            // subscriptions records its own handlerless scope subscription, so
            // a later whole-scope throw can fan out into them (Zeebe
            // `isFlowScopeWithSubscriptions`). Emitted right after
            // `ElementCompleted`, mirroring where `finalize_completion` records
            // a leaf activity's boundary subscription.
            // Review r4478182821 (#901): a sub-process that IS a compensation
            // handler routes back to the throw waiting on it (never along
            // outgoing flows, and it records no subscription of its own).
            let handler_throw =
                self.sub_process_handler_throw(instance_key, eik, &element_id, scope);
            if handler_throw.is_none() {
                for sub in self.completion_compensation_subscriptions(
                    instance_key,
                    eik,
                    &element_id,
                    scope,
                ) {
                    self.emit(log, sub);
                }
            }
            // Completing normally disarms any boundary timers/subscriptions on it.
            for event in self.cancel_boundary_timers_on(eik) {
                self.emit(log, event);
            }
            for event in self.cancel_boundary_message_subscriptions_on(eik) {
                self.emit(log, event);
            }
            for event in self.cancel_boundary_signal_subscriptions_on(eik) {
                self.emit(log, event);
            }
            for event in self.cancel_boundary_conditional_subscriptions_on(eik) {
                self.emit(log, event);
            }
            if !output_updates.is_empty() {
                for event in
                    self.propagated_updates(instance_key, scope, output_updates, false, &[])
                {
                    self.emit(log, event);
                }
            }
            if let Some(throw_eik) = handler_throw {
                let (resume_events, resume_followups) =
                    self.resume_compensation_throw(instance_key, &element_id, throw_eik, eik);
                for event in resume_events {
                    self.emit(log, event);
                }
                followups.extend(resume_followups);
                continue;
            }
            for (taken, step) in self.take_all_flows(instance_key, &element_id, scope) {
                for event in taken {
                    self.emit(log, event);
                }
                followups.push(step);
            }
        }
        // Then the ad-hoc containers hosting an event sub-process (#4717), one
        // per pass and only when this pass completed nothing: outputs just
        // written may satisfy a condition armed on such a container, so the
        // triggers are evaluated again before it completes and disarms them.
        if log.len() > emitted_from || !followups.is_empty() {
            return followups;
        }
        let mut hosts: Vec<(Key, Key)> = Vec::new();
        for &instance_key in &touched {
            if self.adhoc_event_hosts_sweepable(instance_key) {
                hosts.extend(
                    self.adhoc_event_host_candidates(instance_key)
                        .into_iter()
                        .map(|c| (instance_key, c)),
                );
            }
        }
        // Everything this window touched is swept but for these: keep them, so
        // that the pass after each completion looks only at what that changed.
        self.drain_watch.park_hosts(hosts, log.len());
        while let Some((instance_key, container_key)) = self.drain_watch.next_parked_host() {
            if !self.adhoc_event_hosts_sweepable(instance_key)
                || !self.adhoc_event_host_drained(instance_key, container_key)
            {
                continue;
            }
            let (events, steps) =
                self.complete_adhoc_container_now(instance_key, container_key, false);
            if events.is_empty() && steps.is_empty() {
                continue;
            }
            for event in events {
                self.emit(log, event);
            }
            return steps;
        }
        #[cfg(debug_assertions)]
        self.debug_assert_no_drained_adhoc_event_host(&touched);
        followups
    }

    /// Whether the drain sweep may complete ad-hoc containers of `instance_key`.
    fn adhoc_event_hosts_sweepable(&self, instance_key: Key) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.state == ProcessInstanceState::Active)
            && !self.cancel_is_pending(instance_key)
    }

    /// Pins the parked-host sweep to a full scan, as the sub-process sweep is:
    /// it must leave no drained container behind.
    #[cfg(debug_assertions)]
    fn debug_assert_no_drained_adhoc_event_host(&mut self, touched: &BTreeSet<Key>) {
        for &instance_key in touched {
            if !self.adhoc_event_hosts_sweepable(instance_key) {
                continue;
            }
            let containers: Vec<Key> = self
                .state
                .instances
                .get(&instance_key)
                .map(|i| i.adhoc_instances.keys().copied().collect())
                .unwrap_or_default();
            for container_key in containers {
                debug_assert!(
                    !self.adhoc_hosts_event_subprocess(instance_key, container_key)
                        || !self.adhoc_event_host_drained(instance_key, container_key),
                    "#4717: the drain sweep missed container {container_key}"
                );
            }
        }
    }

    /// The compensation throw waiting on the completing sub-process `eik`, when
    /// that sub-process is itself a compensation handler (matched by
    /// element-instance key, #897, with the pre-#897 element-id fallback) —
    /// the single routing decision shared by every sub-process completion path
    /// (`complete_drained_subprocesses`, `finalize_subprocess`), mirroring the
    /// leaf-activity routing in `complete`.
    pub(super) fn sub_process_handler_throw(
        &self,
        instance_key: Key,
        eik: Key,
        element_id: &str,
        scope: Key,
    ) -> Option<Key> {
        self.pending_compensation_handler_by_instance(instance_key, eik)
            .or_else(|| self.pending_compensation_handler_by_id(instance_key, element_id, scope))
    }

    /// Whether a queued step would (re)create work on an instance that has
    /// already `Terminated`, or under a sub-process scope / element instance /
    /// multi-instance body / ad-hoc container that teardown has already removed —
    /// in which case `process_step` drops it (see the terminal-scope guard
    /// there). **Every** step variant that names an instance is subject to the
    /// instance-terminal check (a `Terminated` instance can hold no more live
    /// work of any kind); element-scoped, body/container-scoped and listener/
    /// retry steps additionally verify their target still exists. The lone
    /// exception is a cross-instance `CompleteCallActivity`, which targets a
    /// still-live *parent* and whose own handler already tolerates a
    /// vanished call-activity token — so only its parent-terminal check applies.
    pub(super) fn step_targets_dead_scope(&self, step: &Step) -> bool {
        let Some(StepTargets {
            instance_key,
            scope,
            element_instance: eik,
            owner,
        }) = self.step_targets(step)
        else {
            return true;
        };
        use step_guard::{StepLiveness, Target};
        let Some(instance) = self.state.instances.get(&instance_key) else {
            // The whole instance is gone.
            return step_guard::step_is_stale(StepLiveness {
                instance_present: false,
                instance_terminated: false,
                scope: Target::Unchecked,
                element_instance: Target::Unchecked,
                owner: Target::Unchecked,
            });
        };
        let target = |dead: bool| if dead { Target::Dead } else { Target::Live };
        // A non-root activation scope that no longer exists: not an active
        // element instance, nor a multi-instance body, nor an ad-hoc container —
        // or one whose teardown was *decided* this drain but whose sub-process
        // token is still active pending the post-drain completion sweep (a scoped
        // terminate / interrupting boundary leaves it live until then, so a still-
        // queued sibling activation must be rejected here rather than recreate a
        // token inside the dead scope and wedge the drain).
        // A scope inside an interrupting boundary's deferral (#3464) is frozen
        // as well: the element is already interrupted, only its `canceling`
        // chains may still run, and a new activation there (an intermediate
        // catch's terminate end, say) could tear down a chain and discard the
        // boundary's saved continuation.
        let scope = match scope {
            Some(scope) if scope != 0 => target(
                self.torn_down_scopes.contains(&scope)
                    || self.in_deferred_boundary_scope(instance_key, scope)
                    || (!instance.active.contains_key(&scope)
                        && !instance.multi_instances.contains_key(&scope)
                        && !instance.adhoc_instances.contains_key(&scope)),
            ),
            _ => Target::Unchecked,
        };
        // A completion/re-drive target whose element instance teardown removed.
        // An element (an execution-listener advance, a re-drive) inside a
        // deferred boundary's scope is frozen too (#3464): only `canceling`
        // task-listener chains (`AdvanceTaskListener`, unchecked here) run.
        // A `canceling` listener job re-mint (an incident on its `type` /
        // `retries` expression, resolved) IS the deferral's chain advancing, so
        // it is exempt from the freeze; the element must still be active.
        let canceling_remint = matches!(
            step,
            Step::MintTaskListenerJob {
                event_type: crate::model::TaskListenerEventType::Canceling,
                ..
            }
        );
        let element_instance = match eik {
            Some(eik) => target(
                !instance.active.contains_key(&eik)
                    || (!canceling_remint && self.in_deferred_boundary_scope(instance_key, eik)),
            ),
            None => Target::Unchecked,
        };
        // A multi-instance body / ad-hoc container owner teardown removed: its
        // runtime record is gone, so a queued child activation or body/container
        // completion would mint work into a dead loop.
        // An owner whose completion/teardown was decided this drain (e.g. an MI
        // body resting in COMPLETING on its end listeners) is likewise dead.
        let owner = match owner {
            Some(owner) => target(
                self.torn_down_scopes.contains(&owner)
                    || self.in_deferred_boundary_scope(instance_key, owner)
                    || !instance.multi_instances.contains_key(&owner)
                        && !instance.adhoc_instances.contains_key(&owner),
            ),
            None => Target::Unchecked,
        };
        step_guard::step_is_stale(StepLiveness {
            instance_present: true,
            instance_terminated: instance.state == ProcessInstanceState::Terminated,
            scope,
            element_instance,
            owner,
        })
    }

    /// What `step` acts on. `None` when the step is stale whatever its target's
    /// liveness.
    pub(super) fn step_targets(&self, step: &Step) -> Option<StepTargets> {
        let (instance_key, scope, element_instance, owner) = match step {
            Step::Activate {
                instance_key,
                scope,
                ..
            }
            | Step::ActivateTriggeredCatch {
                instance_key,
                scope,
                ..
            }
            | Step::ActivateLegacyRaceMember {
                instance_key,
                scope,
                ..
            }
            | Step::ActivateSeededJoin {
                instance_key,
                scope,
                ..
            }
            | Step::TriggerEventSubProcess {
                instance_key,
                scope,
                ..
            }
            | Step::RetryTimerCycleRearm {
                instance_key,
                element_instance_key: scope,
                ..
            } => (*instance_key, Some(*scope), None, None),
            Step::Complete {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::RetryErrorEndThrow {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::CompleteAdHocCallActivityTool {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::CreateJob {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::MintTaskListenerJob {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::MintAdHocAgentJob {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::RestartExecutionListenerChain {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::MintExecutionListenerJob {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::RerunActivationBody {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::RetryActivation {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::RetryBoundaryTimer {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::InterruptViaBoundary {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::ResumeSeededActivation {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::AdvanceListener {
                instance_key,
                element_instance_key,
                ..
            }
            | Step::RetryCallActivitySpawn {
                instance_key,
                element_instance_key,
                ..
            } => (*instance_key, None, Some(*element_instance_key), None),
            // Zeebe's `ACTIVATE_ELEMENT` guard for a child PROCESS
            // (`ProcessInstanceStateTransitionGuard.hasActiveFlowScopeInstance`)
            // requires the call activity to still be ACTIVATED and not
            // interrupted: a call activity torn down before the child's queued
            // activation takes its turn spawns no child (#2107). Checking the call
            // activity as both scope and element instance covers a teardown that
            // was decided this drain but not yet swept.
            Step::ActivateCalledProcess {
                instance_key,
                call_element_instance_key,
                ..
            } => (
                *instance_key,
                Some(*call_element_instance_key),
                Some(*call_element_instance_key),
                None,
            ),
            Step::ActivateMiChild {
                instance_key,
                body_key,
                ..
            }
            | Step::ActivateMiBatch {
                instance_key,
                body_key,
                ..
            }
            | Step::CompleteMiBody {
                instance_key,
                body_key,
            } => (*instance_key, None, None, Some(*body_key)),
            Step::AdHocCompensationThrow {
                instance_key,
                element_instance_key,
                inner_key,
                ..
            } => (
                *instance_key,
                Some(*inner_key),
                Some(*element_instance_key),
                None,
            ),
            Step::ActivateAdHocTool {
                instance_key,
                container_key,
                ..
            }
            | Step::ReleaseAdHocTool {
                instance_key,
                container_key,
                ..
            }
            | Step::CompleteAdHoc {
                instance_key,
                container_key,
                ..
            } => (*instance_key, None, None, Some(*container_key)),
            // A multi-instance **child** retry re-drives the *already-activated*
            // child (its activation events are not re-emitted, #946), so both its
            // child token and its owning body must still exist: a scoped terminate
            // that tore the loop down between queueing and draining this retry must
            // drop it, exactly like the non-retry MI steps above. Thread the child
            // (element-instance) and body (owner) keys so the shared checks below
            // apply — reusing the same "did teardown remove it?" logic.
            Step::RetryMiChildActivation {
                instance_key,
                body_key,
                child_key,
                ..
            } => (*instance_key, None, Some(*child_key), Some(*body_key)),
            // An MI child COMPLETION retry re-drives the same already-activated
            // child against its owning body, so the same pair of teardown checks
            // applies.
            Step::RetryMiChildCompletion {
                instance_key,
                body_key,
                child_key,
                ..
            } => (*instance_key, None, Some(*child_key), Some(*body_key)),
            // A multi-instance **body** retry re-drives the *already-activated*
            // body token (its activation/scope events are not re-emitted), so the
            // body element instance must still be active. Its `multi_instances`
            // record may legitimately not exist yet — the retry re-runs the very
            // fan-out that creates it — so only the element-instance check applies,
            // not the owner check.
            Step::RetryMiBodyActivation {
                instance_key,
                body_key,
                ..
            } => (*instance_key, None, Some(*body_key), None),
            // A cross-instance `CompleteCallActivity` targets the still-live
            // parent, and its handler already tolerates a vanished call-activity
            // token — only the instance-terminal check applies, plus the
            // deferral freeze (#3464): a child finishing while its call
            // activity sits in a deferred boundary's scope must not record the
            // completion or propagate child variables into the frozen subtree.
            Step::CompleteCallActivity {
                instance_key,
                element_instance_key,
                ..
            } => {
                if self.in_deferred_boundary_scope(*instance_key, *element_instance_key) {
                    return None;
                }
                (*instance_key, None, None, None)
            }
            // Task-keyed: resolve the owning instance through the user task, and
            // reject the step unless the task is still `Created`. `UserTaskCanceled`
            // deliberately *retains* the record (state → `Canceled`, `pending`
            // cleared), so a bare existence check would let an `AdvanceTaskListener`
            // queued before a terminate teardown mint another listener job against
            // an already-cancelled (or completed) task.
            Step::AdvanceTaskListener { user_task_key, .. } => {
                match self.state.user_tasks.get(user_task_key) {
                    Some(t) if t.state == crate::state::UserTaskState::Created => {
                        (t.instance_key, None, None, None)
                    }
                    // Gone, or no longer `Created` (canceled/completed): drop it.
                    _ => return None,
                }
            }
        };
        Some(StepTargets {
            instance_key,
            scope,
            element_instance,
            owner,
        })
    }

    /// A flow into a join is counted when it is taken ([`Engine::take_flow`]),
    /// so a join activation the terminal-scope guard drops has already been
    /// counted. If no join instance is open to hold it, that arrival belongs to
    /// the dead scope and would otherwise survive as a phantom token a
    /// re-entered scope fires against: reset the join, as Zeebe's count dies
    /// with its flow-scope instance. An open join instance in the dead scope is
    /// already reset by [`scope_teardown_events`](Self::scope_teardown_events).
    pub(super) fn revoke_dropped_join_arrival(&self, step: &Step) -> Vec<Event> {
        // A dropped gateway-triggered catch (#2004) discards its gateway's
        // recorded trigger, journaled so it never lingers in state.
        if let Step::ActivateTriggeredCatch {
            instance_key,
            element_instance_key,
            ..
        } = step
        {
            let recorded = self.state.instances.get(instance_key).is_some_and(|i| {
                i.gateway_triggers
                    .values()
                    .any(|t| t.catch_element_instance_key == *element_instance_key)
            });
            return if recorded {
                vec![Event::EventGatewayTriggerDiscarded {
                    instance_key: *instance_key,
                    catch_element_instance_key: *element_instance_key,
                }]
            } else {
                Vec::new()
            };
        }
        let Step::Activate {
            instance_key,
            element_id,
            scope,
            via: Some(_),
            ..
        } = step
        else {
            return Vec::new();
        };
        let join = state::JoinKey::new(*scope, element_id.as_str());
        let holds_tokens = self.state.instances.get(instance_key).is_some_and(|i| {
            i.join_flow_arrivals.contains_key(&join) || i.join_counts.contains_key(&join)
        });
        if holds_tokens
            && self.join_kind(*instance_key, element_id).is_some()
            && self.join_eik(*instance_key, *scope, element_id).is_none()
        {
            vec![Event::ParallelJoinReset {
                instance_key: *instance_key,
                element_id: element_id.clone(),
                scope: Some(*scope),
            }]
        } else {
            Vec::new()
        }
    }

    /// Debug-build guard for the join-bookkeeping defect class: once a drain
    /// quiesces nothing is in transit, so every join still holding tokens must
    /// have an open join instance holding them (the TLA+ `TokenFlow`
    /// `JoinBookkeepingCoherent` invariant with no activation queued). A token
    /// with no open instance is a phantom a later arrival would fire against.
    pub(super) fn debug_assert_join_bookkeeping_coherent(&self, log: &[Event]) {
        if !cfg!(debug_assertions) {
            return;
        }
        let touched: BTreeSet<Key> = log.iter().filter_map(|e| e.instance_key()).collect();
        for key in touched {
            let Some(instance) = self.state.instances.get(&key) else {
                continue;
            };
            if instance.state != ProcessInstanceState::Active {
                continue;
            }
            for join in instance
                .join_flow_arrivals
                .keys()
                .chain(instance.join_counts.keys())
            {
                debug_assert!(
                    instance.join_instances.contains_key(join),
                    "instance {key}: join `{}` (scope {}) holds tokens but no open join instance",
                    join.element_id,
                    join.scope
                );
            }
        }
    }

    /// The processor: decides the events and follow-up work for one lifecycle
    /// step. Reads state, mints keys, but never mutates [`crate::state::State`]. `pending` is
    /// the rest of the step queue: the flows taken but not yet activated, which
    /// an inclusive join's readiness guard counts as live paths.
    pub(super) fn process_step(
        &mut self,
        step: Step,
        pending: &VecDeque<Step>,
    ) -> (Vec<Event>, Vec<Step>) {
        // Terminal-scope guard (the single dispatch choke point). A queued step
        // can sit behind the very teardown that invalidates it: a top-level
        // terminate end marks its instance `Terminated`, and a sub-process-scoped
        // terminate (or an interrupting boundary) removes the scope its inner
        // tokens live in. `activate` / `complete` / `create_job_for` carry no
        // terminal check of their own, so without this a sibling step still in
        // the queue could recreate an element, job or token on a dead instance —
        // or under a removed sub-process scope — after teardown (and a resolved
        // incident inside a torn-down scope could re-drive a vanished token). Drop
        // such a step here. `Terminating` (a deferred cancel still draining its
        // own listeners) is deliberately NOT guarded — it must run its remaining
        // steps to finish.
        if self.step_targets_dead_scope(&step) {
            return (self.revoke_dropped_join_arrival(&step), Vec::new());
        }
        match step {
            Step::Activate {
                instance_key,
                element_id,
                scope,
                via,
            } => self.activate(instance_key, element_id, scope, via, pending),
            Step::ActivateTriggeredCatch {
                instance_key,
                element_id,
                scope,
                element_instance_key,
            } => self.activate_with_key(instance_key, element_id, scope, element_instance_key),
            Step::ActivateLegacyRaceMember {
                instance_key,
                element_id,
                scope,
                via,
                race,
            } => self.activate_legacy_race_member(
                instance_key,
                element_id,
                scope,
                via,
                race,
                pending,
            ),
            Step::Complete {
                instance_key,
                element_instance_key,
                element_id,
            } => match self.event_gateway_trigger_target(
                instance_key,
                element_instance_key,
                &element_id,
            ) {
                Some(gateway_id) => self.trigger_event_gateway(
                    instance_key,
                    element_instance_key,
                    gateway_id,
                    element_id,
                ),
                None => self.complete(instance_key, element_instance_key, element_id),
            },
            Step::RetryErrorEndThrow {
                instance_key,
                element_instance_key,
                element_id,
            } => self.retry_error_end_throw(instance_key, element_instance_key, element_id),
            Step::CompleteAdHocCallActivityTool {
                instance_key,
                element_instance_key,
                element_id,
                container_key,
                inner_key,
                output_updates,
            } => self.complete_adhoc_tool(
                instance_key,
                element_instance_key,
                element_id,
                container_key,
                inner_key,
                Some(output_updates),
            ),
            Step::CreateJob {
                instance_key,
                element_instance_key,
                element_id,
            } => self.create_job_for(instance_key, element_instance_key, element_id),
            Step::MintAdHocAgentJob {
                instance_key,
                element_instance_key,
                element_id,
            } => (
                self.adhoc_agent_job_events(instance_key, element_instance_key, element_id),
                Vec::new(),
            ),
            Step::RestartExecutionListenerChain {
                instance_key,
                element_instance_key,
                element_id,
                event_type,
                scope,
            } => (
                self.restart_listener_chain_events(
                    instance_key,
                    element_instance_key,
                    element_id,
                    event_type,
                    scope,
                ),
                Vec::new(),
            ),
            Step::MintExecutionListenerJob {
                instance_key,
                element_instance_key,
                element_id,
                event_type,
                index,
                scope,
            } => (
                vec![self.mint_execution_listener_job(
                    instance_key,
                    element_instance_key,
                    &element_id,
                    event_type,
                    index,
                    scope,
                )],
                Vec::new(),
            ),
            Step::MintTaskListenerJob {
                user_task_key,
                event_type,
                index,
                ..
            } => {
                let Some(task) = self.state.user_tasks.get(&user_task_key) else {
                    return (Vec::new(), Vec::new());
                };
                let instance_key = task.instance_key;
                let element_instance_key = task.element_instance_key;
                let element_id = task.element_id.clone();
                let listeners = self.in_flight_task_listeners(user_task_key, event_type);
                match listeners.get(index).cloned() {
                    Some(listener) => (
                        vec![self.mint_task_listener_job(
                            user_task_key,
                            instance_key,
                            element_instance_key,
                            &element_id,
                            event_type,
                            index,
                            &listener,
                            // The resolve-time re-mint reads the applied scope
                            // (its input writes landed on the first pass).
                            None,
                        )],
                        Vec::new(),
                    ),
                    None => (Vec::new(), Vec::new()),
                }
            }
            Step::RerunActivationBody {
                instance_key,
                element_instance_key,
                element_id,
                pending,
            } => {
                // A parked user-task ad-hoc TOOL lives only in its container's
                // catalog, not the executable graph: resume it via the
                // catalog-aware retry (#1193 review).
                if let Some(events) =
                    self.adhoc_user_task_tool_retry(instance_key, element_instance_key, &element_id)
                {
                    return (events, Vec::new());
                }
                // The catch element instance is already ACTIVATED (its token is
                // parked on the resolved incident); reconstruct its enclosing
                // scope (absent from `scopes` ⇒ root) and re-derive only the
                // activation body to re-open the subscription.
                let scope = self.scope_of(instance_key, element_instance_key);
                let vars = self.variables_for_element(instance_key, element_instance_key);
                let activated = Event::ElementActivated {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                    scope,
                };
                let (events, followups) = self.run_activation_body(
                    instance_key,
                    element_id,
                    element_instance_key,
                    scope,
                    vars,
                    // A re-driven body never sees the mapping-time view:
                    // no secret provenance (fail closed, #1640).
                    Vec::new(),
                );
                if pending {
                    (gate_activated(events, activated, 0), followups)
                } else {
                    (events, followups)
                }
            }
            Step::RetryBoundaryTimer {
                instance_key,
                element_instance_key,
                element_id,
                boundary_element_id,
                base,
            } => {
                // Resume arming at the failed boundary: it and every boundary
                // after it in the deterministic arming order were left un-armed
                // when the incident was raised (the ones before it, and the
                // host's job, stayed live), so re-arm exactly that suffix —
                // nothing is duplicated and no sibling is lost. Evaluate against
                // the host's flow-scope view, exactly as the failed arming did.
                let (mut events, failed) = self.arm_boundaries_from(
                    instance_key,
                    element_instance_key,
                    base,
                    &element_id,
                    Some(&boundary_element_id),
                );
                if let Some((boundary_element_id, failure)) = failed {
                    events.push(self.expression_incident(
                        instance_key,
                        element_instance_key,
                        element_id,
                        failure,
                        Some(state::IoMappingRedrive::BoundaryTimer {
                            boundary_element_id,
                            base,
                        }),
                    ));
                }
                (events, Vec::new())
            }
            Step::RetryTimerCycleRearm {
                instance_key,
                element_instance_key,
                element_id,
                kind,
                previous_due_at,
                remaining,
            } => {
                // A re-arm incident can outlive its instance: resolving it after
                // the instance completed must not mint a timer (or raise another
                // incident) on the completed instance (#1596 review).
                if self
                    .state
                    .instances
                    .get(&instance_key)
                    .is_some_and(|i| i.state == ProcessInstanceState::Completed)
                {
                    return (Vec::new(), Vec::new());
                }
                (
                    self.cycle_rearm_events(
                        instance_key,
                        element_instance_key,
                        element_id,
                        kind,
                        previous_due_at,
                        remaining,
                    ),
                    Vec::new(),
                )
            }
            Step::RetryMiChildCompletion {
                instance_key,
                element_id,
                body_key,
                child_key,
                output_overlay,
            } => self.complete_mi_child(
                instance_key,
                child_key,
                element_id,
                body_key,
                output_overlay,
            ),
            Step::RetryActivation {
                instance_key,
                element_instance_key,
                element_id,
                pending: activation_pending,
            } => {
                // The element instance is parked on the resolved activation-time
                // incident; re-drive the activation so the now-fixed input
                // mappings / routing conditions are re-applied before the
                // element's behaviour runs.
                let scope = self.scope_of(instance_key, element_instance_key);
                // Re-evaluate in the same view as the first attempt: an element
                // whose own scope is already registered (a modification seeded
                // element-local variables, or a sub-process scope that holds no
                // locals yet) evaluates in that scope; otherwise the enclosing
                // scope. This applies to split gateways too — a
                // modification-seeded gateway's gate must see its locals.
                let registered = self
                    .state
                    .instances
                    .get(&instance_key)
                    .map(|i| i.scope_parents.contains_key(&element_instance_key))
                    .unwrap_or(false);
                let view = if registered {
                    element_instance_key
                } else {
                    scope
                };
                // A split gateway (exclusive, or an inclusive fork) re-runs the
                // FULL gated activation (`Step::Activate`, #1402): the routing
                // gate, the journaled selection, and the `start` listener chain
                // the failed attempt never opened. A bare body redrive would
                // activate a retry that still matches no flow (raising the
                // routing incident AFTER `ElementActivated`) and would skip the
                // listener chain on a successful one.
                if self.is_split_gateway(instance_key, &element_id) {
                    // Re-drive the gated activation ON the parked element
                    // instance (Zeebe's resolve re-runs `onActivate` on the same
                    // element instance — no second `ELEMENT_ACTIVATING`). The
                    // parked token was never observable (no `ElementActivated`,
                    // no listener job, no scope writes precede the incident, and
                    // a gateway arms no boundary events), so reusing it carries
                    // nothing stale: the gate re-selects and re-journals the
                    // route, overwriting any carried selection the failed attempt
                    // recorded.
                    let activated = Event::ElementActivated {
                        instance_key,
                        element_instance_key,
                        element_id: element_id.clone(),
                        scope,
                    };
                    let (events, followups) = self.activate_body_in(
                        instance_key,
                        element_id,
                        element_instance_key,
                        scope,
                        view,
                    );
                    // A re-opened `start` listener chain defers the marker to
                    // its drain (#1429) — exactly as a fresh activation does.
                    return if activation_pending
                        && !opens_start_chain(&events, element_instance_key)
                    {
                        (gate_activated(events, activated, 0), followups)
                    } else {
                        (events, followups)
                    };
                }
                // Any other element: re-run the activation body.
                let activated = Event::ElementActivated {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                    scope,
                };
                let (events, followups) = self.activate_body_in(
                    instance_key,
                    element_id,
                    element_instance_key,
                    scope,
                    view,
                );
                if activation_pending && !opens_start_chain(&events, element_instance_key) {
                    (gate_activated(events, activated, 0), followups)
                } else {
                    (events, followups)
                }
            }
            Step::ResumeSeededActivation {
                instance_key,
                element_instance_key,
                element_id,
            } => {
                let scope = self.scope_of(instance_key, element_instance_key);
                self.activate_body_in(
                    instance_key,
                    element_id,
                    element_instance_key,
                    scope,
                    element_instance_key,
                )
            }
            // Handled in `run_with` (it needs the log between its writes); this
            // arm is unreachable — degrade to the plain guarded activation.
            Step::ActivateSeededJoin {
                instance_key,
                element_id,
                scope,
                ..
            } => {
                debug_assert!(false, "ActivateSeededJoin is dispatched by run_with");
                self.activate(instance_key, element_id, scope, None, pending)
            }
            Step::TriggerEventSubProcess { .. } => {
                debug_assert!(false, "TriggerEventSubProcess is dispatched by run_with");
                (Vec::new(), Vec::new())
            }
            Step::InterruptViaBoundary { .. } => {
                debug_assert!(false, "InterruptViaBoundary is dispatched by run_with");
                (Vec::new(), Vec::new())
            }
            Step::ActivateMiChild {
                instance_key,
                element_id,
                body_key,
                index,
            } => self.activate_mi_child(instance_key, element_id, body_key, index),
            Step::ActivateMiBatch {
                instance_key,
                element_id,
                body_key,
            } => (
                Vec::new(),
                vec![Step::ActivateMiChild {
                    instance_key,
                    element_id,
                    body_key,
                    index: 0,
                }],
            ),
            Step::CompleteMiBody {
                instance_key,
                body_key,
            } => self.complete_multi_instance_body(instance_key, body_key),
            // Queued before an interrupting event sub-process took the
            // container over (#4717): it activates no more children.
            Step::ActivateAdHocTool {
                instance_key,
                container_key,
                ..
            } if self.adhoc_is_interrupted(instance_key, container_key) => (Vec::new(), Vec::new()),
            Step::ActivateAdHocTool {
                instance_key,
                container_key,
                element_id,
                variables,
                path_root,
            } => self.activate_adhoc_tool(
                instance_key,
                container_key,
                element_id,
                variables,
                path_root,
                &[],
            ),
            Step::AdHocCompensationThrow {
                instance_key,
                element_instance_key,
                element_id,
                activity_ref,
                inner_key,
                path_root,
            } => self.trigger_compensation(
                instance_key,
                element_instance_key,
                element_id,
                activity_ref,
                super::compensation_escalation::CompensationScopes {
                    wait: inner_key,
                    plan: path_root,
                    enclosing: None,
                    run: inner_key,
                },
            ),
            Step::ReleaseAdHocTool {
                instance_key,
                container_key,
                child_key,
            } => (
                self.release_adhoc_tool(instance_key, container_key, child_key),
                Vec::new(),
            ),
            Step::CompleteAdHoc {
                instance_key,
                container_key,
                cancel,
            } => self.complete_adhoc_container(instance_key, container_key, cancel),
            Step::AdvanceListener {
                instance_key,
                element_instance_key,
                element_id,
                event_type,
                index,
                scope,
            } => self.advance_listener(
                instance_key,
                element_instance_key,
                element_id,
                event_type,
                index,
                scope,
            ),
            Step::AdvanceTaskListener {
                user_task_key,
                event_type,
                index,
            } => self.advance_task_listener(user_task_key, event_type, index),
            Step::CompleteCallActivity {
                instance_key,
                element_instance_key,
                element_id,
                child_variables,
            } => self.complete_call_activity(
                instance_key,
                element_instance_key,
                element_id,
                child_variables,
            ),
            Step::RetryMiChildActivation {
                instance_key,
                element_id,
                body_key,
                child_key,
                index,
                reapply_inputs,
            } => self.retry_mi_child_activation(
                instance_key,
                element_id,
                body_key,
                child_key,
                index,
                reapply_inputs,
            ),
            Step::RetryMiBodyActivation {
                instance_key,
                element_id,
                body_key,
                scope,
            } => {
                // Re-derive the activity's multi-instance model from the (immutable)
                // process definition, mirroring the first activation.
                match self.multi_instance_of(instance_key, &element_id) {
                    Some(mi) => {
                        self.run_mi_body_activation(instance_key, element_id, body_key, scope, mi)
                    }
                    None => (Vec::new(), Vec::new()),
                }
            }
            Step::RetryCallActivitySpawn {
                instance_key,
                element_instance_key,
                element_id,
                preserved_seed,
            } => self.retry_call_activity_spawn(
                instance_key,
                element_instance_key,
                element_id,
                preserved_seed,
            ),
            Step::ActivateCalledProcess {
                instance_key,
                call_element_instance_key,
                child_instance_key: child_key,
                process_id,
                variables,
                process_definition_key,
                version,
                start_event,
            } => (
                vec![Event::ProcessInstanceCreated {
                    instance_key: child_key,
                    process_id,
                    variables,
                    created_at: self.now,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key,
                    version,
                    parent_process_instance_key: Some(instance_key),
                    parent_element_instance_key: Some(call_element_instance_key),
                }],
                vec![Step::Activate {
                    instance_key: child_key,
                    element_id: start_event,
                    scope: 0,
                    via: None,
                }],
            ),
        }
    }

    pub(super) fn emit(&mut self, log: &mut Vec<Event>, event: Event) {
        // A scope teardown chunked across commands journals the
        // `ElementTerminating` of each container it halts up front, parent
        // first (#3559 review). Every termination site (a chunk, the
        // trigger, a cancel or terminate end reaching the halted scope)
        // routes through here, so the duplicate is dropped at this one
        // choke point rather than at each site.
        if let Event::ElementTerminating {
            instance_key,
            element_instance_key,
            ..
        } = &event
        {
            if self.terminating_announced(*instance_key, *element_instance_key) {
                return;
            }
        }
        // Terminal-deadline stamping (#1440) is centralized HERE — the engine's
        // single event choke point — so every emission site (completion, scope
        // teardown, instance discard, boundary cascade, …) stamps the job's
        // last lock deadline identically, and no site can drift to reading
        // replica-local state directly.
        //
        // A terminal event carries a deadline ONLY from replicated inputs: a
        // DURABLE (leased) activation, whose lock is journaled, or the
        // proposer's stamp on the terminating command (#1494). A leader-local
        // (soft) activation is unreplicated by design (ADR 0002), so an
        // UNSTAMPED soft job records NO deadline — never read the replica-local
        // soft lock here, or replicas diverge.
        let delivery_key = if Self::needs_delivery_key(&event) {
            self.mint_key()
        } else {
            0
        };
        let event = self.normalize_emission(event, delivery_key);
        // #4064: output mappings can read cluster variables, and a write is
        // not halted by signal output staging, so any change invalidates
        // every retained staging plan (a cold engine would rebuild it).
        if matches!(
            event,
            Event::ClusterVariableCreated { .. }
                | Event::ClusterVariableUpdated { .. }
                | Event::ClusterVariableDeleted { .. }
        ) {
            self.signal_output_plan_cache.clear();
        }
        // #3606: a recipient's first revisioned copy is preceded by a
        // variant a pre-#3606 reader cannot decode, so its journal replay
        // fails closed instead of dropping revisions and tombstones.
        if distribution_guard::needs_journal_fence(
            config_copy_revision_of(&event),
            self.state.config_distribution_required(),
        ) {
            let partition = self.partition_id;
            self.emit_normalized(log, Event::ConfigDistributionActivated { partition });
        }
        self.emit_normalized(log, event);
    }

    /// Whether [`Self::emit`] mints a delivery key for `event` (#1497): a
    /// routable `MessageSubscriptionClosing` not yet carrying one.
    pub(super) fn needs_delivery_key(event: &Event) -> bool {
        matches!(
            event,
            Event::MessageSubscriptionClosing {
                delivery_key: 0,
                ..
            }
        )
    }

    /// Whether element lifecycle records carry their instant (#4906): always,
    /// unless this host defers to the partition's
    /// [`super::ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY`] latch and it is unset.
    pub(super) fn records_element_instants(&self) -> bool {
        self.element_lifecycle_instants
            || self
                .state
                .activated_capabilities
                .contains(super::ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY)
    }

    /// The instant element lifecycle records carry (#4906): the command's
    /// `now`, or `0` (unknown) while they carry none.
    fn element_instant(&self) -> u64 {
        if self.records_element_instants() {
            self.now
        } else {
            0
        }
    }

    /// The record [`Self::emit`] journals for `event` — terminal deadlines,
    /// audit references and the delivery key (`delivery_key`, minted by the
    /// caller when [`Self::needs_delivery_key`]) applied. The single
    /// normalisation shared by `emit` and the byte-sizing of a teardown
    /// before it runs (#3589), so the two cannot drift.
    pub(super) fn normalize_emission(&self, event: Event, delivery_key: Key) -> Event {
        match event {
            // The element-instance dates (#4906). Stamped only here, so no
            // emission site can forget or disagree on one.
            Event::ElementActivating {
                instance_key,
                element_instance_key,
                element_id,
                scope,
                started_at: _,
                race,
            } => Event::ElementActivating {
                instance_key,
                element_instance_key,
                element_id,
                scope,
                started_at: self.element_instant(),
                race,
            },
            Event::ElementCompleted {
                instance_key,
                element_instance_key,
                element_id,
                ended_at: _,
            } => Event::ElementCompleted {
                instance_key,
                element_instance_key,
                element_id,
                ended_at: self.element_instant(),
            },
            Event::ElementTerminated {
                instance_key,
                element_instance_key,
                element_id,
                ended_at: _,
            } => Event::ElementTerminated {
                instance_key,
                element_instance_key,
                element_id,
                ended_at: self.element_instant(),
            },
            Event::ProcessInstanceTerminated {
                instance_key,
                terminated_at: _,
            } => Event::ProcessInstanceTerminated {
                instance_key,
                terminated_at: self.element_instant(),
            },
            Event::JobCompleted {
                job_key,
                instance_key,
                created_at,
                job_type,
                worker,
                completed_at,
                deadline: _,
            } => Event::JobCompleted {
                job_key,
                instance_key,
                created_at,
                job_type,
                worker,
                completed_at,
                deadline: self.job_terminal_deadline(job_key),
            },
            Event::JobCanceled {
                job_key,
                instance_key,
                canceled_at,
                deadline: _,
            } => Event::JobCanceled {
                job_key,
                instance_key,
                canceled_at,
                deadline: self.job_terminal_deadline(job_key),
            },
            // The stable delivery identity (#1497) of a routable
            // `MessageSubscriptionClosing` is minted HERE — the single
            // `&mut self` event choke point — because the disarm sites
            // (`disarm_subscription_event` and the `&self` teardown helpers
            // above it) cannot mint. A `0` means "not yet minted"; a non-zero
            // value (none today — the disarm path always emits `0`) is kept.
            // Legacy per-event audit fields (#1556): derived from the
            // command's single generic `operationReference`, never set by an
            // emission site, so they cannot drift from the record envelope.
            Event::JobRetriesUpdated {
                job_key,
                instance_key,
                retries,
                operation_reference: _,
            } => Event::JobRetriesUpdated {
                job_key,
                instance_key,
                retries,
                operation_reference: self.operation_reference,
            },
            Event::JobPriorityUpdated {
                job_key,
                instance_key,
                priority,
                operation_reference: _,
            } => Event::JobPriorityUpdated {
                job_key,
                instance_key,
                priority,
                operation_reference: self.operation_reference,
            },
            Event::JobTimeoutUpdated {
                job_key,
                instance_key,
                deadline,
                operation_reference: _,
            } => Event::JobTimeoutUpdated {
                job_key,
                instance_key,
                deadline,
                operation_reference: self.operation_reference,
            },
            Event::IncidentResolved {
                incident_key,
                instance_key,
                job_key,
                resolved_at,
                operation_reference: _,
            } => Event::IncidentResolved {
                incident_key,
                instance_key,
                job_key,
                resolved_at,
                operation_reference: self.operation_reference,
            },
            Event::MessageSubscriptionClosing {
                subscription_key,
                instance_key,
                element_instance_key,
                element_id,
                message_name,
                correlation_key,
                delivery_key: 0,
            } => Event::MessageSubscriptionClosing {
                subscription_key,
                instance_key,
                element_instance_key,
                element_id,
                message_name,
                correlation_key,
                delivery_key,
            },
            other => other,
        }
    }

    /// [`Self::emit`] for an already-normalised record: applies it and runs
    /// its side effects (agent-history settlement, agent cleanup, lock
    /// release).
    fn emit_normalized(&mut self, log: &mut Vec<Event>, event: Event) {
        let resolution = match &event {
            Event::JobCompleted {
                job_key,
                instance_key,
                ..
            } => Some((
                *instance_key,
                *job_key,
                self.state
                    .jobs
                    .get(job_key)
                    .and_then(|job| job.lease_token.clone())
                    .unwrap_or_default(),
                true,
            )),
            Event::JobCanceled {
                job_key,
                instance_key,
                ..
            }
            | Event::JobErrorThrown {
                job_key,
                instance_key,
                ..
            } => Some((*instance_key, *job_key, String::new(), false)),
            _ => None,
        };
        if let Event::ProcessInstanceCompleted { instance_key }
        | Event::ProcessInstanceTerminated { instance_key, .. } = &event
        {
            self.cleanup_agent_instances(log, *instance_key);
        }
        // #3611: the variable records a staged-output commit applies (its
        // own generation only), decoded once for the effects below.
        let committed = match &event {
            Event::SignalOutputCommitted {
                subscription_key,
                signal_key,
                ..
            } => self
                .state
                .staged_signal_outputs
                .get(subscription_key)
                .filter(|s| s.signal_key == *signal_key)
                .and_then(|s| state::staged_output::decode(&s.tokens))
                .map(|records| (*subscription_key, records)),
            _ => None,
        };
        if self.track_dirty_vars {
            match &event {
                Event::ProcessInstanceCreated { instance_key, .. }
                | Event::VariablesUpdated { instance_key, .. } => {
                    self.dirty_vars.insert(*instance_key);
                    self.forgotten_vars.remove(instance_key);
                }
                // A terminal instance drops its variables in `state::apply`
                // (ADR 0012). Mirror that in the durable store: forget the
                // payload so a snapshot taken before exporter-driven eviction
                // cannot resurrect it on recovery. Ordering is deliberate — this
                // wins over any dirty mark from the same command's earlier
                // `VariablesUpdated` (e.g. job-output merge then completion).
                // #3611: a commit applies its staged root writes here.
                Event::SignalOutputCommitted { instance_key, .. }
                    if committed.as_ref().is_some_and(|(_, records)| {
                        records
                            .iter()
                            .any(|r| matches!(r, Event::VariablesUpdated { .. }))
                    }) =>
                {
                    self.dirty_vars.insert(*instance_key);
                    self.forgotten_vars.remove(instance_key);
                }
                Event::ProcessInstanceCompleted { instance_key }
                | Event::ProcessInstanceTerminated { instance_key, .. } => {
                    self.dirty_vars.remove(instance_key);
                    self.forgotten_vars.insert(*instance_key);
                }
                _ => {}
            }
        }
        if let Some((subscription_key, records)) = committed {
            self.committed_signal_outputs
                .insert(subscription_key, records);
        }
        // Before the reducer drops the payload (ADR 0012); an `Arc` bump.
        if self.track_ended_vars {
            if let Event::ProcessInstanceCompleted { instance_key }
            | Event::ProcessInstanceTerminated { instance_key, .. } = &event
            {
                if let Some(instance) = self.state.instances.get(instance_key) {
                    let mut ancestors = Vec::new();
                    let mut parent = instance.parent_process_instance_key;
                    while let Some(key) = parent {
                        ancestors.push(key);
                        parent = self
                            .state
                            .instances
                            .get(&key)
                            .and_then(|i| i.parent_process_instance_key);
                    }
                    self.ended_vars.push(super::EndedInstance {
                        instance_key: *instance_key,
                        ancestors,
                        completed: matches!(event, Event::ProcessInstanceCompleted { .. }),
                        variables: (!instance.variables_spilled)
                            .then(|| std::sync::Arc::clone(&instance.variables)),
                    });
                }
            }
        }
        let ended = event.terminal_instance_key();
        self.note_drain_candidate(&event, resolution.as_ref().map(|r| r.1));
        let verify_spill_index = self.spill_index_test_baseline();
        let scope_watch = self.scope_watch_before(&event);
        let scope_plans = self.scope_plans_before(&event);
        self.stranded_before_apply(&event);
        state::apply(&mut self.state, &event);
        if let Some(before) = scope_watch {
            self.scope_watch_after(before);
        }
        if let Some(before) = scope_plans {
            self.scope_plans_after(before, &event);
        }
        self.spill_index
            .note_event(&event, self.state.instances.len());
        if verify_spill_index {
            self.refresh_spill_index();
        }
        self.stranded_after_apply(&event);
        log.push(event);
        if let Some(instance_key) = ended {
            self.release_message_start_lock_of(log, instance_key);
        }
        if let Some((instance_key, job_key, lease, commit)) = resolution {
            self.settle_job_history(log, instance_key, job_key, &lease, commit);
        }
    }

    /// Marks the element instance an incident resolution or a job settlement
    /// acts on as a drain candidate (#3562). The drain sweep skips a
    /// sub-process parked on an incident or hosting a job, so lifting either
    /// can make it newly drained without any scope change the watch observes.
    fn note_drain_candidate(&mut self, event: &Event, settled_job: Option<Key>) {
        // A resumed instance was skipped by every sweep while suspended, so
        // anything drained meanwhile was never swept: fall back to the full
        // scan for it in this window.
        if let Event::ProcessInstanceResumed { instance_key } = event {
            self.drain_watch.untrack(*instance_key);
            return;
        }
        if let Event::FanoutContinuationCleared { key, .. } = event {
            if let Some(state::FanoutContinuation::ScopeTeardown { instance_key, .. }) =
                self.state.pending_fanouts.get(key)
            {
                self.drain_watch.release_counts(*instance_key);
            }
            return;
        }
        let target = match (event, settled_job) {
            (
                Event::IncidentResolved {
                    incident_key,
                    instance_key,
                    ..
                },
                _,
            ) => self
                .state
                .incidents
                .get(incident_key)
                .map(|i| (*instance_key, i.element_instance_key)),
            (_, Some(job_key)) => self
                .state
                .jobs
                .get(&job_key)
                .map(|j| (j.instance_key, j.element_instance_key)),
            _ => None,
        };
        if let Some((instance_key, element_instance_key)) = target {
            self.drain_watch.note(instance_key, element_instance_key);
        }
    }

    pub(super) fn apply_activation_plan(&mut self, log: &mut Vec<Event>, plan: ActivationPlan) {
        let ActivationPlan {
            job_keys,
            worker,
            timeout,
            now,
            options,
            durable,
        } = plan;
        let mut seen = std::collections::BTreeSet::new();
        for job_key in job_keys {
            if !seen.insert(job_key) {
                continue;
            }
            let Some(job) = self.state.jobs.get(&job_key) else {
                continue;
            };
            let activatable = (job.state == state::JobState::Created
                && job_backoff_elapsed(job, now))
                || (job.state == state::JobState::Activated
                    && !self.job_requires_durable_activation(job_key));
            if !activatable || (!options.with_lease && job.lease_token.is_some()) {
                continue;
            }
            let instance_key = job.instance_key;
            // A suspended instance makes no progress: none of its jobs activate
            // until it is resumed (Camunda parity).
            if self.element_is_halted(instance_key, job.element_instance_key) {
                continue;
            }
            // Interrupted work under a deferred boundary is never leased
            // (#3464); the same rule as selection.
            if self.job_frozen_by_deferred_boundary(job) {
                continue;
            }
            // Consuming replicated keys makes issuance deterministic. Replay
            // restores this reservation through Event::max_key.
            let lease_token = options
                .with_lease
                .then(|| crate::lease::issue(self.mint_key()));
            self.emit(
                log,
                Event::JobActivated {
                    job_key,
                    instance_key,
                    durable,
                    worker: worker.clone(),
                    deadline: now.saturating_add(timeout),
                    activated_at: Some(now),
                    fetch_variables: options.fetch_variables.clone(),
                    lease_token,
                },
            );
        }
    }
}

/// See [`Engine::emit_pending_correlation_ack`] (#1874).
#[derive(Debug, Clone)]
pub(super) struct PendingCorrelationAck {
    pub(super) subscription_key: Key,
    pub(super) message_key: Key,
    pub(super) instance_key: Key,
    pub(super) target_partition: u64,
    pub(super) delivery_key: Key,
}

pub(super) struct ActivationPlan {
    job_keys: Vec<Key>,
    worker: String,
    timeout: u64,
    now: u64,
    options: crate::JobActivationOptions,
    durable: bool,
}

/// One due timer awaiting its fire in a `TriggerTimers` batch (#1712).
#[derive(Clone, Copy, Debug)]
pub(super) enum PendingTimerFire {
    /// An in-instance timer (catch, boundary, event sub-process start).
    Timer(Key),
    /// A process-level start timer.
    Start(Key),
}

/// Whether a partition-0 delivery whose publication expires at the absolute
/// `deadline` (if the buffering partition fixed one) is too late at `now`
/// (#1943 review). Pure and total.
pub(super) fn delivery_expired(deadline: Option<u64>, now: u64) -> bool {
    match deadline {
        Some(d) => d <= now,
        None => false,
    }
}

/// The deadline a partition-0 delivery record keeps: the buffering
/// partition's absolute `deadline` when the delivery carries one (never
/// extended past it), else `now + time_to_live`. Pure and total.
pub(super) fn delivery_deadline(deadline: Option<u64>, now: u64, time_to_live: u64) -> u64 {
    let local = now.saturating_add(time_to_live);
    match deadline {
        Some(d) if d < local => d,
        _ => local,
    }
}

/// Marker that precedes the existing publication's key in the
/// [`EngineError::MessageAlreadyExists`] message. A host that receives the
/// rejection only as text (a replicated apply, a peer reply) reads the key back
/// with [`message_already_exists_key`], the one parser for this format.
pub(super) const MESSAGE_KEY_MARKER: &str = " (message key ";

/// The existing publication's key carried by a rendered
/// [`EngineError::MessageAlreadyExists`] message (#1943), or `None` when
/// `message` is not one.
pub fn message_already_exists_key(message: &str) -> Option<Key> {
    let (_, rest) = message.rsplit_once(MESSAGE_KEY_MARKER)?;
    rest.strip_suffix(')')?.parse().ok()
}

/// Marker that precedes the existing publication's remaining time-to-live in
/// the [`EngineError::MessageAlreadyExists`] message (#1943 review).
pub(super) const MESSAGE_REMAINING_TTL_MARKER: &str = ", remaining time to live ";

/// The existing publication's remaining time-to-live (ms) carried by a
/// rendered [`EngineError::MessageAlreadyExists`] message, or `None` when
/// `message` is not one (or was rendered by a build that did not carry it).
/// The one parser for this format.
pub fn message_already_exists_remaining_ttl(message: &str) -> Option<u64> {
    message_already_exists_key(message)?;
    let (head, _) = message.rsplit_once(MESSAGE_KEY_MARKER)?;
    let (_, rest) = head.rsplit_once(MESSAGE_REMAINING_TTL_MARKER)?;
    rest.strip_suffix("ms")?.parse().ok()
}

/// Marker that precedes the existing publication's absolute expiry in the
/// [`EngineError::MessageAlreadyExists`] message (#1943 review).
pub(super) const MESSAGE_DEADLINE_MARKER: &str = ", expires at ";

/// The existing publication's absolute expiry (engine clock, ms) carried by a
/// rendered [`EngineError::MessageAlreadyExists`] message, or `None` when
/// `message` is not one (or was rendered by a build that did not carry it).
/// The one parser for this format.
pub fn message_already_exists_deadline(message: &str) -> Option<u64> {
    message_already_exists_remaining_ttl(message)?;
    let (head, _) = message.rsplit_once(MESSAGE_KEY_MARKER)?;
    let (head, _) = head.rsplit_once(MESSAGE_REMAINING_TTL_MARKER)?;
    let (_, rest) = head.rsplit_once(MESSAGE_DEADLINE_MARKER)?;
    rest.parse().ok()
}

/// Marker that heads a rendered [`EngineError::MessageRetryMismatch`]
/// message, so a host receiving it only as text (a replicated apply, a peer
/// reply) can tell it from a duplicate: see [`message_retry_mismatch_field`].
pub(super) const MESSAGE_RETRY_MISMATCH_MARKER: &str = "message retry mismatch: ";

/// Separates the differing field from the rest of a rendered
/// [`EngineError::MessageRetryMismatch`] message.
pub(super) const MESSAGE_RETRY_MISMATCH_FIELD: &str = " with a different ";

/// The differing field (`variables` / `timeToLive`) of a rendered
/// [`EngineError::MessageRetryMismatch`] message (#1943), or `None` when
/// `message` is not one. The one parser for that format.
pub fn message_retry_mismatch_field(message: &str) -> Option<&str> {
    let rest = message.strip_prefix(MESSAGE_RETRY_MISMATCH_MARKER)?;
    let (_, field) = rest.rsplit_once(MESSAGE_RETRY_MISMATCH_FIELD)?;
    Some(field)
}

/// Whether `definition` declares a process-level (root) conditional start
/// event — the definitions a [`Command::EvaluateConditionalStartEvents`] can
/// trigger.
pub(super) fn has_conditional_start(definition: &ProcessDefinition) -> bool {
    definition
        .elements
        .values()
        .any(|e| e.parent.is_none() && matches!(e.kind, ElementKind::ConditionalStartEvent { .. }))
}

/// Element classes this migration phase does not remap yet, mirroring Zeebe's
/// "not supported yet" migration rejections. Returns `Some(reason)` when a
/// migration touching an active element (or armed boundary runtime) of this kind
/// must be rejected with [`EngineError::UnsupportedMigration`].
pub(super) fn unsupported_migration_reason(
    _kind: &crate::model::ElementKind,
) -> Option<&'static str> {
    // Every element class Zeebe migrates is supported; extend here when a new
    // non-migratable kind appears.
    None
}

/// Whether a job's Camunda 8 v2 `retryBackOff` (#933) has elapsed at `now`:
/// true when no backoff is pending or its instant has been reached.
pub(super) fn job_backoff_elapsed(job: &state::Job, now: u64) -> bool {
    job.retry_backoff_until.is_none_or(|until| until <= now)
}

/// Whether a root-level conditional start condition holds (#932). A condition
/// that errors or is non-boolean is simply not satisfied — the same
/// wait-until reading the conditional catch event applies. The single
/// evaluation site for both the fence pre-check (#2279) and the start loop.
/// Whether `definition` has a root conditional start event whose condition
/// holds for `variables` — a definition the evaluation would start.
pub(super) fn conditional_start_matches(
    definition: &ProcessDefinition,
    variables: &BTreeMap<String, Value>,
) -> bool {
    definition.elements.values().any(|e| {
        e.parent.is_none()
            && matches!(&e.kind, ElementKind::ConditionalStartEvent { condition }
                if conditional_start_holds(condition, variables))
    })
}

fn conditional_start_holds(condition: &str, variables: &BTreeMap<String, Value>) -> bool {
    matches!(crate::feel::eval_bool(condition, variables), Ok(true))
}

/// Prepends the command's caller attribution (#2700) to its output: the one
/// place the lead record is built, shared by every attributed apply path.
/// No caller, or no output, leaves `events` untouched.
pub(crate) fn attribute_caller(
    events: Vec<Event>,
    command_kind: &str,
    caller: Option<&crate::CallerClaims>,
) -> Vec<Event> {
    match caller {
        Some(caller) if !events.is_empty() => {
            let mut out = Vec::with_capacity(events.len() + 1);
            out.push(Event::CallerAttributed {
                command: command_kind.to_string(),
                caller: caller.clone(),
                records: u64::try_from(events.len()).unwrap_or(u64::MAX),
            });
            out.extend(events);
            out
        }
        _ => events,
    }
}

/// The distribution revision a recipient-side configuration COPY journals
/// (#3606); `0` for an authoritative write, a legacy (unrevisioned) copy or
/// any other record. Only copies are journal-fenced here: partition 0's
/// authoritative writes keep the previous release's event shape (its journal
/// is fenced by `DistributionAcknowledged`), while a recipient partition
/// never journals an acknowledgement and so needs its own fence.
fn config_copy_revision_of(event: &Event) -> u64 {
    match event {
        Event::ClusterVariableCreated {
            revision,
            distributed: true,
            ..
        }
        | Event::ClusterVariableUpdated {
            revision,
            distributed: true,
            ..
        }
        | Event::ClusterVariableDeleted {
            revision,
            distributed: true,
            ..
        }
        | Event::GlobalTaskListenerCreated {
            revision,
            distributed: true,
            ..
        }
        | Event::GlobalTaskListenerUpdated {
            revision,
            distributed: true,
            ..
        }
        | Event::GlobalTaskListenerDeleted {
            revision,
            distributed: true,
            ..
        } => *revision,
        _ => 0,
    }
}

/// The `(revision, distributed)` a configuration lifecycle record journals
/// (#3733): as decided under the ordered-distribution semantics, or — for an
/// unmarked entry — the previous release's record (`0`, `false`: no
/// revision, no pending distribution, and no `distributed` field), so an
/// entry an older leader wrote journals the same bytes on every replica.
fn config_record_stamp(ordered: bool, revision: u64, distributed: bool) -> (u64, bool) {
    if ordered {
        (revision, distributed)
    } else {
        (0, false)
    }
}

/// The revision an authoritative partition-0 write is stamped with (#3606):
/// the next after `last`, saturating at `u64::MAX` (unreachable in practice;
/// a saturated write then reuses the top revision rather than failing).
fn authoritative_revision(last: u64) -> u64 {
    distribution_guard::next_revision(last).unwrap_or(u64::MAX)
}
