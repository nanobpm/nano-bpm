//! Agent-instance lifecycle: create/update/complete commands, ownership lookups and pending agent-history bookkeeping.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use super::{Engine, EngineError};
use crate::event::Event;
use crate::state::{self, Key};

impl Engine {
    /// Locate the AgentInstance identified by `agent_instance_key`, returning a
    /// reference. Agent instances live inside their owning
    /// [`crate::state::ProcessInstance::agent_instances`]; the
    /// [`crate::state::State::agent_instance_owners`] index resolves the owner
    /// in `O(log n)` (#3123: `PATCH /v2/agent-instances/{key}` scanned every
    /// resident instance per call). A hit is validated against `instances`; only
    /// an index miss (an unknown key, or a writer that bypassed the index) falls
    /// back to the full scan, so the answer is always that of the scan.
    pub(super) fn find_agent_instance(
        &self,
        agent_instance_key: Key,
    ) -> Option<&crate::agent::AgentInstance> {
        let indexed = self
            .state
            .agent_instance_owners
            .get(&agent_instance_key)
            .and_then(|pi| self.state.instances.get(pi))
            .and_then(|inst| inst.agent_instances.get(&agent_instance_key));
        if indexed.is_some() {
            return indexed;
        }
        scan_guard::note_full_scan();
        self.state
            .instances
            .values()
            .find_map(|inst| inst.agent_instances.get(&agent_instance_key))
    }

    /// The authoritative ownership tuple `(element_id, process_instance_key)` of
    /// the agent instance identified by `agent_instance_key`, or `None` when no
    /// such instance is live. The 8.10 `PATCH /agent-instances/{key}` REST
    /// request carries neither field, yet [`crate::Command::UpdateAgentInstance`]
    /// asserts them for its ownership guard; the gateway resolves them here — on
    /// the engine thread, against the primary state — so the update is never
    /// built from an eventually-consistent read-model row.
    pub fn agent_instance_ownership(
        &self,
        agent_instance_key: Key,
    ) -> Option<(crate::model::ElementId, Key)> {
        self.find_agent_instance(agent_instance_key)
            .map(|inst| (inst.element_id.clone(), inst.process_instance_key))
    }

    /// Resolve an `element_instance_key` to its owning process-instance key and
    /// element id **only when it is active** (present in that instance's `active`
    /// map). Returns `None` for an unknown or already-completed element instance.
    /// The AgentInstance CREATE/UPDATE processors use this to enforce the
    /// "active element instance" precondition.
    pub(super) fn resolve_active_element_instance(
        &self,
        element_instance_key: Key,
    ) -> Option<(Key, crate::model::ElementId)> {
        scan_guard::note_full_scan();
        self.state.instances.iter().find_map(|(pi_key, inst)| {
            inst.active
                .get(&element_instance_key)
                .map(|element_id| (*pi_key, element_id.clone()))
        })
    }

    /// The agent instance (if any) that already owns `element_instance_key` —
    /// i.e. lists it in `element_instance_keys`. Used by the UPDATE processor to
    /// detect a *conflicting* instance before it links a re-entry key.
    pub(super) fn owning_agent_instance(&self, element_instance_key: Key) -> Option<Key> {
        scan_guard::note_full_scan();
        self.state.instances.values().find_map(|inst| {
            inst.agent_instances.values().find_map(|ai| {
                ai.element_instance_keys
                    .contains(&element_instance_key)
                    .then_some(ai.agent_instance_key)
            })
        })
    }

    /// [`Self::resolve_active_element_instance`] with a hint: the process
    /// instance expected to hold `element_instance_key` is probed first, so the
    /// common case is one map lookup (#3123). Element-instance keys are minted
    /// uniquely, so a hit in the hinted instance is exactly the scan's answer;
    /// a miss falls back to the scan, preserving the rejection it decides.
    pub(super) fn resolve_active_element_instance_near(
        &self,
        hint: Key,
        element_instance_key: Key,
    ) -> Option<(Key, crate::model::ElementId)> {
        if let Some(element_id) = self
            .state
            .instances
            .get(&hint)
            .and_then(|inst| inst.active.get(&element_instance_key))
        {
            return Some((hint, element_id.clone()));
        }
        self.resolve_active_element_instance(element_instance_key)
    }

    /// [`Self::owning_agent_instance`] restricted to the agent instances of
    /// `process_instance_key` (#3123). Exact whenever `element_instance_key` is
    /// active in that instance: an agent instance only ever links element
    /// instances resolved active in its own process instance (CREATE and UPDATE
    /// both check it), so no other instance can own the key.
    fn owning_agent_instance_in(
        &self,
        process_instance_key: Key,
        element_instance_key: Key,
    ) -> Option<Key> {
        self.state
            .instances
            .get(&process_instance_key)?
            .agent_instances
            .values()
            .find_map(|ai| {
                ai.element_instance_keys
                    .contains(&element_instance_key)
                    .then_some(ai.agent_instance_key)
            })
    }

    /// Whether `element_instance_key` (of `process_instance_key`) has an
    /// ACTIVATED job, read through `jobs_by_instance` rather than every job in
    /// the system (#3123). A job's `instance_key` is the process instance of its
    /// element instance, so the per-instance set holds every candidate.
    fn element_has_activated_job(
        &self,
        process_instance_key: Key,
        element_instance_key: Key,
    ) -> bool {
        self.state
            .jobs_by_instance
            .get(&process_instance_key)
            .into_iter()
            .flatten()
            .filter_map(|key| self.state.jobs.get(key))
            .any(|job| {
                job.element_instance_key == element_instance_key
                    && job.state == state::JobState::Activated
            })
    }

    /// Validate the job context an agent's
    /// `CreateAgentInstance` / `UpdateAgentInstance` carries — the nano-bpm analog
    /// of Camunda's `AgentHistoryBatchBehavior.validateJobContext`
    /// (#1099/#1106), reproducing its exact rule order and rejection kinds:
    ///
    /// - **No job supplied** (`job_key == 0`, nano's sentinel for the absent
    ///   `jobKey`): allowed only when there is **no** history (`!has_history`);
    ///   once a batch is attached the job becomes required
    ///   ([`EngineError::AgentInstanceJobRequiredForHistory`], 400 —
    ///   `jobKey == -1` short-circuit in Camunda).
    /// - The job must be **ACTIVATED** (unknown or non-activated →
    ///   [`EngineError::AgentInstanceJobNotActive`], 404).
    /// - **Conditional lease check** (Camunda's `hasLeaseToken()` gate): a job
    ///   carrying a lease token must match `job_lease`
    ///   ([`EngineError::AgentInstanceJobLeaseMismatch`], 404); a *lease-less*
    ///   job (`lease_token == None`) skips the comparison entirely.
    /// - The job must belong to `element_instance_key`
    ///   ([`EngineError::AgentInstanceJobElementMismatch`], 400).
    ///
    /// The lease "token" is the job's per-activation **staleness handle**
    /// ([`state::Job::lease_token`], distinct from `deadline`) — the value an
    /// activation response returns to the worker and which it echoes back as
    /// `job_lease`. Comparisons use opaque strings; only persisted legacy frames
    /// accept numeric tokens through the compatibility decoder.
    pub(super) fn validate_agent_job_context(
        &self,
        element_instance_key: Key,
        job_key: Key,
        job_lease: &str,
        has_history: bool,
    ) -> Result<(), EngineError> {
        // No job supplied: only permitted when no history batch is attached.
        if job_key == 0 {
            if has_history {
                return Err(EngineError::AgentInstanceJobRequiredForHistory {
                    element_instance_key,
                });
            }
            return Ok(());
        }
        // The job must be a currently-activated job.
        let job = match self.state.jobs.get(&job_key) {
            Some(job) if job.state == state::JobState::Activated => job,
            _ => {
                return Err(EngineError::AgentInstanceJobNotActive {
                    element_instance_key,
                    job_key,
                });
            }
        };
        // Conditional lease comparison (Camunda `hasLeaseToken()`): a lease-less
        // activation carries no token and skips this check.
        if let Some(token) = job.lease_token.as_deref() {
            if token != job_lease {
                return Err(EngineError::AgentInstanceJobLeaseMismatch {
                    element_instance_key,
                    job_key,
                });
            }
        }
        // The job must belong to the requested element instance.
        if job.element_instance_key != element_instance_key {
            return Err(EngineError::AgentInstanceJobElementMismatch {
                job_key,
                job_element_instance_key: job.element_instance_key,
                element_instance_key,
            });
        }
        Ok(())
    }

    /// Process a `Command::CreateAgentInstance` (Camunda `AgentInstanceIntent.CREATE`,
    /// stable/8.10). The referenced `element_instance_key` must be an **active**
    /// job-worker element bearing a `zeebe:agentDefinition` marker, including
    /// job-backed ad-hoc containers. A service task without the marker is rejected as
    /// missing an agentDefinition, and any other element kind is not eligible.
    ///
    /// There is no activation-time record: the worker registers it here.
    /// Supplied `job_key`/`job_lease` must reference that element's **ACTIVATED** job
    /// with a matching lease token and `elementInstanceKey`
    /// ([`Self::validate_agent_job_context`]); otherwise the CREATE is rejected.
    /// History requires job attribution; history-free registration may omit it.
    /// A repeat CREATE conflicts. History-bearing registration derives definition
    /// and limits from CONFIGURATION, then records pending history.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn process_create_agent_instance(
        &mut self,
        log: &mut Vec<Event>,
        element_instance_key: Key,
        job_key: Key,
        job_lease: String,
        definition: crate::agent::AgentDefinition,
        limits: Option<crate::agent::AgentInstanceLimits>,
        mut history: Vec<crate::agent::AgentHistoryTurn>,
    ) -> Result<(), EngineError> {
        // 1. The element instance must be active.
        let (process_instance_key, element_id) = self
            .resolve_active_element_instance(element_instance_key)
            .ok_or(EngineError::AgentInstanceElementInstanceInactive {
                element_instance_key,
            })?;
        if let Some(agent_instance_key) = self.owning_agent_instance(element_instance_key) {
            return Err(EngineError::AgentInstanceAlreadyExists {
                element_instance_key,
                agent_instance_key,
            });
        }
        // 2. Its element must be agent-eligible and carry an agentDefinition.
        let agent_type =
            self.agent_type_for_element(process_instance_key, &element_id, element_instance_key)?;
        // 2a. Every supplied job is validated; history requires attribution.
        // History-free jobless registration follows Camunda's short-circuit.
        self.validate_agent_job_context(
            element_instance_key,
            job_key,
            &job_lease,
            !history.is_empty(),
        )?;
        Self::validate_agent_history(&history, true)?;
        for turn in &mut history {
            turn.job_key = job_key;
            turn.job_lease = job_lease.clone();
        }
        let agent_instance_key = self.mint_key();
        let root_process_instance_key = self.root_process_instance_key(process_instance_key);
        let (bpmn_process_id, process_definition_key, process_definition_version) = self
            .state
            .instances
            .get(&process_instance_key)
            .map(|inst| {
                let version = self
                    .state
                    .process_versions
                    .get(&inst.process_definition_key)
                    .map(|d| d.version)
                    .unwrap_or(0);
                (
                    inst.process_id.clone(),
                    inst.process_definition_key,
                    version,
                )
            })
            .unwrap_or_default();
        let mut agent_instance = crate::agent::AgentInstance {
            agent_instance_key,
            agent_definition_key: 0,
            element_instance_key,
            element_instance_keys: vec![element_instance_key],
            element_id: element_id.clone(),
            process_instance_key,
            root_process_instance_key,
            bpmn_process_id,
            process_definition_key,
            process_definition_version,
            process_definition_version_tag: None,
            tenant_id: crate::DEFAULT_TENANT.to_string(),
            agent_type,
            status: crate::agent::AgentInstanceStatus::Initializing,
            definition: if history.is_empty() {
                definition
            } else {
                Default::default()
            },
            limits: if history.is_empty() {
                limits.unwrap_or_default()
            } else {
                Default::default()
            },
            metrics: Default::default(),
            tools: Vec::new(),
            // Refresh attribution after reactivation rather than retaining a stale lease.
            job_key,
            job_lease,
            created_at: self.now,
            last_updated_at: self.now,
            completed_at: 0,
        };
        self.apply_history_changes(&mut agent_instance, &history, true);
        self.emit(
            log,
            Event::AgentInstanceCreated {
                instance_key: process_instance_key,
                agent_instance,
            },
        );
        // History stays pending until the attributed job resolves.
        if !history.is_empty() {
            let created = self.append_agent_history(agent_instance_key, history);
            log.extend(created);
        }
        Ok(())
    }

    /// Process a `Command::UpdateAgentInstance` (Camunda `AgentInstanceIntent.UPDATE`,
    /// stable/8.10). Validates that the instance exists, the asserted
    /// element/process instance matches, the referenced element instance is
    /// active and not owned by a *different* agent instance, and that the target
    /// `status` (if any) is an **active** state (`COMPLETED` is not settable via
    /// UPDATE). Enforces a single active writer, records history-derived metrics,
    /// and defers configuration changes until the attributed job commits.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn process_update_agent_instance(
        &mut self,
        log: &mut Vec<Event>,
        agent_instance_key: Key,
        element_instance_key: Key,
        element_id: crate::model::ElementId,
        process_instance_key: Key,
        job_key: Key,
        job_lease: String,
        status: Option<crate::agent::AgentInstanceStatus>,
        metrics: crate::agent::AgentInstanceMetricsDelta,
        tools: Option<Vec<crate::agent::AgentTool>>,
        mut history: Vec<crate::agent::AgentHistoryTurn>,
    ) -> Result<(), EngineError> {
        // 1. The instance must exist.
        let mut updated = self
            .find_agent_instance(agent_instance_key)
            .cloned()
            .ok_or(EngineError::AgentInstanceNotFound { agent_instance_key })?;
        // 2. The asserted ownership (element id + process instance) must match.
        if updated.element_id != element_id || updated.process_instance_key != process_instance_key
        {
            return Err(EngineError::AgentInstanceOwnershipMismatch { agent_instance_key });
        }
        // The actual element and process ownership precede association conflicts
        // and the job gate, including when the command proposes a re-entry key.
        let (active_pi, active_element_id) = self
            .resolve_active_element_instance_near(
                updated.process_instance_key,
                element_instance_key,
            )
            .ok_or(EngineError::AgentInstanceElementInstanceInactive {
                element_instance_key,
            })?;
        if active_element_id != updated.element_id || active_pi != updated.process_instance_key {
            return Err(EngineError::AgentInstanceOwnershipMismatch { agent_instance_key });
        }
        // 4. No conflicting instance: the element instance may only be owned by
        //    this agent instance (or be a fresh re-entry key owned by none).
        //    `element_instance_key` is active in `active_pi` (checked above), so
        //    only that instance's agent instances can own it.
        if let Some(owner) = self.owning_agent_instance_in(active_pi, element_instance_key) {
            if owner != agent_instance_key {
                return Err(EngineError::AgentInstanceConflict {
                    agent_instance_key,
                    element_instance_key,
                    conflicting_agent_instance_key: owner,
                });
            }
        }
        if updated.element_instance_key != element_instance_key
            && self.element_has_activated_job(
                updated.process_instance_key,
                updated.element_instance_key,
            )
        {
            return Err(EngineError::AgentInstanceActiveWriter {
                agent_instance_key,
                element_instance_key: updated.element_instance_key,
            });
        }
        self.validate_agent_job_context(
            element_instance_key,
            job_key,
            &job_lease,
            !history.is_empty(),
        )?;
        Self::validate_agent_history(&history, false)?;
        if !history.is_empty()
            && (metrics != crate::agent::AgentInstanceMetricsDelta::default() || tools.is_some())
        {
            return Err(EngineError::AgentHistoryInvalid {
                reason: "history-bearing UPDATE permits only status at request level".to_string(),
            });
        }
        if [
            metrics.input_tokens,
            metrics.output_tokens,
            metrics.model_calls,
            metrics.tool_calls,
        ]
        .iter()
        .any(|value| *value < -1)
        {
            return Err(EngineError::AgentHistoryInvalid {
                reason: "metric deltas must be -1 or nonnegative".to_string(),
            });
        }
        for turn in &mut history {
            turn.job_key = job_key;
            turn.job_lease = job_lease.clone();
        }
        // 5. The target status (if any) must be an active state.
        if let Some(target) = status {
            if !target.is_active()
                || (target == crate::agent::AgentInstanceStatus::Initializing
                    && updated.status != crate::agent::AgentInstanceStatus::Initializing)
            {
                return Err(EngineError::AgentInstanceStatusNotSettable {
                    agent_instance_key,
                    status: target,
                });
            }
        }
        // Legacy internal history-free deltas remain supported; REST derives metrics from history.
        let new_metrics = updated.metrics.with_delta(&metrics);
        // 7. Apply: status, metrics, tools, re-entry link, timestamp.
        if let Some(target) = status {
            updated.status = target;
        }
        updated.metrics = new_metrics;
        self.apply_history_changes(&mut updated, &history, false);
        if let Some(new_tools) = tools {
            updated.tools = new_tools;
        }
        // A supplied job was lease-validated (step 1a), so
        // record the freshly-proven attribution on the snapshot rather than
        // leaving a stale lease token — a later update keyed off the snapshot's
        // lease would otherwise be wrongly rejected by `validate_agent_job_context`.
        if job_key != 0 {
            updated.job_key = job_key;
            updated.job_lease = job_lease;
        }
        if !updated
            .element_instance_keys
            .contains(&element_instance_key)
        {
            updated.element_instance_keys.push(element_instance_key);
        }
        updated.element_instance_key = element_instance_key;
        updated.last_updated_at = self.now;
        let instance_key = updated.process_instance_key;
        self.emit(
            log,
            Event::AgentInstanceUpdated {
                instance_key,
                agent_instance: updated,
            },
        );
        // History stays pending until the attributed job resolves.
        if !history.is_empty() {
            let created = self.append_agent_history(agent_instance_key, history);
            log.extend(created);
        }
        Ok(())
    }

    /// Legacy embedded per-agent completion. The canonical lifecycle completes
    /// agents during process cleanup, while history resolves with its job.
    pub(super) fn process_complete_agent_instance(
        &mut self,
        log: &mut Vec<Event>,
        agent_instance_key: Key,
    ) -> Result<(), EngineError> {
        let mut completed = self
            .find_agent_instance(agent_instance_key)
            .cloned()
            .ok_or(EngineError::AgentInstanceNotFound { agent_instance_key })?;
        if !completed.status.is_active() {
            return Err(EngineError::AgentInstanceAlreadyCompleted { agent_instance_key });
        }
        completed.status = crate::agent::AgentInstanceStatus::Completed;
        completed.completed_at = self.now;
        completed.last_updated_at = self.now;
        let instance_key = completed.process_instance_key;
        self.emit(
            log,
            Event::AgentInstanceCompleted {
                instance_key,
                agent_instance: completed,
            },
        );
        Ok(())
    }

    /// Append a batch of AgentHistory turns to `agent_instance_key`'s
    /// append-only turn log (Camunda 8.10 AgentHistory, slice S2). Each turn is
    /// materialised into its own [`crate::agent::AgentHistoryRecord`] with a
    /// freshly-minted, monotonic `agent_history_key` and `commit_status`
    /// PENDING, emitted as an [`Event::AgentHistoryCreated`]. The
    /// instance-derived context (element/process/root instance keys, bpmn
    /// process id, process-definition key, tenant) is copied from the owning
    /// AgentInstance; an unknown `agent_instance_key` yields no events.
    ///
    /// **Idempotent retry dedup.** A turn carrying a `historyItemId` that
    /// matches an already-recorded, non-discarded turn for this agent instance
    /// — whether recorded by a prior batch or earlier in *this* batch — is an
    /// idempotent retry: no new record is materialised and instead an
    /// [`Event::AgentHistoryDeduplicated`] naming the original turn's
    /// `agent_history_key` is emitted. Turns without a `historyItemId` (or with
    /// an empty one) cannot be correlated and always materialise a fresh record.
    /// This is what lets the API echo back `isDuplicate=true` with the original
    /// key while creating no duplicate AGENT_HISTORY record.
    ///
    /// This is the internal behavior the S3 CREATE/UPDATE processors invoke to
    /// apply a `history[]` batch. It emits (and applies) the events and returns
    /// them so the caller folds them into its command result.
    pub(crate) fn append_agent_history(
        &mut self,
        agent_instance_key: Key,
        turns: Vec<crate::agent::AgentHistoryTurn>,
    ) -> Vec<Event> {
        let mut log = Vec::new();
        // Copy the instance-derived context up front, releasing the immutable
        // borrow before we mint keys / emit (both need `&mut self`).
        let base = match self.find_agent_instance(agent_instance_key) {
            Some(ai) => AgentHistoryBase {
                instance_key: ai.process_instance_key,
                element_instance_key: ai.element_instance_key,
                process_instance_key: ai.process_instance_key,
                root_process_instance_key: ai.root_process_instance_key,
                bpmn_process_id: ai.bpmn_process_id.clone(),
                process_definition_key: ai.process_definition_key,
                tenant_id: ai.tenant_id.clone(),
            },
            None => return log,
        };
        for turn in turns {
            // Idempotent dedup by `historyItemId`. An absent/empty id cannot be
            // correlated to a prior turn, so it always materialises a fresh
            // record. A matching id (against prior state or an earlier turn in
            // this same batch) resolves to the original key and creates no new
            // AGENT_HISTORY record.
            if let Some(id) = turn.history_item_id.as_deref().filter(|id| !id.is_empty()) {
                if let Some(original_agent_history_key) =
                    self.duplicate_agent_history(agent_instance_key, &turn)
                {
                    self.emit(
                        &mut log,
                        Event::AgentHistoryDeduplicated {
                            instance_key: base.instance_key,
                            agent_instance_key,
                            history_item_id: id.to_string(),
                            original_agent_history_key,
                        },
                    );
                    continue;
                }
            }
            let agent_history_key = self.mint_key();
            let record = crate::agent::AgentHistoryRecord {
                changed_attributes: Self::configuration_attributes(&turn),
                agent_history_key,
                agent_instance_key,
                element_instance_key: base.element_instance_key,
                process_instance_key: base.process_instance_key,
                root_process_instance_key: base.root_process_instance_key,
                bpmn_process_id: base.bpmn_process_id.clone(),
                process_definition_key: base.process_definition_key,
                tenant_id: base.tenant_id.clone(),
                job_key: turn.job_key,
                job_lease: turn.job_lease,
                loop_iteration: turn.loop_iteration,
                role: turn.role,
                produced_at: turn.produced_at,
                content: turn.content,
                system_prompt: turn.system_prompt,
                tool_calls: turn.tool_calls,
                metrics: turn.metrics,
                history_item_id: turn.history_item_id,
                tools: turn.tools,
                model: turn.model,
                provider: turn.provider,
                limits: turn.limits,
                is_duplicate: turn.is_duplicate,
                commit_status: crate::agent::AgentHistoryCommitStatus::Pending,
            };
            self.emit(
                &mut log,
                Event::AgentHistoryCreated {
                    instance_key: base.instance_key,
                    record,
                },
            );
        }
        log
    }

    /// Commit `agent_instance_key`'s pending AgentHistory turns (PENDING ->
    /// COMMITTED). Emits a single [`Event::AgentHistoryCommitted`] naming the
    /// affected turns, or nothing when there are no pending turns / the instance
    /// is unknown. Test-only helper for exercising the low-level turn log.
    #[cfg(test)]
    pub(crate) fn commit_agent_history(&mut self, agent_instance_key: Key) -> Vec<Event> {
        self.transition_pending_agent_history(agent_instance_key, true)
    }

    /// Discard `agent_instance_key`'s pending AgentHistory turns (PENDING ->
    /// DISCARDED). Emits a single [`Event::AgentHistoryDiscarded`] naming the
    /// affected turns, or nothing when there are no pending turns / the instance
    /// is unknown. Process cleanup discards any unresolved attempts.
    pub(crate) fn discard_agent_history(&mut self, agent_instance_key: Key) -> Vec<Event> {
        self.transition_pending_agent_history(agent_instance_key, false)
    }

    /// Shared body of `commit_agent_history` (test-only) / [`Self::discard_agent_history`]:
    /// collect the currently-PENDING turn keys and emit the single lifecycle
    /// event (`commit` selects COMMITTED vs DISCARDED). Only PENDING turns are
    /// named, so committed/discarded turns stay immutable.
    pub(super) fn transition_pending_agent_history(
        &mut self,
        agent_instance_key: Key,
        commit: bool,
    ) -> Vec<Event> {
        let mut log = Vec::new();
        let instance_key = match self.find_agent_instance(agent_instance_key) {
            Some(ai) => ai.process_instance_key,
            None => return log,
        };
        let pending: Vec<Key> = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|inst| inst.agent_history.get(&agent_instance_key))
            .map(|records| {
                records
                    .iter()
                    .filter(|r| r.commit_status == crate::agent::AgentHistoryCommitStatus::Pending)
                    .map(|r| r.agent_history_key)
                    .collect()
            })
            .unwrap_or_default();
        if pending.is_empty() {
            return log;
        }
        let event = if commit {
            Event::AgentHistoryCommitted {
                instance_key,
                agent_instance_key,
                agent_history_keys: pending,
            }
        } else {
            Event::AgentHistoryDiscarded {
                instance_key,
                agent_instance_key,
                agent_history_keys: pending,
            }
        };
        self.emit(&mut log, event);
        log
    }
}

/// The instance-derived context copied off an [`AgentInstance`](crate::agent::AgentInstance)
/// when materialising a batch of AgentHistory turns, so the borrow is released
/// before keys are minted / events emitted.
pub(super) struct AgentHistoryBase {
    instance_key: Key,
    element_instance_key: Key,
    process_instance_key: Key,
    root_process_instance_key: Key,
    bpmn_process_id: String,
    process_definition_key: Key,
    tenant_id: String,
}

/// Test-build counter of full scans over resident instances on the
/// agent-instance paths (#3123). The guard test drives `UpdateAgentInstance`
/// at load and asserts the happy path never scans; release builds compile the
/// hook to nothing.
pub(crate) mod scan_guard {
    #[cfg(test)]
    thread_local! {
        static FULL_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    /// Record one full scan (test builds only).
    #[inline]
    pub(crate) fn note_full_scan() {
        #[cfg(test)]
        FULL_SCANS.with(|c| c.set(c.get().saturating_add(1)));
    }

    /// Full scans recorded on this thread so far.
    #[cfg(test)]
    pub(crate) fn full_scans() -> u64 {
        FULL_SCANS.with(std::cell::Cell::get)
    }
}
