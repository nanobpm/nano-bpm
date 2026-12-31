//! Execution and task listeners: listener chains, listener jobs and their advancement.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::BTreeMap;

use super::listener_error::{unhandled_error_retry, UnhandledErrorRetry};
use super::resolve::JobProps;
use super::{expression, gate_activated, Engine, EngineError, Step};
use crate::event::Event;
use crate::model::{ElementKind, Value};
use crate::state::{self, Key};

/// The capability (#4839) under which a BPMN error thrown from a listener job
/// is rejected, as in Zeebe, and resolving the incident of one a previous
/// release accepted creates the listener's job again. A replicated partition
/// activates it only through the generic one-way latch (#4237), so every
/// replica switches at the same applied entry. A host no other binary
/// replicates runs it without the latch
/// ([`Engine::set_listener_job_error_rejection`]).
pub const LISTENER_JOB_ERROR_REJECTION_CAPABILITY: &str = "listener-job-error-rejection-v1";

impl Engine {
    /// The re-drive of a resolved execution-listener job incident
    /// ([`state::IoMappingRedrive::ExecutionListenerJob`]) — the single place
    /// that decides it. Zeebe parity (#1406 finding 7, pinned traces
    /// `execution-listener-retry-resumes-at-failure` and
    /// `start-listener-retry-restarts-chain`): resolving re-runs the lifecycle
    /// command, so the chain RESTARTS at listener 0 — it never resumes at the
    /// failed listener, even when earlier listeners already completed.
    ///
    /// - A `start` chain re-runs the element's activation
    ///   ([`Step::RetryActivation`]): input mappings are re-applied, then the
    ///   chain re-opens at listener 0 (`ElementActivated` stays deferred to
    ///   its drain, #1429). A multi-instance body's start chain gates only the
    ///   child fan-out (its activation already completed), and a split
    ///   gateway (which has no input mappings) keeps the route journaled at
    ///   activation — Zeebe still takes it after the restart (pinned trace
    ///   `gateway-start-listener-retry-restarts-chain`) — so both re-mint
    ///   listener 0 only.
    /// - An `end` chain re-mints listener 0. The completion-time work before
    ///   the chain (a script / job result, output mappings) is NOT re-run
    ///   (finding 5).
    pub(super) fn restart_listener_chain_step(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        event_type: crate::model::ListenerEventType,
        scope: Key,
    ) -> Step {
        let instance = self.state.instances.get(&instance_key);
        let is_mi_body =
            instance.is_some_and(|i| i.multi_instances.contains_key(&element_instance_key));
        if event_type == crate::model::ListenerEventType::Start
            && !is_mi_body
            && !self.is_split_gateway(instance_key, &element_id)
        {
            return Step::RetryActivation {
                instance_key,
                element_instance_key,
                element_id,
                pending: instance.is_some_and(|i| i.activating.contains(&element_instance_key)),
            };
        }
        Step::RestartExecutionListenerChain {
            instance_key,
            element_instance_key,
            element_id,
            event_type,
            scope,
        }
    }

    /// Enacts [`Step::RestartExecutionListenerChain`]: re-mints listener 0 of
    /// the chain. For an `end` chain the element's `zeebe:output` mappings are
    /// re-projected into the flow `scope` first and listener 0 resolves against
    /// that output-mapped view — Zeebe's resolve re-runs the completing step
    /// (pinned trace `execution-listener-retry-resumes-at-failure`: a
    /// `=counter + 100 -> counter` output goes 101 -> 201), while the job /
    /// script result merged before COMPLETING is not re-run (finding 5). A
    /// failing re-projection parks the element again on an IO_MAPPING_ERROR
    /// incident whose resolution restarts the chain the same way.
    pub(super) fn restart_listener_chain_events(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        event_type: crate::model::ListenerEventType,
        scope: Key,
    ) -> Vec<Event> {
        let mut vars = (*self.variables_for_element(instance_key, element_instance_key)).clone();
        let mut events = Vec::new();
        if event_type == crate::model::ListenerEventType::End {
            let outputs = self.io_outputs(instance_key, &element_id);
            if !outputs.is_empty() {
                // #1999: an MI body never re-applies the activity's outputs
                // (Zeebe applies them per inner instance only), so its
                // end-listener retry projects nothing.
                let is_mi_body = self
                    .state
                    .instances
                    .get(&instance_key)
                    .is_some_and(|i| i.multi_instances.contains_key(&element_instance_key));
                let projected = if is_mi_body {
                    Ok(BTreeMap::new())
                } else {
                    self.eval_io_mappings_in(&vars, &outputs)
                };
                match projected {
                    Ok(updates) => {
                        vars.extend(updates.clone());
                        // A nested ad-hoc container hands these values over
                        // from its own view (#4862).
                        if self.adhoc_has_nested_end_listeners(instance_key, element_instance_key) {
                            events.extend(self.adhoc_shadowed_outputs(
                                instance_key,
                                element_instance_key,
                                &updates,
                            ));
                        }
                        events.extend(self.propagated_updates(
                            instance_key,
                            scope,
                            updates,
                            false,
                            &events,
                        ));
                    }
                    Err(failure) => {
                        return vec![self.io_mapping_incident(
                            instance_key,
                            element_instance_key,
                            element_id,
                            failure,
                            state::IoMappingRedrive::ExecutionListenerJob {
                                event_type,
                                listener_index: 0,
                                scope,
                            },
                        )];
                    }
                }
            }
        }
        events.push(self.remint_execution_listener_job(
            instance_key,
            element_instance_key,
            &element_id,
            event_type,
            0,
            scope,
            vars,
        ));
        events
    }

    /// Re-mints listener `index` of a parked chain, for an incident that was
    /// resolved. `vars` is the element's variable view.
    #[allow(clippy::too_many_arguments)]
    fn remint_execution_listener_job(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        event_type: crate::model::ListenerEventType,
        index: usize,
        scope: Key,
        mut vars: BTreeMap<String, Value>,
    ) -> Event {
        // The re-minted listener of an END chain resolves against the same
        // aggregate view the projection used: an MI body's listener
        // `type`/`retries` expression reading the `outputCollection` sees the
        // aggregated list, not a stale body-local binding (mirrors the
        // listener-vars overlay in `complete_multi_instance_body`). A START
        // chain gets NO overlay: its retry is an activation re-drive, not a
        // completion, so an uncollected (null-padded) aggregate must not
        // overwrite a live body-local binding of the collection name — a
        // listener `=results[1]` would otherwise fail or select the wrong
        // worker (review r5796573293).
        if event_type == crate::model::ListenerEventType::End {
            if let Some(map) = self.mi_body_collection_overlay(instance_key, element_instance_key) {
                vars.extend(map);
            }
        }
        self.execution_listener_job_event(
            instance_key,
            element_instance_key,
            element_id,
            event_type,
            index,
            scope,
            &vars,
        )
    }

    /// Enacts [`Step::MintExecutionListenerJob`]: creates the job of listener
    /// `index` again. The listeners before it and the element's mappings
    /// already ran, so neither runs again.
    pub(super) fn mint_execution_listener_job(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        event_type: crate::model::ListenerEventType,
        index: usize,
        scope: Key,
    ) -> Event {
        let vars = (*self.variables_for_element(instance_key, element_instance_key)).clone();
        self.remint_execution_listener_job(
            instance_key,
            element_instance_key,
            element_id,
            event_type,
            index,
            scope,
            vars,
        )
    }

    /// Whether the listener job error rules of #4839 apply: a listener job
    /// cannot throw a BPMN error, and resolving an incident left by one that
    /// did creates the listener's job again. By this host's choice
    /// ([`Self::set_listener_job_error_rejection`]) or once the partition
    /// activated [`LISTENER_JOB_ERROR_REJECTION_CAPABILITY`].
    pub(super) fn listener_job_error_rejection_active(&self) -> bool {
        self.listener_job_error_rejection
            || self
                .state
                .activated_capabilities
                .contains(LISTENER_JOB_ERROR_REJECTION_CAPABILITY)
    }

    /// The rejection of a BPMN error thrown from `job`, if its kind cannot
    /// throw one (Zeebe `JobThrowErrorProcessor.SUPPORTED_JOB_KINDS`).
    pub(super) fn listener_job_error_rejection(&self, job: &state::Job) -> Option<EngineError> {
        let job_kind = match job.kind {
            state::JobKind::BpmnElement => return None,
            state::JobKind::ExecutionListener { .. } => "EXECUTION_LISTENER",
            state::JobKind::TaskListener { .. } => "TASK_LISTENER",
        };
        self.listener_job_error_rejection_active()
            .then(|| EngineError::JobKindCannotThrowError {
                job_key: job.key,
                job_kind,
                job_type: job.job_type.clone(),
                instance_key: job.instance_key,
            })
    }

    /// The job that threw the error of the open unhandled-error incident on
    /// `element_instance_key`, if a job did. The incident names no job, so it is
    /// the element instance's newest one.
    pub(super) fn job_behind_unhandled_error(
        &self,
        element_instance_key: Key,
    ) -> Option<&state::Job> {
        self.state
            .jobs_on(element_instance_key)
            .last()
            .filter(|job| job.state == state::JobState::Errored)
    }

    /// The step that retries the work behind a resolved unhandled-error
    /// incident. Collector of [`unhandled_error_retry`].
    pub(super) fn unhandled_error_retry_step(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    ) -> Step {
        let listener_step = self
            .job_behind_unhandled_error(element_instance_key)
            .and_then(|job| match job.kind {
                state::JobKind::BpmnElement => None,
                state::JobKind::ExecutionListener {
                    event_type,
                    index,
                    scope,
                } => Some(Step::MintExecutionListenerJob {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                    event_type,
                    index,
                    scope,
                }),
                state::JobKind::TaskListener {
                    event_type,
                    index,
                    user_task_key,
                } => Some(Step::MintTaskListenerJob {
                    instance_key,
                    element_instance_key,
                    user_task_key,
                    event_type,
                    index,
                }),
            });
        let error_end_event = matches!(
            self.element_kind(instance_key, &element_id),
            Some(ElementKind::ErrorEndEvent { .. })
        );
        let retry = unhandled_error_retry(
            self.listener_job_error_rejection_active(),
            listener_step.is_some(),
            error_end_event,
        );
        match (retry, listener_step) {
            (UnhandledErrorRetry::ListenerJob, Some(step)) => step,
            (UnhandledErrorRetry::ErrorEndThrow, _) => Step::RetryErrorEndThrow {
                instance_key,
                element_instance_key,
                element_id,
            },
            // `ListenerJob` is only decided for a listener step.
            (UnhandledErrorRetry::ListenerJob | UnhandledErrorRetry::ElementJob, _) => {
                Step::CreateJob {
                    instance_key,
                    element_instance_key,
                    element_id,
                }
            }
        }
    }

    /// Mints execution listener `index` of `element_id`'s `event_type` chain
    /// (ADR 0037) — the single minting path for every execution-listener job.
    /// `vars` is the view its FEEL `type` / `retries` resolve against. A failed
    /// expression yields an EXTRACT_VALUE_ERROR incident whose redrive
    /// ([`state::IoMappingRedrive::ExecutionListenerJob`]) restarts the chain
    /// on resolution ([`Self::restart_listener_chain_step`], Zeebe parity
    /// #1406). The caller must have checked that listener `index` exists; a
    /// missing one (model changed under a redrive) mints nothing useful, so it
    /// is reported as the same incident class rather than silently dropped.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execution_listener_job_event(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        event_type: crate::model::ListenerEventType,
        index: usize,
        scope: Key,
        vars: &BTreeMap<String, Value>,
    ) -> Event {
        let listeners = self.listeners_of(instance_key, element_id, event_type);
        // A failed listener job restarts its chain on resolution
        // (`ExecutionListenerJob`, #1406). A terminate end's `end` chain (#985,
        // #1430) re-drives through its own completion path instead; like every
        // other `end` restart it re-projects the output mappings (Zeebe re-runs
        // the completing step, #1406), so it carries `outputs_applied: false`
        // — the retained marker still suppresses a duplicate
        // `ElementCompleting`.
        let redrive = if event_type == crate::model::ListenerEventType::End
            && matches!(
                self.element_kind(instance_key, element_id),
                Some(ElementKind::TerminateEndEvent)
            ) {
            state::IoMappingRedrive::TerminateEndCompletion {
                outputs_applied: false,
            }
        } else {
            state::IoMappingRedrive::ExecutionListenerJob {
                event_type,
                listener_index: index,
                scope,
            }
        };
        let props = match listeners.get(index) {
            Some(listener) => {
                self.resolve_job_props(vars, &listener.job_type, listener.retries.as_deref(), None)
            }
            None => Err(expression::Failure::extract_value(format!(
                "execution listener {index} of '{element_id}' is not defined"
            ))),
        };
        match props {
            Ok(JobProps {
                job_type,
                retries,
                priority,
            }) => Event::ExecutionListenerJobCreated {
                job_key: self.mint_key(),
                instance_key,
                element_instance_key,
                element_id: element_id.to_string(),
                job_type,
                event_type,
                listener_index: index,
                scope,
                created_at: self.now,
                retries,
                priority,
            },
            // #1390: a failed listener job-type expression parks the element on
            // an EXTRACT_VALUE_ERROR incident — no job.
            Err(reason) => self.expression_incident(
                instance_key,
                element_instance_key,
                element_id.to_string(),
                reason,
                Some(redrive),
            ),
        }
    }

    /// Mints the first `end` execution-listener job for an element that has just
    /// entered COMPLETING (ADR 0037), if it declares any. Returns the
    /// `ExecutionListenerJobCreated` event when there is an end chain to run — the
    /// caller appends it, having already emitted `ElementCompleting` and its
    /// completing-time work (output mappings, result merge, boundary disarm), and
    /// then defers `ElementCompleted` + its structural downstream to the matching
    /// `finalize_*` (dispatched by [`Engine::finalize_end_transition`] once the chain
    /// drains). Returns `None` when the element has no end listeners, so the
    /// caller completes inline and its journal stays byte-identical.
    ///
    /// `vars` is the element's completion-time variable view (its own scope,
    /// including any input-mapped locals and merged job/script/DMN result), which
    /// the listener job's own FEEL attributes (`type`, `retries`) resolve against.
    pub(super) fn begin_end_listener_chain(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        scope: Key,
        vars: &BTreeMap<String, Value>,
    ) -> Option<Event> {
        let end_listeners = self.listeners_of(
            instance_key,
            element_id,
            crate::model::ListenerEventType::End,
        );
        if end_listeners.is_empty() {
            return None;
        }
        Some(self.execution_listener_job_event(
            instance_key,
            element_instance_key,
            element_id,
            crate::model::ListenerEventType::End,
            0,
            scope,
            vars,
        ))
    }

    /// Whether the element instance has started its `end` listeners: one of
    /// them got a job, or the first one's failed expression left an incident
    /// instead. Resolving that incident restarts the chain, so it is followed by
    /// a job or by another such incident.
    pub(super) fn end_listeners_started(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> bool {
        self.end_listener_job_created(element_instance_key)
            || self.end_listener_parked(instance_key, element_instance_key)
    }

    /// Whether an `end` listener of the element instance got no job because its
    /// expression failed, and waits on that incident.
    pub(super) fn end_listener_parked(&self, instance_key: Key, element_instance_key: Key) -> bool {
        self.state.live_incidents_of(instance_key).any(|inc| {
            inc.element_instance_key == element_instance_key
                && matches!(
                    inc.redrive,
                    Some(state::IoMappingRedrive::ExecutionListenerJob {
                        event_type: crate::model::ListenerEventType::End,
                        ..
                    })
                )
        })
    }

    /// Whether an `end` listener of the element instance got a job. Nothing
    /// creates another job on it from then on, so its newest job says so, also
    /// once that job is completed, cancelled or errored.
    pub(super) fn end_listener_job_created(&self, element_instance_key: Key) -> bool {
        self.state
            .jobs_on(element_instance_key)
            .last()
            .is_some_and(|j| {
                matches!(
                    j.kind,
                    state::JobKind::ExecutionListener {
                        event_type: crate::model::ListenerEventType::End,
                        ..
                    }
                )
            })
    }

    /// Dispatches the deferred completion of an element whose `end`
    /// execution-listener chain has drained (ADR 0037) to the finalizer matching
    /// the completion site that parked it. The parked element still rests in
    /// COMPLETING with its scope resident, so each finalizer re-derives its
    /// structural tail (`ElementCompleted` + the site's own downstream) from the
    /// current state — no captured context, replay-safe, exactly like the `start`
    /// side re-derives [`Engine::run_activation_body`]. Ordinary elements (service/user/
    /// script/business-rule tasks, pass-through events) fall through to
    /// [`Engine::finalize_completion`].
    pub(super) fn finalize_end_transition(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        // A multi-instance body (its own instance key is the body scope key).
        if self
            .state
            .instances
            .get(&instance_key)
            .map(|i| i.multi_instances.contains_key(&element_instance_key))
            .unwrap_or(false)
        {
            return self.finalize_multi_instance_body(instance_key, element_instance_key);
        }
        // An ad-hoc sub-process container (keyed by its own instance key).
        if self
            .state
            .instances
            .get(&instance_key)
            .map(|i| i.adhoc_instances.contains_key(&element_instance_key))
            .unwrap_or(false)
        {
            return self.finalize_adhoc_container(instance_key, element_instance_key, false);
        }
        match self.element_kind(instance_key, &element_id) {
            Some(ElementKind::ExclusiveGateway) => self.finalize_exclusive_gateway(
                instance_key,
                element_instance_key,
                element_id,
                scope,
            ),
            Some(ElementKind::InclusiveGateway) => self.finalize_inclusive_gateway(
                instance_key,
                element_instance_key,
                element_id,
                scope,
            ),
            Some(ElementKind::SubProcess { .. } | ElementKind::EventSubProcess { .. }) => {
                self.finalize_subprocess(instance_key, element_instance_key, element_id, scope)
            }
            Some(ElementKind::TerminateEndEvent) => {
                self.finalize_terminate_end(instance_key, element_instance_key, element_id, scope)
            }
            _ => self.finalize_completion(instance_key, element_instance_key, element_id, scope),
        }
    }

    /// Advances `element_id`'s `event_type` execution-listener chain after
    /// listener `index` completed (ADR 0037). If another listener remains in the chain, its job is
    /// created; otherwise the chain has drained and the deferred lifecycle
    /// transition runs — a `Start` chain enacts the element's activation
    /// behaviour ([`Engine::run_activation_body`]), an `End` chain emits the deferred
    /// completion ([`Engine::finalize_completion`]).
    pub(super) fn advance_listener(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        event_type: crate::model::ListenerEventType,
        index: usize,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let listeners = self.listeners_of(instance_key, &element_id, event_type);
        let next_index = index + 1;
        if next_index < listeners.len() {
            // The element's applied scope view (input mappings for a start chain,
            // completion-time state for an end chain, plus any variables merged by
            // preceding listener completions) is what the next listener's FEEL
            // attributes resolve against. `execution_listener_job_event` resolves
            // the listener's job props strictly (#1398) and, on failure, parks the
            // element with the chain-appropriate redrive — `ExecutionListenerJob`
            // (resolution restarts the chain at listener 0, #1406), or a
            // terminate end's `TerminateEndCompletion` (#985, #1430).
            let listener_vars = self.variables_for_element(instance_key, element_instance_key);
            return (
                vec![self.execution_listener_job_event(
                    instance_key,
                    element_instance_key,
                    &element_id,
                    event_type,
                    next_index,
                    scope,
                    &listener_vars,
                )],
                Vec::new(),
            );
        }

        // Chain drained — run the deferred transition.
        match event_type {
            crate::model::ListenerEventType::Start => {
                // A multi-instance body deferred its child fan-out (not
                // `run_activation_body`): its activation already ran in
                // `activate_multi_instance_body`; the start chain gated only the
                // spawn, re-derived here from the body record. The body's
                // `ElementActivated` was already written before the chain opened
                // (`run_mi_body_activation`), so nothing is prepended here.
                if self
                    .state
                    .instances
                    .get(&instance_key)
                    .map(|i| i.multi_instances.contains_key(&element_instance_key))
                    .unwrap_or(false)
                {
                    (
                        Vec::new(),
                        self.spawn_multi_instance_children(instance_key, element_instance_key),
                    )
                } else {
                    // #1429 (Zeebe parity): the element stayed ACTIVATING for the
                    // whole chain — `ElementActivated` is written only now, ahead
                    // of the deferred activation behaviour (a pass-through
                    // element's `ElementCompleting` then follows it in the same
                    // run).
                    let activated = Event::ElementActivated {
                        instance_key,
                        element_instance_key,
                        element_id: element_id.clone(),
                        scope,
                    };
                    // Written only while the marker is still owed: a
                    // modification-seeded activation, or a chain opened by a
                    // pre-#1429 build, already wrote it before the chain.
                    let owed = self
                        .state
                        .instances
                        .get(&instance_key)
                        .is_some_and(|i| i.activating.contains(&element_instance_key));
                    let vars = self.variables_for_element(instance_key, element_instance_key);
                    let (events, followups) = self.run_activation_body(
                        instance_key,
                        element_id,
                        element_instance_key,
                        scope,
                        vars,
                        // Listeners ran between the mappings and the body and
                        // may have rewritten the scope: no secret provenance
                        // (fail closed, #1640).
                        Vec::new(),
                    );
                    if owed {
                        (gate_activated(events, activated, 0), followups)
                    } else {
                        (events, followups)
                    }
                }
            }
            crate::model::ListenerEventType::End => {
                self.finalize_end_transition(instance_key, element_instance_key, element_id, scope)
            }
        }
    }

    /// Whether a task-listener event type may *deny* its transition. Only
    /// `assigning`, `updating` and `completing` support denial; `creating` and
    /// `canceling` must proceed (Zeebe parity, ADR 0037 §6).
    pub(super) fn task_event_supports_deny(
        event_type: crate::model::TaskListenerEventType,
    ) -> bool {
        matches!(
            event_type,
            crate::model::TaskListenerEventType::Assigning
                | crate::model::TaskListenerEventType::Updating
                | crate::model::TaskListenerEventType::Completing
        )
    }

    /// Builds the events that begin a user task's task-listener chain: records
    /// the deferred transition on the task and mints the first listener's job.
    /// The caller has already checked that `first` exists (the listener-free
    /// path never calls this, keeping listener-free user tasks byte-identical).
    /// `staged_vars` is the activation's post-input-mapping view, forwarded to
    /// the first listener's job minting (see
    /// [`Self::mint_task_listener_job`]); `None` reads the applied scope.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_task_listener_chain(
        &mut self,
        user_task_key: Key,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        event_type: crate::model::TaskListenerEventType,
        mut pending: state::PendingUserTaskTransition,
        first: &crate::model::TaskListener,
        staged_vars: Option<&BTreeMap<String, Value>>,
    ) -> Vec<Event> {
        // Pin a chain that includes global listeners (#3277) so a CRUD change
        // mid-chain never shifts its indices; a model-only chain is fixed by
        // the deployed definition and stays unpinned (byte-identical records).
        if self.has_global_task_listeners_for(event_type) {
            pending.chain = self.task_listeners_of(instance_key, element_id, event_type);
        }
        let job_event = self.mint_task_listener_job(
            user_task_key,
            instance_key,
            element_instance_key,
            element_id,
            event_type,
            0,
            first,
            staged_vars,
        );
        vec![
            Event::UserTaskTransitionDeferred {
                user_task_key,
                instance_key,
                pending,
            },
            job_event,
        ]
    }

    /// Mints a task-listener job for the listener at `index` of `event_type`'s
    /// chain, resolving its `type`/`retries` FEEL against the user task's scope
    /// — or, when either fails, the user task's incident (#1398).
    ///
    /// `staged_vars`, when given, is the post-input-mapping view the task's
    /// activation staged but has not yet applied to state: the FIRST
    /// `creating` listener is minted before those writes land, so a listener
    /// `type` supplied by an input mapping (`type="=listenerType"`) must
    /// resolve against the staged view rather than the persisted (pre-input)
    /// scope (#1398 review). Later listeners (and the resolve-time re-mint)
    /// pass `None` and read the applied scope, which by then holds the inputs.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn mint_task_listener_job(
        &mut self,
        user_task_key: Key,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        event_type: crate::model::TaskListenerEventType,
        index: usize,
        listener: &crate::model::TaskListener,
        staged_vars: Option<&BTreeMap<String, Value>>,
    ) -> Event {
        let persisted;
        let listener_vars = match staged_vars {
            Some(vars) => vars,
            None => {
                persisted = self.variables_for_element(instance_key, element_instance_key);
                &persisted
            }
        };
        // Zeebe `BpmnJobBehavior.evaluateJobExpressions` for the listener job:
        // a failed `type` / `retries` is an EXTRACT_VALUE_ERROR incident on the
        // user task, never a job of the literal expression text (#1398).
        let JobProps {
            job_type,
            retries,
            priority,
        } = match self.resolve_job_props(
            listener_vars,
            &listener.job_type,
            listener.retries.as_deref(),
            None,
        ) {
            Ok(props) => props,
            Err(failure) => {
                return self.expression_incident(
                    instance_key,
                    element_instance_key,
                    element_id.to_string(),
                    failure,
                    Some(state::IoMappingRedrive::TaskListenerJob {
                        user_task_key,
                        event_type,
                        listener_index: index,
                    }),
                );
            }
        };
        let job_key = self.mint_key();
        Event::TaskListenerJobCreated {
            job_key,
            instance_key,
            element_instance_key,
            element_id: element_id.to_string(),
            user_task_key,
            job_type,
            event_type,
            listener_index: index,
            created_at: self.now,
            retries,
            priority,
        }
    }

    /// Advances a user task's task-listener chain after the listener at `index`
    /// completed: mints the next listener's job, or — when the chain drains —
    /// commits the deferred transition (ADR 0037 §6).
    pub(super) fn advance_task_listener(
        &mut self,
        user_task_key: Key,
        event_type: crate::model::TaskListenerEventType,
        index: usize,
    ) -> (Vec<Event>, Vec<Step>) {
        let Some(task) = self.state.user_tasks.get(&user_task_key) else {
            return (Vec::new(), Vec::new());
        };
        let instance_key = task.instance_key;
        let element_instance_key = task.element_instance_key;
        let element_id = task.element_id.clone();
        let listeners = self.in_flight_task_listeners(user_task_key, event_type);
        let next_index = index + 1;
        if let Some(next) = listeners.get(next_index).cloned() {
            let job_event = self.mint_task_listener_job(
                user_task_key,
                instance_key,
                element_instance_key,
                &element_id,
                event_type,
                next_index,
                &next,
                // A subsequent listener mints after the chain's earlier jobs
                // completed — the task's scope (with its inputs) is applied.
                None,
            );
            return (vec![job_event], Vec::new());
        }
        // Chain drained — commit the deferred transition.
        self.commit_user_task_transition(user_task_key)
    }
}
