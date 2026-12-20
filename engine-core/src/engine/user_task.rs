//! User tasks: activation and committing user-task transitions with listener corrections.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::BTreeMap;

use super::resolve::ResolvedUserTask;
use super::{expression, Engine, Step};
use crate::event::Event;
use crate::model::Value;
use crate::state::{self, Key, ProcessInstanceState};

impl Engine {
    /// Creates the user task for an activated `userTask` element instance —
    /// resolving its assignment/scheduling/priority expressions and form
    /// linkage against `element_vars`, emitting `UserTaskCreated`, and starting
    /// the creating (or initial-assigning) task-listener chain. Shared by the
    /// normal activation path and multi-instance children (#1528) so both
    /// create the identical record. Boundary arming is the caller's concern.
    ///
    /// Returns `Ok(false)` when a form-linkage miss raised an incident (tagged
    /// with `form_miss_redrive`) and no task was created.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn activate_user_task(
        &mut self,
        events: &mut Vec<Event>,
        instance_key: Key,
        element_id: &str,
        element_instance_key: Key,
        element_vars: &BTreeMap<String, Value>,
        props: &crate::model::UserTaskProps,
        form_miss_redrive: state::IoMappingRedrive,
    ) -> Result<bool, expression::Failure> {
        // Zeebe `BpmnUserTaskBehavior.evaluateUserTaskExpressions`: any
        // failure is an EXTRACT_VALUE_ERROR and no task is created.
        let ResolvedUserTask {
            assignee,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
        } = self.resolve_user_task_props(element_vars, props)?;
        let user_task_key = self.mint_key();
        // Resolve the form linkage, enforcing the Zeebe invariant that
        // `formId` and `externalReference` are mutually exclusive (an
        // external reference wins and suppresses `form_key` resolution)
        // and dispatching on the declared binding (Zeebe
        // `BpmnUserTaskBehavior.findLinkedForm`, #1193). A
        // `deployment`/`versionTag` miss raises a resolvable incident
        // and creates no task: the element stays parked in ACTIVATING
        // (the token only advances on task completion) and resolving
        // the incident re-runs the activation body.
        let (form_key, external_form_reference) = match self
            .resolve_user_task_form_linkage(instance_key, props)
        {
            crate::engine::resolve::FormLinkage::Unbound {
                external_form_reference,
            } => (None, external_form_reference),
            crate::engine::resolve::FormLinkage::Resolved { form_key } => (Some(form_key), None),
            crate::engine::resolve::FormLinkage::Miss { reason } => {
                events.push(Event::IncidentRaised {
                    incident_key: self.mint_key(),
                    instance_key,
                    element_instance_key,
                    element_id: element_id.to_string(),
                    kind: state::IncidentKind::CalledElementError,
                    // The form lookup runs AFTER the element's input
                    // mappings and `start` listeners already succeeded
                    // (#1193 review): resolution must re-run ONLY the
                    // activation body, never re-apply the (possibly
                    // non-idempotent, e.g. `=counter + 1 -> counter`)
                    // inputs or re-fire the completed start listeners.
                    // `gate_activated` re-tags this
                    // `ActivationBodyPending` and withholds
                    // `ElementActivated` when the token is still
                    // ACTIVATING.
                    redrive: Some(form_miss_redrive),
                    reason,
                    job_key: None,
                    created_at: self.now,
                });
                return Ok(false);
            }
        };
        let (created_assignee, deferred_initial_assignee) =
            self.split_initial_assignee(instance_key, element_id, assignee);
        events.push(Event::UserTaskCreated {
            user_task_key,
            instance_key,
            element_instance_key,
            element_id: element_id.to_string(),
            created_at: self.now,
            assignee: created_assignee,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
            form_key,
            external_form_reference,
        });
        events.extend(self.user_task_creation_listener_events(
            user_task_key,
            instance_key,
            element_instance_key,
            element_id,
            deferred_initial_assignee,
            // The task's input mappings were staged but not yet applied when
            // this chain starts: the first listener's `type`/`retries`
            // resolve against the post-input view (#1398 review).
            Some(element_vars),
        ));
        Ok(true)
    }

    /// Splits a freshly created user task's initial assignee into the one
    /// written on the CREATED record and the one deferred to an `assigning`
    /// transition. An initial assignee (zeebe:assignmentDefinition) must fire
    /// the `assigning` listeners exactly as a runtime assign does (Zeebe
    /// parity: the assignee is stripped off the CREATED record and routed
    /// through an assigning transition once the task is available). With no
    /// assigning listeners the assignee stays on CREATED, keeping
    /// listener-free/plain-assignee tasks byte-identical. Shared by ordinary,
    /// multi-instance and ad-hoc tool user tasks (#3383) so they cannot drift.
    pub(super) fn split_initial_assignee(
        &self,
        instance_key: Key,
        element_id: &str,
        assignee: Option<String>,
    ) -> (Option<String>, Option<String>) {
        let has_assigning_listeners = !self
            .task_listeners_of(
                instance_key,
                element_id,
                crate::model::TaskListenerEventType::Assigning,
            )
            .is_empty();
        if assignee.is_some() && has_assigning_listeners {
            (None, assignee)
        } else {
            (assignee, None)
        }
    }

    /// The listener events that follow a `UserTaskCreated`: the creating
    /// chain (ADR 0037 §6) — the task record exists but is not available for
    /// work until it drains, and the pending transition blocks
    /// assign/complete/update meanwhile — or, with no creating listeners, the
    /// deferred initial assignee's assigning chain. Empty for listener-free
    /// tasks. The single post-create step for ordinary, multi-instance and
    /// ad-hoc tool user tasks (#3383).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn user_task_creation_listener_events(
        &mut self,
        user_task_key: Key,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        deferred_initial_assignee: Option<String>,
        staged_vars: Option<&BTreeMap<String, Value>>,
    ) -> Vec<Event> {
        let creating = self.task_listeners_of(
            instance_key,
            element_id,
            crate::model::TaskListenerEventType::Creating,
        );
        if let Some(first) = creating.first().cloned() {
            let pending = state::PendingUserTaskTransition {
                event_type: crate::model::TaskListenerEventType::Creating,
                // Carried through the creating chain, then routed into an
                // assigning transition when creating drains.
                assignee: deferred_initial_assignee,
                update: None,
                variables: BTreeMap::new(),
                corrections: crate::model::UserTaskCorrections::default(),
                chain: Vec::new(),
                interrupting_boundary: None,
            };
            return self.start_task_listener_chain(
                user_task_key,
                instance_key,
                element_instance_key,
                element_id,
                crate::model::TaskListenerEventType::Creating,
                pending,
                &first,
                staged_vars,
            );
        }
        let Some(initial) = deferred_initial_assignee else {
            return Vec::new();
        };
        // No creating listeners: the task is available at once, so the
        // initial assignee's assigning transition starts immediately.
        let assigning = self.task_listeners_of(
            instance_key,
            element_id,
            crate::model::TaskListenerEventType::Assigning,
        );
        let Some(first) = assigning.first().cloned() else {
            return Vec::new();
        };
        let pending = state::PendingUserTaskTransition {
            event_type: crate::model::TaskListenerEventType::Assigning,
            assignee: Some(initial),
            update: None,
            variables: BTreeMap::new(),
            corrections: crate::model::UserTaskCorrections::default(),
            chain: Vec::new(),
            interrupting_boundary: None,
        };
        self.start_task_listener_chain(
            user_task_key,
            instance_key,
            element_instance_key,
            element_id,
            crate::model::TaskListenerEventType::Assigning,
            pending,
            &first,
            staged_vars,
        )
    }

    /// Commits a user task's deferred transition once its listener chain has
    /// drained: applies accumulated corrections, emits the appropriate lifecycle
    /// event(s), clears the pending state and resumes the token where the
    /// transition requires it (ADR 0037 §6).
    pub(super) fn commit_user_task_transition(
        &mut self,
        user_task_key: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let Some(task) = self.state.user_tasks.get(&user_task_key) else {
            return (Vec::new(), Vec::new());
        };
        let Some(pending) = task.pending.clone() else {
            return (Vec::new(), Vec::new());
        };
        let instance_key = task.instance_key;
        let element_instance_key = task.element_instance_key;
        let element_id = task.element_id.clone();
        let has_initial_assignee = task.assignee.is_some() || pending.assignee.is_some();
        let corrections = pending.corrections.clone();

        let mut events: Vec<Event> = Vec::new();
        let mut steps: Vec<Step> = Vec::new();
        let mut finish_termination = false;

        match pending.event_type {
            crate::model::TaskListenerEventType::Creating => {
                // The task becomes available. A creating listener's assignee
                // correction was already validated at job completion (rejected
                // if an initial assignee exists), so apply corrections directly.
                events.extend(self.apply_creating_corrections(
                    user_task_key,
                    instance_key,
                    &corrections,
                    has_initial_assignee,
                ));
            }
            crate::model::TaskListenerEventType::Assigning => {
                // The corrected assignee (if any) overrides the command's target.
                let assignee = match &corrections.assignee {
                    Some(a) if a.is_empty() => None,
                    Some(a) => Some(a.clone()),
                    None => pending.assignee.clone(),
                };
                events.extend(self.apply_non_assignee_corrections(
                    user_task_key,
                    instance_key,
                    &corrections,
                ));
                events.push(Event::UserTaskAssigned {
                    user_task_key,
                    instance_key,
                    assignee,
                    assigned_at: self.assignment_instant(),
                });
            }
            crate::model::TaskListenerEventType::Updating => {
                let update = pending.update.clone().unwrap_or_default();
                // Corrections override the corresponding update fields.
                events.push(Event::UserTaskUpdated {
                    user_task_key,
                    instance_key,
                    candidate_groups: corrections
                        .candidate_groups
                        .clone()
                        .or(update.candidate_groups),
                    candidate_users: corrections
                        .candidate_users
                        .clone()
                        .or(update.candidate_users),
                    due_date: corrections
                        .due_date
                        .clone()
                        .map(|d| if d.is_empty() { None } else { Some(d) })
                        .or(update.due_date),
                    follow_up_date: corrections
                        .follow_up_date
                        .clone()
                        .map(|d| if d.is_empty() { None } else { Some(d) })
                        .or(update.follow_up_date),
                    priority: corrections.priority.or(update.priority),
                });
                if corrections.assignee.is_some() {
                    let assignee = corrections.assignee.clone().filter(|a| !a.is_empty());
                    events.push(Event::UserTaskAssigned {
                        user_task_key,
                        instance_key,
                        assignee,
                        assigned_at: self.assignment_instant(),
                    });
                }
            }
            crate::model::TaskListenerEventType::Completing => {
                // Apply corrections to the (about-to-complete) task's data, then
                // complete it and propagate the captured completion variables.
                events.extend(self.apply_non_assignee_corrections(
                    user_task_key,
                    instance_key,
                    &corrections,
                ));
                if corrections.assignee.is_some() {
                    let assignee = corrections.assignee.clone().filter(|a| !a.is_empty());
                    events.push(Event::UserTaskAssigned {
                        user_task_key,
                        instance_key,
                        assignee,
                        assigned_at: self.assignment_instant(),
                    });
                }
                events.push(Event::UserTaskCompleted {
                    user_task_key,
                    instance_key,
                    completed_at: self.now,
                });
                steps.push(Step::Complete {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.clone(),
                });
            }
            crate::model::TaskListenerEventType::Canceling => {
                // Cancellation must proceed; corrections are ignored.
                events.push(Event::UserTaskCanceled {
                    user_task_key,
                    instance_key,
                    canceled_at: self.now,
                });
                // If this was the last user task deferring cancellation on a
                // terminating instance, finish the termination now (ADR 0037 §6).
                let terminating = self
                    .state
                    .instances
                    .get(&instance_key)
                    .map(|i| i.state == ProcessInstanceState::Terminating)
                    .unwrap_or(false);
                // Under a chunked cancel (#2661) a later chunk may still start
                // chains: the final chunk terminates the instance, or leaves it
                // to the last chain to drain after it.
                if terminating && self.cancel_is_pending(instance_key) {
                } else if let (false, Some(deferral)) =
                    (terminating, pending.interrupting_boundary.clone())
                {
                    // An interrupting timer boundary deferred on this chain
                    // (#3464): the task is cancelled now; once no other task
                    // still runs a chain deferred on the same interruption,
                    // the boundary interrupts its element and takes its flow.
                    let others: Vec<bool> = self
                        .state
                        .user_tasks
                        .values()
                        .filter(|t| t.instance_key == instance_key && t.key != user_task_key)
                        .map(|t| {
                            t.pending.as_ref().is_some_and(|p| {
                                p.event_type == crate::model::TaskListenerEventType::Canceling
                                    && p.interrupting_boundary.as_ref().is_some_and(|d| {
                                        d.element_instance_key == deferral.element_instance_key
                                    })
                            })
                        })
                        .collect();
                    if super::boundary_canceling_gate::last_deferred_chain(&others) {
                        steps.push(Step::InterruptViaBoundary {
                            instance_key,
                            element_instance_key: deferral.element_instance_key,
                            element_id: deferral.element_id,
                            boundary_element_id: deferral.boundary_element_id,
                        });
                    }
                } else if terminating {
                    let others_canceling = self.state.user_tasks.values().any(|t| {
                        t.instance_key == instance_key
                            && t.key != user_task_key
                            && matches!(
                                t.pending.as_ref().map(|p| p.event_type),
                                Some(crate::model::TaskListenerEventType::Canceling)
                            )
                    });
                    if !others_canceling {
                        // Emitted after the resolution event below so pending is
                        // cleared first.
                        finish_termination = true;
                    }
                } else if let Some(body_key) = self.mi_body_awaiting_canceling(
                    instance_key,
                    element_instance_key,
                    user_task_key,
                ) {
                    // An early multi-instance body completion deferred on this
                    // child's canceling chain (#1724): the last chain to drain
                    // resumes the body completion, which now tears the (no
                    // longer `Created`) children down.
                    steps.push(Step::CompleteMiBody {
                        instance_key,
                        body_key,
                    });
                }
            }
        }

        events.push(Event::UserTaskTransitionResolved {
            user_task_key,
            instance_key,
            denied: None,
        });

        if finish_termination {
            events.push(Event::ProcessInstanceTerminated { instance_key });
        }

        // Creating→assigning handoff (Zeebe parity): when the creating chain
        // carried a stripped initial assignee, route it through an assigning
        // transition now that the task is available. Emitted after the resolution
        // event above so the creating pending is cleared before the assigning
        // pending is set on replay.
        if matches!(
            pending.event_type,
            crate::model::TaskListenerEventType::Creating
        ) {
            if let Some(initial) = pending.assignee.clone() {
                let assigning = self.task_listeners_of(
                    instance_key,
                    &element_id,
                    crate::model::TaskListenerEventType::Assigning,
                );
                if let Some(first) = assigning.first().cloned() {
                    let new_pending = state::PendingUserTaskTransition {
                        event_type: crate::model::TaskListenerEventType::Assigning,
                        assignee: Some(initial),
                        update: None,
                        variables: std::collections::BTreeMap::new(),
                        corrections: crate::model::UserTaskCorrections::default(),
                        chain: Vec::new(),
                        interrupting_boundary: None,
                    };
                    events.extend(self.start_task_listener_chain(
                        user_task_key,
                        instance_key,
                        element_instance_key,
                        &element_id,
                        crate::model::TaskListenerEventType::Assigning,
                        new_pending,
                        &first,
                        None,
                    ));
                } else {
                    // The assigning chain emptied while the creating chain ran
                    // (a global assigning listener was deleted mid-chain): the
                    // captured initial assignee must not be lost, so assign it
                    // directly, as creation would have with no listener.
                    events.push(Event::UserTaskAssigned {
                        user_task_key,
                        instance_key,
                        assignee: Some(initial).filter(|a| !a.is_empty()),
                        assigned_at: self.assignment_instant(),
                    });
                }
            }
        }

        // For completing, the variables must merge before the token resumes; do
        // it now (the variable events precede the resolution/step above only in
        // ordering terms — merge here so replay sees them before the resume).
        if matches!(
            pending.event_type,
            crate::model::TaskListenerEventType::Completing
        ) && !pending.variables.is_empty()
        {
            // Insert variable merges just before the completion event so the
            // completing token sees them; they are compared against the writes
            // planned ahead of that point.
            let insert_at = events
                .iter()
                .position(|e| matches!(e, Event::UserTaskCompleted { .. }))
                .unwrap_or(events.len());
            let var_events = self.completion_variable_events(
                instance_key,
                element_instance_key,
                &element_id,
                pending.variables,
                &events[..insert_at],
            );
            for (offset, ev) in var_events.into_iter().enumerate() {
                events.insert(insert_at + offset, ev);
            }
        }

        (events, steps)
    }

    /// Applies the non-assignee corrections (candidates, dates, priority) of a
    /// task listener as a single `UserTaskUpdated`, if any are set. Returns an
    /// empty vec when there is nothing to update.
    pub(super) fn apply_non_assignee_corrections(
        &self,
        user_task_key: Key,
        instance_key: Key,
        corrections: &crate::model::UserTaskCorrections,
    ) -> Vec<Event> {
        if corrections.candidate_groups.is_none()
            && corrections.candidate_users.is_none()
            && corrections.due_date.is_none()
            && corrections.follow_up_date.is_none()
            && corrections.priority.is_none()
        {
            return Vec::new();
        }
        vec![Event::UserTaskUpdated {
            user_task_key,
            instance_key,
            candidate_groups: corrections.candidate_groups.clone(),
            candidate_users: corrections.candidate_users.clone(),
            due_date: corrections
                .due_date
                .clone()
                .map(|d| if d.is_empty() { None } else { Some(d) }),
            follow_up_date: corrections.follow_up_date.clone().map(|d| {
                if d.is_empty() {
                    None
                } else {
                    Some(d)
                }
            }),
            priority: corrections.priority,
        }]
    }

    /// Applies a creating listener's corrections to a freshly-available user
    /// task. The assignee correction is honoured only when no initial assignee
    /// was declared (Zeebe parity, ADR 0037 §6).
    pub(super) fn apply_creating_corrections(
        &self,
        user_task_key: Key,
        instance_key: Key,
        corrections: &crate::model::UserTaskCorrections,
        has_initial_assignee: bool,
    ) -> Vec<Event> {
        let mut events =
            self.apply_non_assignee_corrections(user_task_key, instance_key, corrections);
        if let Some(assignee) = &corrections.assignee {
            if !has_initial_assignee {
                events.push(Event::UserTaskAssigned {
                    user_task_key,
                    instance_key,
                    assignee: Some(assignee.clone()).filter(|a| !a.is_empty()),
                    assigned_at: self.assignment_instant(),
                });
            }
        }
        events
    }
}
