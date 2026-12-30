//! Compensation, escalation and error-end throws.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::{boundary, completion_step, Engine, Step};
use crate::event::Event;
use crate::model::{ElementId, ElementKind};
use crate::state::{self, Key};

impl Engine {
    /// Raises the escalation of a just-completed
    /// [`EscalationThrowEvent`](ElementKind::EscalationThrowEvent). `events`
    /// already carries the throw's own `ElementCompleted`. Escalation is
    /// non-critical, so:
    ///
    /// * **uncaught** — the throw simply routes onward / drains (as a plain
    ///   pass-through), no incident;
    /// * **caught by a non-interrupting boundary** — the throw still routes
    ///   onward, and a parallel token is spawned by activating the boundary in
    ///   its own scope (the enclosing activity keeps running);
    /// * **caught by an interrupting boundary** — the caught activity's whole
    ///   inner scope is torn down (mirroring the error-boundary path) and the
    ///   token continues out the boundary instead of along the throw's flow.
    ///
    /// The catch is resolved by propagating up the enclosing sub-process scopes
    /// from the throw's `scope`, preferring an exact escalation-code match over a
    /// catch-all, and an escalation event sub-process hosted by a scope over a
    /// boundary attached to it (see [`find_escalation_catch`](Self::find_escalation_catch)).
    pub(super) fn raise_escalation_from_throw(
        &mut self,
        instance_key: Key,
        throw_eik: Key,
        throw_element_id: String,
        scope: Key,
        escalation_code: String,
        mut events: Vec<Event>,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut followups = Vec::new();
        use completion_step::{BoundaryHost, EscalationAction, EscalationCatch};
        let found = self.find_escalation_catch(instance_key, scope, &escalation_code);
        let catch = match &found {
            None => EscalationCatch::Uncaught,
            Some(boundary::ThrowCatch::EventSubProcess { interrupting, .. }) => {
                EscalationCatch::EventSubProcess {
                    interrupting: *interrupting,
                }
            }
            Some(boundary::ThrowCatch::Boundary { interrupting, .. }) => {
                EscalationCatch::Boundary {
                    interrupting: *interrupting,
                }
            }
        };
        let plan = completion_step::escalation_plan(catch);
        if plan.take_throw_flows {
            for (taken, step) in self.take_all_flows(instance_key, &throw_element_id, scope) {
                events.extend(taken);
                followups.push(step);
            }
        }
        match (plan.action, found) {
            (
                EscalationAction::TriggerEventSubProcess,
                Some(boundary::ThrowCatch::EventSubProcess {
                    scope_eik, esp_id, ..
                }),
            ) => {
                // The throw's flow is NOT taken. The interrupt runs as a
                // queued step, after this throw's completion is applied, so
                // the teardown sees exactly the scope's other work.
                followups.push(Step::TriggerEventSubProcess {
                    instance_key,
                    scope: scope_eik,
                    esp_element_id: esp_id,
                });
            }
            (
                EscalationAction::ActivateEventSubProcess,
                Some(boundary::ThrowCatch::EventSubProcess {
                    scope_eik, esp_id, ..
                }),
            ) => {
                // Non-interrupting: the throw continued above and the event
                // sub-process runs concurrently in its host scope (#1555).
                followups.push(Step::Activate {
                    instance_key,
                    element_id: esp_id,
                    scope: scope_eik,
                    via: None,
                });
            }
            (
                EscalationAction::ActivateBoundary,
                Some(boundary::ThrowCatch::Boundary {
                    boundary_id,
                    caught_eik,
                    ..
                }),
            ) => {
                // Non-interrupting: the throw continued above AND a parallel
                // token is spawned by activating the boundary in the caught
                // activity's own (enclosing) scope. A multi-instance CHILD's
                // boundary is armed on the loop's BODY, so the token spawns in
                // the BODY's enclosing scope, not inside the loop body
                // (#1173, the #1170 MI class).
                let child_scope = self.scope_of(instance_key, caught_eik);
                let boundary_armed_eik = match completion_step::boundary_host(
                    self.is_mi_body(instance_key, child_scope),
                ) {
                    BoundaryHost::MultiInstanceBody => child_scope,
                    BoundaryHost::CaughtActivity => caught_eik,
                };
                let boundary_scope = self.scope_of(instance_key, boundary_armed_eik);
                followups.push(Step::Activate {
                    instance_key,
                    element_id: boundary_id,
                    scope: boundary_scope,
                    via: None,
                });
            }
            (
                EscalationAction::InterruptAndActivateBoundary,
                Some(boundary::ThrowCatch::Boundary {
                    boundary_id,
                    caught_eik,
                    caught_element_id,
                    ..
                }),
            ) => {
                // Interrupting: tear the caught sub-process scope down (its
                // descendants, but not the throw itself — its `ElementCompleted`
                // is already in `events`), complete the caught activity, and run
                // the token out the boundary instead of along the throw's flow.
                //
                // If the caught activity is a multi-instance CHILD, the boundary
                // is armed on the loop's BODY, so interrupting it must tear down
                // the WHOLE loop — every sibling child and the body's runtime
                // record — not the single child the throw happened to fire from
                // (#1173, the #1170 MI class).
                let child_scope = self.scope_of(instance_key, caught_eik);
                let (torn_eik, torn_element_id) = match completion_step::boundary_host(
                    self.is_mi_body(instance_key, child_scope),
                ) {
                    BoundaryHost::MultiInstanceBody => {
                        let body_element_id = self
                            .element_id_of_instance(instance_key, child_scope)
                            .unwrap_or_else(|| caught_element_id.clone());
                        (child_scope, body_element_id)
                    }
                    BoundaryHost::CaughtActivity => (caught_eik, caught_element_id),
                };
                let boundary_scope = self.scope_of(instance_key, torn_eik);
                // TERMINATING before the inner scope's teardown, TERMINATED
                // after it (#1535, Zeebe parity).
                let [terminating, terminated] =
                    boundary::termination_events(instance_key, torn_eik, torn_element_id.clone());
                events.push(terminating);
                for event in self.scope_teardown_events(instance_key, torn_eik, None) {
                    if matches!(
                        &event,
                        Event::ElementCompleting { element_instance_key: eik, .. }
                            | Event::ElementCompleted { element_instance_key: eik, .. }
                            | Event::ElementTerminating { element_instance_key: eik, .. }
                            | Event::ElementTerminated { element_instance_key: eik, .. }
                            if *eik == throw_eik
                    ) {
                        continue;
                    }
                    events.push(event);
                }
                // `scope_teardown_events` only sweeps the torn activity's
                // DESCENDANTS. If the torn activity is itself a multi-instance
                // body or an ad-hoc container, its own active-child runtime
                // record (cleared only by `MultiInstanceCompleted` /
                // `AdHocCompleted`, never by `ElementCompleted`) — plus any job
                // or incident parked on the root — would otherwise leak, hanging
                // the instance or letting a queued child activation resurrect
                // work after the handler. Mirror `interrupt_activity_via_boundary`'s
                // root-record cleanup (#1173, matching the #1170 MI-teardown fix).
                for event in self.boundary_root_teardown_events(instance_key, torn_eik) {
                    events.push(event);
                }
                self.torn_down_scopes.insert(torn_eik);
                events.push(terminated);
                for event in self.cancel_boundary_timers_on(torn_eik) {
                    events.push(event);
                }
                for event in self.cancel_boundary_message_subscriptions_on(torn_eik) {
                    events.push(event);
                }
                for event in self.cancel_boundary_signal_subscriptions_on(torn_eik) {
                    events.push(event);
                }
                for event in self.cancel_boundary_conditional_subscriptions_on(torn_eik) {
                    events.push(event);
                }
                followups.push(Step::Activate {
                    instance_key,
                    element_id: boundary_id,
                    scope: boundary_scope,
                    via: None,
                });
            }
            // Uncaught: escalation is non-critical — no incident, the throw
            // passed through above. (The kernel pairs every other action with
            // its catch shape, so no other combination is reachable.)
            _ => {}
        }
        (events, followups)
    }

    /// Resolves an `UNHANDLED_ERROR` incident on an error end event by re-running
    /// only its catch walk (see [`Step::RetryErrorEndThrow`]).
    pub(super) fn retry_error_end_throw(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    ) -> (Vec<Event>, Vec<Step>) {
        // The model may have been migrated while the incident was open; an
        // element that is no longer an error end has nothing to re-throw, so
        // re-drive its plain completion rather than strand the token.
        let Some(ElementKind::ErrorEndEvent { error_code }) =
            self.element_kind(instance_key, &element_id)
        else {
            return self.complete(instance_key, element_instance_key, element_id);
        };
        let scope = self.scope_of(instance_key, element_instance_key);
        // Same shape `complete` / `finalize_completion` hand to the throw: the
        // element's `ElementCompleted` (withheld again if still uncaught). No
        // output mapping or end-listener step is re-run.
        let events = vec![Event::ElementCompleted {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
            ended_at: 0,
        }];
        self.throw_error_from_end_event(
            instance_key,
            element_instance_key,
            element_id,
            scope,
            error_code,
            events,
        )
    }

    /// Throws the BPMN error of a just-completed
    /// [`ErrorEndEvent`](ElementKind::ErrorEndEvent) (#1592). `events` already
    /// carries the end event's own `ElementCompleted` — the throwing token is
    /// consumed by the throw either way, exactly like a worker `ThrowJobError`
    /// consumes its job. The catch is resolved by
    /// [`find_error_catch`](Self::find_error_catch) from the throwing element
    /// instance outward (Zeebe `CatchEventAnalyzer` parity):
    ///
    /// * **caught by an error event sub-process** — always interrupting: the
    ///   host scope's other work is torn down and the event sub-process runs in
    ///   it (queued as a step, after this completion is applied);
    /// * **caught by an error boundary** — always interrupting: the caught
    ///   activity (an enclosing sub-process — the walk starts at the throwing
    ///   end event, and an end event carries no boundaries of its own) has its
    ///   inner scope torn down and completes, and the boundary activates in the
    ///   caught activity's enclosing scope;
    /// * **uncaught** — an `UNHANDLED_ERROR` incident is raised on the end
    ///   event's element instance, matching the unhandled job-error lifecycle:
    ///   the token parks there (its `ElementCompleted` is withheld) and the
    ///   incident's resolution re-drives the completion.
    pub(super) fn throw_error_from_end_event(
        &mut self,
        instance_key: Key,
        throw_eik: Key,
        throw_element_id: String,
        scope: Key,
        error_code: String,
        mut events: Vec<Event>,
    ) -> (Vec<Event>, Vec<Step>) {
        // `scope` (the throw's enclosing scope) is unused: the catch walk starts
        // at the throwing element INSTANCE (`throw_eik`) and derives every level
        // from it — an end event owns no inner scope, so its own level offers no
        // catch candidates and the walk proceeds straight to its ancestors.
        let _ = scope;
        let mut followups = Vec::new();
        match self.find_error_catch(instance_key, &throw_element_id, throw_eik, &error_code) {
            // Caught by an error event sub-process (#1555): always interrupting.
            // The interrupt runs as a queued step, after this throw's completion
            // is applied, so the teardown sees exactly the scope's other work
            // (mirrors the escalation-throw handoff).
            Some(boundary::ThrowCatch::EventSubProcess {
                scope_eik, esp_id, ..
            }) => {
                followups.push(Step::TriggerEventSubProcess {
                    instance_key,
                    scope: scope_eik,
                    esp_element_id: esp_id,
                });
            }
            // Caught by an error boundary: interrupt the catching activity (an
            // enclosing sub-process) and run the boundary's error-handling path.
            Some(boundary::ThrowCatch::Boundary {
                boundary_id,
                caught_eik,
                caught_element_id,
                ..
            }) => {
                // Capture the catching activity's scope before completing it
                // (completion clears its scope entry); the boundary event runs in
                // that same scope.
                let boundary_scope = self.scope_of(instance_key, caught_eik);
                // The caught activity is never the throwing end event itself (an
                // end event carries no boundaries), so its inner scope — the
                // throw included — is always torn down here. The throw's own
                // lifecycle records are filtered out: its `ElementCompleted` is
                // already in `events` (and it already rests in COMPLETING, so a
                // duplicate `ElementCompleting` is dropped — one per element
                // instance, as in Zeebe).
                // TERMINATING before the inner scope's teardown, TERMINATED
                // after it (#1535, Zeebe parity).
                let [terminating, terminated] = boundary::termination_events(
                    instance_key,
                    caught_eik,
                    caught_element_id.clone(),
                );
                events.push(terminating);
                for event in self.scope_teardown_events(instance_key, caught_eik, None) {
                    if matches!(
                        &event,
                        Event::ElementCompleting { element_instance_key: eik, .. }
                        | Event::ElementCompleted { element_instance_key: eik, .. }
                        | Event::ElementTerminating { element_instance_key: eik, .. }
                        | Event::ElementTerminated { element_instance_key: eik, .. }
                            if *eik == throw_eik
                    ) {
                        continue;
                    }
                    events.push(event);
                }
                // The teardown sweeps only the caught activity's DESCENDANTS; its
                // own root record (a parked incident, an MI-body / ad-hoc active
                // child set, a still-live job) is cleared exactly as the
                // interrupting boundary paths do (#1173, #1508).
                for event in self.boundary_root_teardown_events(instance_key, caught_eik) {
                    events.push(event);
                }
                self.torn_down_scopes.insert(caught_eik);
                events.push(terminated);
                // Interrupting the activity also disarms any sibling boundary
                // timers and message/signal/conditional subscriptions on it.
                for event in self.cancel_boundary_timers_on(caught_eik) {
                    events.push(event);
                }
                for event in self.cancel_boundary_message_subscriptions_on(caught_eik) {
                    events.push(event);
                }
                for event in self.cancel_boundary_signal_subscriptions_on(caught_eik) {
                    events.push(event);
                }
                for event in self.cancel_boundary_conditional_subscriptions_on(caught_eik) {
                    events.push(event);
                }
                followups.push(Step::Activate {
                    instance_key,
                    element_id: boundary_id,
                    scope: boundary_scope,
                    via: None,
                });
            }
            // Unhandled: raise an `UNHANDLED_ERROR` incident on the end event's
            // element instance. Its `ElementCompleted` is NOT journaled: the
            // applier would drop the token and the post-drain sweep would
            // complete the instance outright, stranding the incident on a
            // finished instance — whereas the unhandled job-error lifecycle this
            // mirrors keeps the token parked (a job error consumes the JOB, never
            // the token) so resolving the incident re-drives the completion and
            // the throw re-resolves against the (possibly fixed) model. The
            // caller prepended `ElementCompleted` unconditionally; remove it.
            None => {
                events.retain(|e| {
                    !matches!(
                        e,
                        Event::ElementCompleted { element_instance_key, .. }
                            if *element_instance_key == throw_eik
                    )
                });
                let reason = format!("unhandled BPMN error '{error_code}'");
                let incident_key = self.mint_key();
                events.push(Event::IncidentRaised {
                    incident_key,
                    instance_key,
                    element_instance_key: throw_eik,
                    element_id: throw_element_id,
                    kind: state::IncidentKind::UnhandledError,
                    redrive: None,
                    reason,
                    job_key: None,
                    created_at: self.now,
                });
            }
        }
        (events, followups)
    }

    /// Completes a compensation handler and, once its compensation throw event
    /// has no outstanding handlers left, completes that throw event and routes
    /// its token onward (an `intermediateThrowEvent`) or drains it (an
    /// `endEvent`). The handler carries no outgoing flow of its own.
    pub(super) fn finalize_compensation_handler(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        throw_eik: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut events = vec![Event::ElementCompleted {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
            ended_at: 0,
        }];
        let (resume_events, followups) = self.resume_compensation_throw(
            instance_key,
            &element_id,
            throw_eik,
            element_instance_key,
        );
        events.extend(resume_events);
        (events, followups)
    }

    /// Triggers the compensation of an activated throw event: consumes the
    /// subscriptions it targets, activates their handlers and rests the throw
    /// on them, or completes it at once when nothing is left to compensate.
    /// Shared by a throw in the executable graph and one run as an ad-hoc tool
    /// (#633), so the two cannot drift.
    pub(super) fn trigger_compensation(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: ElementId,
        activity_ref: Option<ElementId>,
        scopes: CompensationScopes,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut events: Vec<Event> = Vec::new();
        let mut followups: Vec<Step> = Vec::new();
        // The whole fan-out, computed up front: `(handler element id,
        // minted handler key)` for every handler to activate and
        // `scope_subs` for the triggered scope subscriptions, in
        // trigger order. `consumed` is every subscription the trigger
        // removes (boundary AND scope subscriptions).
        let mut handlers: Vec<ElementId> = Vec::new();
        let mut handler_keys: Vec<Key> = Vec::new();
        let mut handler_scopes: Vec<Key> = Vec::new();
        let mut boundaries: Vec<(ElementId, Key)> = Vec::new();
        let mut scope_subs: Vec<Key> = Vec::new();
        let mut scope_sub_parents: Vec<Key> = Vec::new();
        let mut consumed: Vec<Key> = Vec::new();
        self.plan_compensation_fanout(
            instance_key,
            scopes.plan,
            scopes.enclosing,
            activity_ref.as_deref(),
            &mut handlers,
            &mut handler_keys,
            &mut handler_scopes,
            &mut boundaries,
            &mut scope_subs,
            &mut scope_sub_parents,
            &mut consumed,
        );
        if consumed.is_empty() {
            followups.push(Step::Complete {
                instance_key,
                element_instance_key,
                element_id,
            });
        } else {
            // Compensate in subscription-creation order (oldest first,
            // depth-first into scope subscriptions — Zeebe parity,
            // #2711); every handler activates in this one batch and
            // they run concurrently. Each
            // handler's element-instance key was minted NOW and is
            // journaled with the trigger (#897): the wait binds the
            // throw to the exact handler instances it activated, so a
            // handler completion later routes back to THIS throw even
            // when another throw in the same scope waits on the same
            // handler element id.
            events.push(Event::CompensationTriggered {
                instance_key,
                throw_element_instance_key: element_instance_key,
                throw_element_id: element_id.clone(),
                scope: scopes.wait,
                handlers: handlers.clone(),
                consumed,
                handler_instance_keys: handler_keys.clone(),
                scope_subscriptions: scope_subs,
                handler_scopes,
                scope_subscription_parents: scope_sub_parents,
            });
            // #1424 (Zeebe parity): every triggered compensation
            // boundary event runs its full element lifecycle — in the
            // throw's scope, in trigger order — before any handler
            // activates. Boundaries and handlers run in `scopes.run`
            // (the referenced activity's scope, which differs from the
            // throw's for an event-sub-process throw targeting its
            // enclosing scope), so they see that scope's variables
            // (#2720 review). A boundary is a pass-through here: it opens
            // no scope and carries no state beyond the live token the
            // lifecycle registers and retires.
            for (boundary, boundary_key) in boundaries {
                events.extend(Self::pass_through_lifecycle(
                    instance_key,
                    boundary_key,
                    boundary,
                    scopes.run,
                ));
            }
            // Subscriptions consumed but no handler to run (a
            // targeted multi-instance body that completed zero
            // instances): nothing will route back to this throw, so
            // it completes now instead of waiting forever (#2720).
            let no_handlers = handlers.is_empty();
            for (handler, handler_key) in handlers.into_iter().zip(handler_keys) {
                let (handler_events, handler_followups) =
                    self.activate_with_key(instance_key, handler, scopes.run, handler_key);
                events.extend(handler_events);
                followups.extend(handler_followups);
            }
            if no_handlers {
                followups.push(Step::Complete {
                    instance_key,
                    element_instance_key,
                    element_id,
                });
            }
        }
        (events, followups)
    }

    /// Records that a compensation handler (already emitted its own
    /// `ElementCompleted` by the caller) finished, and — when it was the throw
    /// event's last outstanding handler — completes the compensation throw event
    /// and routes its token onward. Shared by the inline ([`Engine::complete`]) and
    /// deferred ([`Engine::finalize_compensation_handler`]) completion paths.
    /// `handler_eik` binds the completion to the exact handler instance (#897),
    /// so the reducer retires that instance's outstanding entry — never another
    /// handler's that merely shares the element id.
    ///
    /// #901: after the handler retires, any **scope subscription** whose scope
    /// has now fully drained (no triggered subscription left inside it) is
    /// completed bottom-to-top (Zeebe
    /// `completeFlowScopeSubscriptionFromBottomToTop`), which can cascade up
    /// through enclosing scope subscriptions. The throw completes only when
    /// both its handler instances AND its scope subscriptions have drained.
    pub(super) fn resume_compensation_throw(
        &self,
        instance_key: Key,
        handler_element_id: &str,
        throw_eik: Key,
        handler_eik: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let Some(wait) = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.compensation_waits.get(&throw_eik))
        else {
            return (Vec::new(), Vec::new());
        };
        let throw_element_id = wait.throw_element_id.clone();
        // The handler being retired is still counted in `pending_handlers`
        // (the reducer removes it when the event below applies).
        let last_handler = wait.pending_handlers.len() == 1;
        let mut events = vec![Event::CompensationHandlerCompleted {
            instance_key,
            throw_element_instance_key: throw_eik,
            handler_element_id: handler_element_id.to_string(),
            handler_element_instance_key: Some(handler_eik),
        }];
        // Bottom-to-top scope-subscription completion (#901): retire every
        // scope subscription this throw waits on whose nested fan-out has now
        // fully drained, then cascade upward through enclosing scopes.
        let (drained, open) = drain_scope_subscriptions(wait, handler_eik);
        for scope_sub_key in drained {
            events.push(Event::CompensationScopeSubscriptionCompleted {
                instance_key,
                throw_element_instance_key: throw_eik,
                scope_subscription_key: scope_sub_key,
            });
        }
        let mut followups = Vec::new();
        if last_handler && open == 0 {
            // The throw's outstanding handlers are all done: complete it through
            // the normal completion pipeline (`Step::Complete`), exactly like the
            // nothing-to-compensate pass-through path (see `run_activation_body`).
            // Completing inline here would bypass the throw's own end execution
            // listeners, output mappings and boundary disarm; routing through
            // `complete` keeps throw completion semantics consistent with every
            // other element.
            followups.push(Step::Complete {
                instance_key,
                element_instance_key: throw_eik,
                element_id: throw_element_id,
            });
        }
        (events, followups)
    }
}

/// The capability (#4798) under which a compensation throw without an
/// `activityRef` in an event sub-process also compensates the scope around the
/// event sub-process. A replicated partition activates it only through the
/// generic one-way latch (#4237), so every replica switches at the same applied
/// entry. A host no other binary replicates runs it without the latch
/// ([`Engine::set_event_subprocess_enclosing_compensation`]).
pub const EVENT_SUBPROCESS_ENCLOSING_COMPENSATION_CAPABILITY: &str =
    "event-subprocess-enclosing-compensation-v1";

impl Engine {
    /// Whether [`EVENT_SUBPROCESS_ENCLOSING_COMPENSATION_CAPABILITY`] is on, by
    /// this host's choice or the partition's durable activation.
    fn event_subprocess_enclosing_compensation_active(&self) -> bool {
        self.event_subprocess_enclosing_compensation
            || self
                .state
                .activated_capabilities
                .contains(EVENT_SUBPROCESS_ENCLOSING_COMPENSATION_CAPABILITY)
    }

    /// The second scope a whole-scope throw running in `scope` compensates
    /// (#4798, Zeebe `getCompensationScopeKeys`): the one around `scope`, when
    /// `scope` is an event sub-process.
    pub(super) fn compensation_enclosing_scope(
        &self,
        instance_key: Key,
        scope: Key,
    ) -> Option<Key> {
        (self.event_subprocess_enclosing_compensation_active()
            && self
                .element_id_of_instance(instance_key, scope)
                .is_some_and(|id| self.is_event_subprocess(instance_key, &id)))
        .then(|| self.scope_of(instance_key, scope))
    }

    /// Before `step` runs: when it works on an element directly in an event
    /// sub-process of an ad-hoc container, seals the container's finished
    /// paths. One that ended before the capability was active is still unsealed
    /// then. Any step counts, not only an activation: a throw's body also runs
    /// when its listeners finish or its incident is resolved, and an activity
    /// that completes must be recorded after the paths that ended before it.
    ///
    /// This reads the container's whole path history, so only for an event
    /// sub-process with a throw that needs it, which reads the subscriptions
    /// anyway.
    pub(super) fn seal_adhoc_paths_before(
        &mut self,
        log: &mut Vec<Event>,
        queue: &VecDeque<Step>,
        step: &Step,
    ) {
        if !self.event_subprocess_enclosing_compensation_active() {
            return;
        }
        let Some(targets) = self.step_targets(step) else {
            return;
        };
        let instance_key = targets.instance_key;
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return;
        };
        if instance.adhoc_instances.is_empty() {
            return;
        }
        let Some(scope) = targets
            .element_instance
            .or(targets.owner)
            .map(|key| self.scope_of(instance_key, key))
            .or(targets.scope)
        else {
            return;
        };
        self.seal_adhoc_paths_around(log, queue, instance_key, scope);
    }

    /// Before the drain sweep, which completes a sub-process without a step,
    /// completes one in `scope`: as [`Self::seal_adhoc_paths_before`], so that
    /// the sub-process is recorded after the paths that ended before it. The
    /// sweep only runs with no step queued.
    pub(super) fn seal_adhoc_paths_before_sweep(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        scope: Key,
    ) {
        if self.event_subprocess_enclosing_compensation_active() {
            self.seal_adhoc_paths_around(log, &VecDeque::new(), instance_key, scope);
        }
    }

    /// Seals all finished paths of the ad-hoc container around `scope`, when
    /// `scope` is an event sub-process with a throw that needs them.
    fn seal_adhoc_paths_around(
        &mut self,
        log: &mut Vec<Event>,
        queue: &VecDeque<Step>,
        instance_key: Key,
        scope: Key,
    ) {
        let container_key = self.scope_of(instance_key, scope);
        let in_container = self
            .state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.adhoc_instances.contains_key(&container_key));
        if in_container && self.is_enclosing_compensating_event_subprocess(instance_key, scope) {
            self.seal_adhoc_paths(log, queue, instance_key, container_key, usize::MAX);
        }
    }

    /// Whether `scope` is an event sub-process with a compensation throw without
    /// an `activityRef` directly in it.
    fn is_enclosing_compensating_event_subprocess(&self, instance_key: Key, scope: Key) -> bool {
        self.element_id_of_instance(instance_key, scope)
            .filter(|id| self.is_event_subprocess(instance_key, id))
            .zip(self.process_of_instance(instance_key))
            .is_some_and(|(id, process)| {
                process.elements.values().any(|e| {
                    matches!(e.kind, ElementKind::CompensationThrowEvent)
                        && e.parent.as_deref() == Some(id.as_str())
                })
            })
    }

    /// Seals the execution paths that ended in `log[*from..]` (#4798), in a
    /// container that hosts an event sub-process, and moves `from` to the end:
    /// Zeebe records a path's scope subscription when its inner instance
    /// completes, so a throw in the event sub-process finds it. Any other
    /// container's paths are only reachable once it completes, and are sealed
    /// then (`adhoc_path_seal_events`).
    pub(super) fn seal_ended_adhoc_paths(
        &mut self,
        log: &mut Vec<Event>,
        queue: &VecDeque<Step>,
        from: &mut usize,
    ) {
        let start = std::mem::replace(from, log.len());
        if !self.event_subprocess_enclosing_compensation_active() {
            return;
        }
        // Per instance, how many element instances ended, which bounds how many
        // path ends are new, and whether an inner instance completed.
        let mut ended: BTreeMap<Key, (usize, bool)> = BTreeMap::new();
        for event in log.iter().skip(start) {
            let (instance_key, inner_completed) = match event {
                Event::ElementCompleted {
                    instance_key,
                    element_id,
                    ..
                } => (
                    *instance_key,
                    element_id.ends_with(super::ADHOC_INNER_INSTANCE_ID_POSTFIX),
                ),
                Event::ElementTerminated { instance_key, .. } => (*instance_key, false),
                _ => continue,
            };
            let entry = ended.entry(instance_key).or_default();
            entry.0 = entry.0.saturating_add(1);
            entry.1 |= inner_completed;
        }
        for (instance_key, (recent, inner_completed)) in ended {
            if !inner_completed {
                continue;
            }
            let containers: Vec<Key> = self
                .state
                .instances
                .get(&instance_key)
                .map(|i| i.adhoc_instances.keys().copied().collect())
                .unwrap_or_default();
            for container_key in containers {
                if self.adhoc_hosts_event_subprocess(instance_key, container_key) {
                    self.seal_adhoc_paths(log, queue, instance_key, container_key, recent);
                }
            }
        }
        *from = log.len();
    }

    /// Records the scope subscriptions of the finished, unsealed paths among the
    /// container's `recent` newest path ends.
    ///
    /// Paths that ended before the capability was active are unsealed and may
    /// be older than `recent`, and must be recorded first. They exist only
    /// while the container has no path recorded: recording the first one
    /// records them all. So that one reads the whole history, and later ones
    /// only `recent`, until a throw has taken every path. A subscription of
    /// another event sub-process in the container says nothing about paths.
    fn seal_adhoc_paths(
        &mut self,
        log: &mut Vec<Event>,
        queue: &VecDeque<Step>,
        instance_key: Key,
        container_key: Key,
        recent: usize,
    ) {
        let mut seals = self.finished_path_seals(queue, instance_key, container_key, recent);
        let caught_up = self
            .state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.compensable.has_adhoc_path(container_key));
        if !seals.is_empty() && !caught_up && recent < usize::MAX {
            seals = self.finished_path_seals(queue, instance_key, container_key, usize::MAX);
        }
        for event in seals {
            self.emit(log, event);
        }
    }

    /// [`Self::adhoc_recent_path_seal_events`] without the paths whose next
    /// tool is still queued: those have not finished.
    fn finished_path_seals(
        &self,
        queue: &VecDeque<Step>,
        instance_key: Key,
        container_key: Key,
        recent: usize,
    ) -> Vec<Event> {
        let mut seals = self.adhoc_recent_path_seal_events(instance_key, container_key, recent);
        seals.retain(|event| {
            !matches!(event, Event::CompensationSubscriptionCreated {
                    element_instance_key, ..
                } if queue.iter().any(|s| matches!(s, Step::ActivateAdHocTool {
                    path_root: Some(root), ..
                } if *root == *element_instance_key)))
        });
        seals
    }
}

/// The scopes a compensation throw works in. They coincide for an ordinary
/// throw; a throw targeting its event sub-process's enclosing scope, and one
/// run as an ad-hoc tool (#633), differ.
#[derive(Clone, Copy)]
pub(super) struct CompensationScopes {
    /// The throw's own scope, whose teardown drops its wait.
    pub(super) wait: Key,
    /// The scope whose subscriptions are triggered.
    pub(super) plan: Key,
    /// The scope around the throw's event sub-process, whose subscriptions are
    /// triggered as well, in one creation order with those of `plan` (#4798).
    pub(super) enclosing: Option<Key>,
    /// The live scope the boundaries and handlers run in.
    pub(super) run: Key,
}

/// Bottom-to-top scope-subscription drain (#901, Zeebe
/// `completeFlowScopeSubscriptionFromBottomToTop`) for a compensation wait
/// whose handler instance `completing_handler_eik` has just completed.
///
/// A triggered scope subscription is drained when no still-outstanding handler
/// was recorded inside its scope AND no still-outstanding scope subscription
/// is nested directly inside it. This uses the durable handler -> scope and
/// scope-subscription -> parent relationships journaled on the trigger — NOT
/// `compensable`, which the trigger already emptied for every consumed
/// subscription. Retiring an inner scope can make its parent drained, so this
/// iterates to a fixpoint. Returns the drained keys in bottom-to-top order and
/// the count of scope subscriptions that remain outstanding.
pub(super) fn drain_scope_subscriptions(
    wait: &crate::state::CompensationWait,
    completing_handler_eik: Key,
) -> (Vec<Key>, usize) {
    // Scopes of the handler instances still outstanding once the completing
    // one retires. A wait without the aligned binding (pre-#901 journal)
    // carries no scope subscriptions, so the empty fallback is never consulted.
    let remaining_handler_scopes: Vec<Key> =
        if wait.pending_handler_scopes.len() == wait.pending_handler_keys.len() {
            wait.pending_handler_keys
                .iter()
                .zip(&wait.pending_handler_scopes)
                .filter(|(k, _)| **k != completing_handler_eik)
                .map(|(_, s)| *s)
                .collect()
        } else {
            Vec::new()
        };
    let aligned =
        wait.pending_scope_subscription_parents.len() == wait.pending_scope_subscriptions.len();
    let subs = &wait.pending_scope_subscriptions;
    let parent_of = |i: usize| -> Option<Key> {
        if aligned {
            Some(wait.pending_scope_subscription_parents[i])
        } else {
            None
        }
    };
    // Hash-based membership + per-scope open-child counts derived once, so the
    // fixpoint is O(n log n) instead of rescanning every open entry per step.
    let handler_scope_set: BTreeSet<Key> = remaining_handler_scopes.into_iter().collect();
    let mut index_of: BTreeMap<Key, usize> = BTreeMap::new();
    for (i, k) in subs.iter().enumerate() {
        index_of.entry(*k).or_insert(i);
    }
    let mut open_children: BTreeMap<Key, usize> = BTreeMap::new();
    for i in 0..subs.len() {
        if let Some(p) = parent_of(i) {
            *open_children.entry(p).or_default() += 1;
        }
    }
    let eligible = |k: &Key, open_children: &BTreeMap<Key, usize>| {
        !handler_scope_set.contains(k) && open_children.get(k).copied().unwrap_or(0) == 0
    };
    // Lowest-index eligible entry first — the same retirement order as the
    // former "first eligible position" scan (eligibility only ever grows).
    let mut ready: std::collections::BTreeSet<usize> = (0..subs.len())
        .filter(|&i| eligible(&subs[i], &open_children))
        .collect();
    let mut done = vec![false; subs.len()];
    let mut drained = Vec::new();
    while let Some(i) = ready.pop_first() {
        if done[i] {
            continue;
        }
        done[i] = true;
        drained.push(subs[i]);
        if let Some(p) = parent_of(i) {
            if let Some(n) = open_children.get_mut(&p) {
                *n = n.saturating_sub(1);
            }
            if let Some(&pi) = index_of.get(&p) {
                if !done[pi] && eligible(&p, &open_children) {
                    ready.insert(pi);
                }
            }
        }
    }
    let open = subs.len() - drained.len();
    (drained, open)
}
