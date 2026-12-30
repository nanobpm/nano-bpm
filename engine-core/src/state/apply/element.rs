//! Element-family appliers: element lifecycle, sequence flows, joins, multi-instance, ad-hoc and compensation.

use crate::event::Event;
use crate::model::{ElementId, Value};
use crate::state::ended_elements::EndedElement;
use crate::state::types::*;

/// Keeps the element instances that end now (#4957): `element`, or every open
/// one of the instance. Call it while hot state still holds them. A parked join
/// never activated, so it has no element instance to report.
pub(super) fn record_ended(
    state: &mut State,
    instance_key: Key,
    element: Option<(Key, &ElementId)>,
    ended_at: u64,
    completed: bool,
) {
    if !state.ended_elements.is_recording() {
        return;
    }
    let Some(instance) = state.instances.get(&instance_key) else {
        return;
    };
    // A legacy instance pins no definition: name the one it resolves to.
    let process_definition_key = state.migration_source_key(instance);
    let ended = |(element_instance_key, element_id): (Key, &ElementId)| EndedElement {
        instance_key,
        parent_instance_key: instance.parent_process_instance_key.unwrap_or(0),
        element_instance_key,
        element_id: element_id.clone(),
        scope: instance
            .scopes
            .get(&element_instance_key)
            .copied()
            .unwrap_or(0),
        process_id: instance.process_id.clone(),
        process_definition_key,
        started_at: instance
            .element_started_at
            .get(&element_instance_key)
            .copied()
            .unwrap_or(0),
        ended_at,
        completed,
    };
    let reported = |key: &Key| !instance.parked_joins.contains(key);
    match element {
        Some(one) => {
            if reported(&one.0) {
                state.ended_elements.push(ended(one));
            }
        }
        None => {
            for (key, element_id) in instance.active.iter().filter(|(key, _)| reported(key)) {
                state.ended_elements.push(ended((*key, element_id)));
            }
        }
    }
}

pub(super) fn apply_element(state: &mut State, event: &Event) {
    match event {
        // COMPLETING / TERMINATING are transient transitions with no state
        // change, except that a compensating ad-hoc container can stay
        // COMPLETING while it takes new tools (#633).
        Event::ElementTerminating { .. } => {}
        Event::ElementCompleting {
            instance_key,
            element_instance_key,
            element_id,
        } => {
            let compensates = state.instances.get(instance_key).is_some_and(|i| {
                i.adhoc_instances.contains_key(element_instance_key)
                    && state.definition_for(i).is_some_and(|p| {
                        p.definition
                            .adhoc
                            .iter()
                            .any(|d| d.container_id == *element_id && d.compensation)
                    })
            });
            if compensates {
                if let Some(adhoc) = state
                    .instances
                    .get_mut(instance_key)
                    .and_then(|i| i.adhoc_instances.get_mut(element_instance_key))
                {
                    adhoc.completing = true;
                }
            }
        }

        // ACTIVATING registers the live token (an activation-time incident parks
        // it here, before ACTIVATED); ACTIVATED re-registers it idempotently.
        Event::ElementActivating {
            instance_key,
            element_instance_key,
            element_id,
            scope,
            started_at,
            race,
        } => {
            register_token(
                state,
                *instance_key,
                *element_instance_key,
                element_id,
                *scope,
            );
            let latched = state.event_gateway_runtime_latched;
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance.last_root_completed = None;
                instance.activating.insert(*element_instance_key);
                if *started_at != 0 {
                    instance
                        .element_started_at
                        .insert(*element_instance_key, *started_at);
                }
                if latched {
                    instance.latched_activations.insert(*element_instance_key);
                }
                if let Some(gateway) = race {
                    instance.races.insert(*element_instance_key, *gateway);
                }
            }
        }
        Event::ElementActivated {
            instance_key,
            element_instance_key,
            element_id,
            scope,
        } => {
            register_token(
                state,
                *instance_key,
                *element_instance_key,
                element_id,
                *scope,
            );
            let latched = state.event_gateway_runtime_latched;
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance.last_root_completed = None;
                instance.activating.remove(element_instance_key);
                if latched {
                    instance.latched_activations.insert(*element_instance_key);
                }
            }
        }

        // A terminated element (#1535) leaves the token exactly as a completed
        // one: the difference is only in what the engine does next (no
        // outgoing flow), never in the state the token leaves behind.
        Event::ElementCompleted {
            instance_key,
            element_instance_key,
            ..
        }
        | Event::ElementTerminated {
            instance_key,
            element_instance_key,
            ..
        } => {
            // #2118: a call activity leaving its token consumes (or drops)
            // its retained release.
            state.remove_pending_call_release(*element_instance_key);
            if let Event::ElementCompleted {
                element_id,
                ended_at,
                ..
            }
            | Event::ElementTerminated {
                element_id,
                ended_at,
                ..
            } = event
            {
                let completed = matches!(event, Event::ElementCompleted { .. });
                record_ended(
                    state,
                    *instance_key,
                    Some((*element_instance_key, element_id)),
                    *ended_at,
                    completed,
                );
            }
            if let Some(instance) = state.instances.get_mut(instance_key) {
                // #2165: remember a root-scope completion as the last step;
                // anything else (a nested or terminated element) clears it.
                instance.last_root_completed = match event {
                    Event::ElementCompleted { element_id, .. }
                        if !instance.scopes.contains_key(element_instance_key) =>
                    {
                        Some(element_id.clone())
                    }
                    _ => None,
                };
                instance.active.remove(element_instance_key);
                instance.element_started_at.remove(element_instance_key);
                instance.activating.remove(element_instance_key);
                instance.latched_activations.remove(element_instance_key);
                let parent_scope = instance.scopes.remove(element_instance_key);
                instance.parked_joins.remove(element_instance_key);
                // An ad-hoc tool's `#innerInstance` ending drops its path seed
                // (#2906) at teardown (#3082). The inner wrapper's scope is its
                // owning container, so one keyed lookup suffices: O(log n), not
                // a probe of every container per teardown.
                if let Some(adhoc) =
                    parent_scope.and_then(|parent| instance.adhoc_instances.get_mut(&parent))
                {
                    adhoc.path_seeds.remove(element_instance_key);
                    if let Some(root) = adhoc.path_roots.remove(element_instance_key) {
                        adhoc.path_ends.push(root);
                    }
                }
                // Zeebe drops a scope's local variables (an activity's input
                // mappings, a sub-process's or multi-instance child's locals) when
                // the element completes. A no-op for elements that never opened a
                // scope.
                instance.scope_parents.remove(element_instance_key);
                instance.scope_variables.remove(element_instance_key);
                // A split gateway's carried activation-time selection (#1402)
                // dies with it. A no-op for every other element.
                instance.gateway_routes.remove(element_instance_key);
                // An armed catch leaves its event-based gateway race (#1676).
                instance.races.remove(element_instance_key);
                // A gateway's owned subscriptions (#2003) die with it.
                instance.gateway_subscriptions.remove(element_instance_key);
                // A triggered catch consumed its gateway's trigger (#2004); a
                // gateway terminated before activating its catch drops it.
                let terminated = matches!(event, Event::ElementTerminated { .. });
                instance.gateway_triggers.retain(|gateway, trigger| {
                    trigger.catch_element_instance_key != *element_instance_key
                        && !(terminated && gateway == element_instance_key)
                });
                // An event sub-process container's held start payload dies
                // with the container (normal completion or interrupt teardown).
                instance.esp_held_payloads.remove(element_instance_key);
            }
        }

        // A split gateway's activation-time routing selection (#1402): record it
        // so completion takes exactly these flows instead of re-evaluating the
        // conditions.
        Event::GatewayRouteSelected {
            instance_key,
            element_instance_key,
            flows,
            ..
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance
                    .gateway_routes
                    .insert(*element_instance_key, flows.clone());
            }
        }

        // Gateway-owned subscriptions (#2003): opened on the gateway's element
        // instance, all deleted once one of them fires.
        Event::EventGatewaySubscriptionsOpened {
            instance_key,
            gateway_element_instance_key,
            catch_element_ids,
            ..
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance
                    .gateway_subscriptions
                    .insert(*gateway_element_instance_key, catch_element_ids.clone());
            }
        }
        Event::EventGatewayTriggered {
            instance_key,
            gateway_element_instance_key,
            catch_element_id,
            catch_element_instance_key,
            variables,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance
                    .gateway_subscriptions
                    .remove(gateway_element_instance_key);
                instance.gateway_triggers.insert(
                    *gateway_element_instance_key,
                    GatewayTrigger {
                        catch_element_id: catch_element_id.clone(),
                        catch_element_instance_key: *catch_element_instance_key,
                        variables: variables.clone(),
                    },
                );
            }
        }

        Event::EventGatewayTriggerDiscarded {
            instance_key,
            catch_element_instance_key,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance
                    .gateway_triggers
                    .retain(|_, t| t.catch_element_instance_key != *catch_element_instance_key);
            }
        }

        // Sequence flows are routing facts; token bookkeeping happens via the
        // activate/complete of the elements they connect.
        Event::SequenceFlowTaken { instance_key, .. } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance.last_root_completed = None;
            }
        }

        Event::ParallelJoinOpened {
            instance_key,
            element_instance_key,
            element_id,
            scope,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                // The join's flow-scope instance: carried since #1244; a
                // pre-#1244 join activated visibly, registering its scope.
                let flow_scope = scope
                    .or_else(|| instance.scopes.get(element_instance_key).copied())
                    .unwrap_or(0);
                // Arrivals a legacy (pre-#1580) journal counted before this
                // open named no scope; they belong to this join.
                instance.rekey_unresolved_join(element_id, flow_scope);
                instance.join_instances.insert(
                    JoinKey::new(flow_scope, element_id.as_str()),
                    *element_instance_key,
                );
                // A parked join (#1244) holds its tokens in its flow scope
                // without activating: register the key as live, but not as an
                // activated element instance.
                if let Some(scope) = scope {
                    instance
                        .active
                        .insert(*element_instance_key, element_id.clone());
                    if *scope != 0 {
                        instance.scopes.insert(*element_instance_key, *scope);
                    }
                    instance.parked_joins.insert(*element_instance_key);
                }
            }
        }

        Event::ParallelJoinTokenArrived {
            instance_key,
            element_id,
            flow,
            scope,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                let key = join_key(instance, element_id, *scope);
                match flow {
                    Some(flow) => instance
                        .join_flow_arrivals
                        .entry(key)
                        .or_default()
                        .record(flow),
                    None => *instance.join_counts.entry(key).or_insert(0) += 1,
                }
            }
        }

        Event::ParallelJoinReset {
            instance_key,
            element_id,
            scope,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                let key = join_key(instance, element_id, *scope);
                instance.join_counts.remove(&key);
                instance.join_flow_arrivals.remove(&key);
                // A reset parked join (#1244) never activated, so its tokens
                // simply vanish with it: nothing completes or terminates.
                // Drop EVERY parked key of this element in this flow scope, not
                // just the one `join_instances` names: migration can merge two
                // waiting joins onto one target, keeping both keys in `active`
                // but only one in `join_instances`. A parked join of the same
                // element in ANOTHER scope instance is a different join (#1580).
                instance.join_instances.remove(&key);
                let parked: Vec<_> = instance
                    .parked_joins
                    .iter()
                    .copied()
                    .filter(|eik| {
                        instance.active.get(eik) == Some(element_id)
                            // A legacy (scope-less) reset was element-wide.
                            && (scope.is_none()
                                || instance.scopes.get(eik).copied().unwrap_or(0) == key.scope)
                    })
                    .collect();
                for eik in parked {
                    instance.parked_joins.remove(&eik);
                    instance.active.remove(&eik);
                    instance.element_started_at.remove(&eik);
                    instance.activating.remove(&eik);
                    instance.latched_activations.remove(&eik);
                    instance.scopes.remove(&eik);
                    // A modification's seeded join activation opens a
                    // variable scope on the parked key before the guard
                    // evaluates; the reset bypasses `ElementCompleted`
                    // (which drops scopes), so drop them here or the
                    // seeded locals orphan in `scope_parents` /
                    // `scope_variables` and leak into snapshots.
                    instance.scope_parents.remove(&eik);
                    instance.scope_variables.remove(&eik);
                }
            }
        }

        Event::ParallelJoinFired {
            instance_key,
            element_id,
            scope,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                let key = join_key(instance, element_id, *scope);
                // Unidentified arrivals predate per-flow counting and were
                // consumed wholesale, as before #1233.
                instance.join_counts.remove(&key);
                if let Some(arrivals) = instance.join_flow_arrivals.get_mut(&key) {
                    arrivals.consume_one_each();
                    if arrivals.is_empty() {
                        instance.join_flow_arrivals.remove(&key);
                    }
                }
                instance.join_instances.remove(&key);
                // A legacy (scope-less) firing left any surplus in the
                // element's single slot, which the next open adopts wherever
                // it opens: its scope is unknown until then.
                if scope.is_none() && key.scope != UNRESOLVED_JOIN_SCOPE {
                    instance.collapse_legacy_join(element_id);
                }
            }
        }

        // A compensable activity completed: remember it (in completion order) so
        // a later compensation throw event can run its handler.
        Event::CompensationSubscriptionCreated {
            instance_key,
            element_instance_key,
            element_id,
            handler,
            scope,
            scope_subscription,
            boundary_id,
            multi_instance_body,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance.compensable.push(CompensationSubscription {
                    multi_instance_body: *multi_instance_body,
                    element_instance_key: *element_instance_key,
                    element_id: element_id.clone(),
                    handler: handler.clone(),
                    scope: *scope,
                    scope_subscription: *scope_subscription,
                    boundary_id: boundary_id.clone(),
                });
            }
        }

        // A compensation throw event fired: consume the compensable subscriptions
        // it triggered and record the handlers it now waits on.
        Event::CompensationTriggered {
            instance_key,
            throw_element_instance_key,
            throw_element_id,
            scope,
            handlers,
            consumed,
            handler_instance_keys,
            scope_subscriptions,
            handler_scopes,
            scope_subscription_parents,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                // A whole-scope fan-out consumes every nested subscription, so
                // index it once: a per-subscription linear scan would make this
                // reducer quadratic in the number of compensable children.
                let consumed: std::collections::BTreeSet<Key> = consumed.iter().copied().collect();
                instance
                    .compensable
                    .retain(|c| !consumed.contains(&c.element_instance_key));
                // A throw that found nothing to compensate completes at once
                // (`Step::Complete`), which never clears a wait: so only record
                // a wait when there is something to wait on, or it leaks.
                if !handlers.is_empty() || !scope_subscriptions.is_empty() {
                    instance.compensation_waits.insert(
                        *throw_element_instance_key,
                        CompensationWait {
                            throw_element_id: throw_element_id.clone(),
                            scope: *scope,
                            pending_handlers: handlers.clone(),
                            pending_handler_keys: handler_instance_keys.clone(),
                            pending_scope_subscriptions: scope_subscriptions.clone(),
                            pending_handler_scopes: handler_scopes.clone(),
                            pending_scope_subscription_parents: scope_subscription_parents.clone(),
                        },
                    );
                }
            }
        }

        // A compensation handler completed: drop it from its throw's outstanding
        // set, and drop the wait entirely once the last handler is done.
        Event::CompensationHandlerCompleted {
            instance_key,
            throw_element_instance_key,
            handler_element_id,
            handler_element_instance_key,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                let done = if let Some(wait) = instance
                    .compensation_waits
                    .get_mut(throw_element_instance_key)
                {
                    // #897: match by the handler's element-instance key when the
                    // wait carries the binding (post-#897 journals); a pre-#897
                    // replayed wait has no keys and matches by element id only —
                    // even when the completion event itself carries a key (a
                    // legacy wait restored and resumed under the current build).
                    let pos = match handler_element_instance_key {
                        Some(key) if !wait.pending_handler_keys.is_empty() => {
                            wait.pending_handler_keys.iter().position(|k| k == key)
                        }
                        _ => wait
                            .pending_handlers
                            .iter()
                            .position(|h| h == handler_element_id),
                    };
                    if let Some(pos) = pos {
                        wait.pending_handlers.remove(pos);
                        if pos < wait.pending_handler_keys.len() {
                            wait.pending_handler_keys.remove(pos);
                        }
                        if pos < wait.pending_handler_scopes.len() {
                            wait.pending_handler_scopes.remove(pos);
                        }
                    }
                    wait.pending_handlers.is_empty() && wait.pending_scope_subscriptions.is_empty()
                } else {
                    false
                };
                if done {
                    instance
                        .compensation_waits
                        .remove(throw_element_instance_key);
                }
            }
        }

        // A triggered scope subscription (#901) completed: the nested
        // compensation fan-out inside its scope has fully drained. Retire it
        // from its throw's outstanding set — bottom-to-top, exactly as Zeebe's
        // `completeFlowScopeSubscriptionFromBottomToTop` — and drop the wait
        // once nothing (handlers or scope subscriptions) is left outstanding.
        Event::CompensationScopeSubscriptionCompleted {
            instance_key,
            throw_element_instance_key,
            scope_subscription_key,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                let done = if let Some(wait) = instance
                    .compensation_waits
                    .get_mut(throw_element_instance_key)
                {
                    if let Some(pos) = wait
                        .pending_scope_subscriptions
                        .iter()
                        .position(|k| k == scope_subscription_key)
                    {
                        wait.pending_scope_subscriptions.remove(pos);
                        if pos < wait.pending_scope_subscription_parents.len() {
                            wait.pending_scope_subscription_parents.remove(pos);
                        }
                    }
                    wait.pending_handlers.is_empty() && wait.pending_scope_subscriptions.is_empty()
                } else {
                    false
                };
                if done {
                    instance
                        .compensation_waits
                        .remove(throw_element_instance_key);
                }
            }
        }

        // A sub-process scope was torn down: drop the compensation state scoped to
        // it (or a nested scope). Mirrors the whole-instance
        // `ProcessInstanceTerminated` sweep, but bounded to the terminated
        // sub-process — `scopes` is the terminated scope plus its descendants, so
        // any completed-activity subscription or pending handler wait belonging to
        // one of them is removed, leaving the still-live parent's compensation
        // state intact. A wait in a SURVIVING scope that was resting on a
        // scope subscription inside the torn-down scope (#901) must also drop
        // that dangling reference — the scope it points at no longer exists, so
        // it can never retire — and the wait completes when nothing else is
        // outstanding.
        Event::ScopedCompensationCleared {
            instance_key,
            scopes,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                let scope_set: std::collections::BTreeSet<Key> = scopes.iter().copied().collect();
                instance
                    .compensable
                    .retain(|c| !scope_set.contains(&c.scope));
                instance
                    .compensation_waits
                    .retain(|_, w| !scope_set.contains(&w.scope));
                // Retire dangling scope-subscription references on the surviving
                // waits, then drop any wait left with nothing outstanding.
                let mut emptied = Vec::new();
                for (throw_eik, wait) in instance.compensation_waits.iter_mut() {
                    // Keep the parent list positionally aligned (#901).
                    let aligned = wait.pending_scope_subscription_parents.len()
                        == wait.pending_scope_subscriptions.len();
                    let mut i = 0;
                    while i < wait.pending_scope_subscriptions.len() {
                        if scope_set.contains(&wait.pending_scope_subscriptions[i]) {
                            wait.pending_scope_subscriptions.remove(i);
                            if aligned {
                                wait.pending_scope_subscription_parents.remove(i);
                            }
                        } else {
                            i += 1;
                        }
                    }
                    if wait.pending_handlers.is_empty()
                        && wait.pending_scope_subscriptions.is_empty()
                    {
                        emptied.push(*throw_eik);
                    }
                }
                for throw_eik in emptied {
                    instance.compensation_waits.remove(&throw_eik);
                }
            }
        }

        // A multi-instance body activated: record its runtime state so subsequent
        // child spawns/completions and the body's completion are reconstructable.
        Event::MultiInstanceActivated {
            instance_key,
            body_key,
            element_id,
            sequential,
            items,
            input_element,
            output_collection,
            output_element,
            completion_condition,
            cancel_remaining_instances,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                let total = items.len();
                instance.multi_instances.insert(
                    *body_key,
                    MultiInstanceState {
                        element_id: element_id.clone(),
                        sequential: *sequential,
                        items: items.clone(),
                        output_collection: output_collection.clone(),
                        output_element: output_element.clone(),
                        completion_condition: completion_condition.clone(),
                        cancel_remaining_instances: *cancel_remaining_instances,
                        input_element: input_element.clone(),
                        spawned: 0,
                        active: std::collections::BTreeSet::new(),
                        child_indices: std::collections::BTreeMap::new(),
                        output_values: vec![None; total],
                        completion_condition_fulfilled: false,
                    },
                );
            }
        }

        // The declared completion condition fired with
        // `cancelRemainingInstances=false`: latch the fulfilment so the body
        // stops re-evaluating the condition and completes once its outstanding
        // children drain.
        Event::MultiInstanceCompletionConditionFulfilled {
            instance_key,
            body_key,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                if let Some(mi) = instance.multi_instances.get_mut(body_key) {
                    mi.completion_condition_fulfilled = true;
                }
            }
        }

        // A multi-instance child activated: register its own variable scope
        // (holding its `inputElement`/`loopCounter` bindings, parented to the
        // body scope) and mark it active in the body it belongs to.
        Event::MultiInstanceChildActivated {
            instance_key,
            body_key,
            child_key,
            index,
            local_variables,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance.scope_parents.insert(*child_key, *body_key);
                instance
                    .scope_variables
                    .insert(*child_key, local_variables.clone());
                if let Some(mi) = instance.multi_instances.get_mut(body_key) {
                    mi.active.insert(*child_key);
                    mi.child_indices.insert(*child_key, *index);
                    mi.spawned = mi.spawned.max(*index + 1);
                }
            }
        }

        // A multi-instance child completed: collect its output at its index and
        // drop it from the active set. Its local scope is torn down by the
        // child's `ElementCompleted` event.
        Event::MultiInstanceChildCompleted {
            instance_key,
            body_key,
            child_key,
            index,
            output,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                if let Some(mi) = instance.multi_instances.get_mut(body_key) {
                    mi.active.remove(child_key);
                    mi.child_indices.remove(child_key);
                    if let Some(slot) = mi.output_values.get_mut(*index) {
                        *slot = output.clone();
                    }
                }
            }
        }

        // A multi-instance body completed: drop its runtime state. The aggregated
        // output and the outgoing flow are carried by surrounding events.
        Event::MultiInstanceCompleted {
            instance_key,
            body_key,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance.multi_instances.remove(body_key);
            }
        }

        // An ad-hoc container activated: register its runtime state. Its variable
        // scope is registered separately by the surrounding
        // `VariableScopeCreated` (the container element instance is the scope).
        Event::AdHocActivated {
            instance_key,
            container_key,
            element_id,
            output_collection,
            output_element,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance.adhoc_instances.insert(
                    *container_key,
                    AdHocState {
                        element_id: element_id.clone(),
                        output_collection: output_collection.clone(),
                        output_element: output_element.clone(),
                        active: std::collections::BTreeSet::new(),
                        iterations: 0,
                        completion_condition_fulfilled: false,
                        path_seeds: std::collections::BTreeMap::new(),
                        path_roots: std::collections::BTreeMap::new(),
                        path_ends: Vec::new(),
                        completing: false,
                        cancelled: false,
                        interrupted: false,
                        outputs_applied: false,
                    },
                );
            }
        }

        // An ad-hoc tool child activated: register its own variable scope (holding
        // the activate-element seed variables, parented to the container scope)
        // and mark it active in its container.
        Event::AdHocToolActivated {
            instance_key,
            container_key,
            child_key,
            local_variables,
            path_seed,
            path_root,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                // The tool's flow scope is its `#innerInstance` (set by its
                // `ElementActivating`): key the path seed by it, so the tool and
                // any boundary parked in that inner instance share it (#2906).
                if !path_seed.is_empty() {
                    if let Some(inner) = instance.scopes.get(child_key).copied() {
                        if let Some(adhoc) = instance.adhoc_instances.get_mut(container_key) {
                            adhoc.path_seeds.insert(inner, path_seed.clone());
                        }
                    }
                }
                if let (Some(root), Some(inner)) =
                    (path_root, instance.scopes.get(child_key).copied())
                {
                    if let Some(adhoc) = instance.adhoc_instances.get_mut(container_key) {
                        adhoc.path_roots.insert(inner, *root);
                    }
                }
                // A compensation throw's inner instance is a variable scope of
                // its own (#633): the throw reads the path's values through it,
                // so it sees what its handlers wrote.
                let parent = instance
                    .scopes
                    .get(child_key)
                    .copied()
                    .filter(|inner| instance.scope_parents.contains_key(inner))
                    .unwrap_or(*container_key);
                instance.scope_parents.insert(*child_key, parent);
                instance
                    .scope_variables
                    .insert(*child_key, local_variables.clone());
                if let Some(adhoc) = instance.adhoc_instances.get_mut(container_key) {
                    adhoc.active.insert(*child_key);
                    // New work: the container's outputs are due again.
                    adhoc.outputs_applied = false;
                }
            }
        }

        // An ad-hoc tool child completed: append its output to the container's
        // `outputCollection` variable (the single source of truth, seeded to an
        // empty array on activation and visible in the container scope mid-run)
        // and drop it from the active set. Its local scope is torn down by the
        // child's `ElementCompleted` event. This applier only ever runs once the
        // append is known to be safe: `complete_adhoc_tool` DEFERS emitting
        // `AdHocToolCompleted` until its type guard confirms the target is an
        // array (parking a retry-on-resolve incident on the tool otherwise), so
        // the `Value::List` match below always holds for a declared collection.
        // A non-list is therefore only reachable when no collection is declared or
        // `output` is `None`, in which case nothing is appended (the output is
        // discarded, matching the pre-collection behaviour).
        Event::AdHocToolCompleted {
            instance_key,
            container_key,
            child_key,
            output,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                let name = instance
                    .adhoc_instances
                    .get(container_key)
                    .and_then(|a| a.output_collection.clone());
                if let Some(adhoc) = instance.adhoc_instances.get_mut(container_key) {
                    adhoc.active.remove(child_key);
                    // Path seeds are dropped when their inner instance ends
                    // (`ElementCompleted`/`ElementTerminated`), not swept here (#3082).
                }
                if let (Some(name), Some(value)) = (name, output) {
                    if let Some(Value::List(list)) = instance
                        .scope_variables
                        .get_mut(container_key)
                        .and_then(|m| m.get_mut(&name))
                    {
                        list.push(value.clone());
                    }
                }
            }
        }

        // The declared completion condition was satisfied with
        // `cancelRemainingInstances=false`: latch it so the container stops
        // activating new tools and completes once its children drain.
        Event::AdHocCompletionConditionFulfilled {
            instance_key,
            container_key,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                if let Some(adhoc) = instance.adhoc_instances.get_mut(container_key) {
                    adhoc.completion_condition_fulfilled = true;
                }
            }
        }

        // An interrupting event sub-process took the container over (#4717).
        Event::AdHocInterrupted {
            instance_key,
            container_key,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                if let Some(adhoc) = instance.adhoc_instances.get_mut(container_key) {
                    adhoc.interrupted = true;
                }
            }
        }

        // The container completes once the tools that hold it open drain.
        Event::AdHocCompletionDeferred {
            instance_key,
            container_key,
            cancelled,
        } => {
            if let Some(adhoc) = state
                .instances
                .get_mut(instance_key)
                .and_then(|i| i.adhoc_instances.get_mut(container_key))
            {
                adhoc.completing = true;
                adhoc.cancelled |= *cancelled;
            }
        }

        // The ad-hoc container's agent job re-emitted for the next turn: bump the
        // iteration counter.
        Event::AdHocIterated {
            instance_key,
            container_key,
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                if let Some(adhoc) = instance.adhoc_instances.get_mut(container_key) {
                    adhoc.iterations = adhoc.iterations.saturating_add(1);
                }
            }
        }

        // An ad-hoc container completed: drop its runtime state. The aggregated
        // output and the outgoing flow are carried by surrounding events.
        Event::AdHocCompleted {
            instance_key,
            container_key,
            ..
        } => {
            if let Some(instance) = state.instances.get_mut(instance_key) {
                instance.adhoc_instances.remove(container_key);
            }
        }
        _ => unreachable!(),
    }
}

/// Registers a live token (ACTIVATING or ACTIVATED — idempotent).
fn register_token(
    state: &mut State,
    instance_key: crate::state::Key,
    element_instance_key: crate::state::Key,
    element_id: &crate::model::ElementId,
    scope: crate::state::Key,
) {
    if let Some(instance) = state.instances.get_mut(&instance_key) {
        instance
            .active
            .insert(element_instance_key, element_id.clone());
        // A non-zero scope records the enclosing sub-process instance.
        if scope != 0 {
            instance.scopes.insert(element_instance_key, scope);
        }
        // A parked join activating is no longer parked (#1244).
        instance.parked_joins.remove(&element_instance_key);
    }
}

/// The join a join event addresses: `element_id` in its flow-scope instance
/// (#1580), or — for a legacy scope-less event — the element's single slot.
fn join_key(instance: &mut ProcessInstance, element_id: &str, scope: Option<Key>) -> JoinKey {
    match scope {
        Some(scope) => JoinKey::new(scope, element_id),
        // A legacy (pre-#1580) record addresses the element's single slot.
        None => instance.collapse_legacy_join(element_id),
    }
}
