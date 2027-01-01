//! Multi-instance bodies and children: activation, completion, collection overlay and cancellation.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::mi_start;
use super::resolve::JobProps;
use super::{boundary, call_activity, expression, resolve, Engine, Step};
use crate::event::Event;
use crate::model::{ElementId, ElementKind, Value};
use crate::state::{self, Key};

impl Engine {
    /// Opens a multi-instance body: evaluates the input collection and fans out
    /// one child of the activity per item. A non-list result or an evaluation
    /// error is an EXTRACT_VALUE_ERROR incident on the still-ACTIVATING body
    /// (Zeebe `MultiInstanceBodyProcessor`, #1398). Children run in the
    /// body's scope; parallel bodies spawn every child at once, sequential bodies
    /// spawn the first and chain the rest at each child's completion.
    /// Opens a multi-instance body under `body_key`. Callers that mint the
    /// element-instance key BEFORE activation pass it through (the
    /// compensation-throw path mints its handler keys before emitting
    /// `CompensationTriggered`, so the journaled `handler_instance_keys` binding
    /// (#897) names the body instance the activation actually opens — otherwise
    /// the persisted wait would bind a key no handler activation ever uses and
    /// the body's completion could never retire that wait).
    pub(super) fn activate_multi_instance_body(
        &mut self,
        instance_key: Key,
        element_id: String,
        scope: Key,
        mi: crate::model::MultiInstance,
        body_key: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut events = vec![
            Event::ElementActivating {
                instance_key,
                element_instance_key: body_key,
                element_id: element_id.clone(),
                scope,
                race: None,
                started_at: 0,
            },
            // No `ElementActivated` yet: Zeebe's `MultiInstanceBodyProcessor`
            // evaluates the body's input mappings, input collection and boundary
            // subscriptions while ACTIVATING, so a failure parks the body there
            // (#1398). `run_mi_body_activation` emits ACTIVATED once they hold.
            // The multi-instance body is a variable scope: its children run inside
            // it and its `outputCollection` accumulates here.
            Event::VariableScopeCreated {
                instance_key,
                scope_key: body_key,
                parent_scope_key: scope,
            },
        ];
        let (fanout_events, followups) =
            self.run_mi_body_activation(instance_key, element_id, body_key, scope, mi);
        events.extend(fanout_events);
        (events, followups)
    }

    /// Runs a multi-instance body's activation body: applies the activity's own
    /// input mappings (local to the body scope), evaluates the input collection,
    /// emits `MultiInstanceActivated`, gates on the body's `start` listeners, and
    /// fans out the children. Split out of [`Engine::activate_multi_instance_body`] so a
    /// resolved body input-mapping incident can re-drive it
    /// ([`Step::RetryMiBodyActivation`]) without re-emitting the body's
    /// `ElementActivating`/`ElementActivated`/`VariableScopeCreated`.
    ///
    /// The body evaluates the activity's mappings only to feed the input
    /// collection; the mappings are authoritatively applied — and their eval
    /// failures raised as incidents — per child in [`Engine::activate_mi_child`], where
    /// `inputElement`/`loopCounter` are bound. A body-level mapping that fails
    /// **because** it references those not-yet-bound per-child bindings is
    /// *tolerated* (skipped); a mapping that fails for any other reason is a
    /// *genuine* failure and raises an `IO_MAPPING_ERROR` incident rather than
    /// silently projecting an empty collection (#946).
    pub(super) fn run_mi_body_activation(
        &mut self,
        instance_key: Key,
        element_id: String,
        body_key: Key,
        scope: Key,
        mi: crate::model::MultiInstance,
    ) -> (Vec<Event>, Vec<Step>) {
        // Every body activation — including an empty one, which never reaches
        // `activate_body_with_vars` — is charged to the per-drain activation
        // budget (#2301). Once spent, park the body; resolution re-drives this
        // body activation (`MiBodyActivation`) with a fresh budget.
        if self.charge_activation(instance_key) == super::step_budget::Admission::Park {
            let mut incident = self.step_budget_incident(instance_key, body_key, element_id);
            if let Event::IncidentRaised { redrive, .. } = &mut incident {
                *redrive = Some(state::IoMappingRedrive::MiBodyActivation);
            }
            return (vec![incident], Vec::new());
        }
        let mut events = Vec::new();
        let already_activated = self
            .state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.multi_instances.contains_key(&body_key));
        // Input mappings on the activity apply once, on body activation, LOCAL to
        // the body scope (Zeebe semantics), so they feed the input collection and
        // the children without leaking to the parent scope. Their source
        // expressions are evaluated against the body's *enclosing* scope view, so
        // a multi-instance activity nested in a sub-process can read that
        // sub-process's locals.
        //
        // A body whose scope is already registered (a re-drive, or a body a
        // process-instance modification opened and seeded with element-scoped
        // variables) evaluates in its own scope view, so those seeded locals are
        // visible; on a first activation the body scope is not registered yet
        // and holds no locals, so this is the enclosing view.
        let view_scope = if self
            .state
            .instances
            .get(&instance_key)
            .map(|i| i.scope_parents.contains_key(&body_key))
            .unwrap_or(false)
        {
            body_key
        } else {
            scope
        };
        let enclosing_vars = self.variables_for_element(instance_key, view_scope);
        // A CALL ACTIVITY's `zeebe:input` mappings seed only its isolated child
        // PROCESS scope — they are applied once in `spawn_call_activity_child` per
        // child, never local to the MI body scope. Applying them here would leak
        // the callee's own input-mapped locals into the body scope (which every
        // child inherits), so the callee-id `=calledElement` expression and the
        // per-child spawn would see them and a self-referencing mapping would
        // compound across the body → child re-evaluation (#1175). Mirrors the
        // normal activation path (`activate_body`), which likewise skips a call
        // activity's inputs. The input collection is evaluated without them.
        let is_call_activity = matches!(
            self.element_kind(instance_key, &element_id),
            Some(ElementKind::CallActivity { .. })
        );
        let inputs = if is_call_activity {
            Vec::new()
        } else {
            self.io_inputs(instance_key, &element_id)
        };
        let input_updates = if inputs.is_empty() {
            BTreeMap::new()
        } else {
            // Tolerate a mapping that fails because it references a per-child
            // binding (`loopCounter` / the configured `inputElement`) absent at the
            // body level — it is applied authoritatively per child. A mapping that
            // fails for any other reason is a genuine failure: park the body on an
            // `IO_MAPPING_ERROR` incident whose resolution re-drives this body
            // activation (#946).
            let mut tolerated = std::collections::BTreeSet::new();
            tolerated.insert("loopCounter".to_string());
            if let Some(name) = &mi.input_element {
                tolerated.insert(name.clone());
            }
            match self.eval_io_mappings_tolerating(&enclosing_vars, &inputs, &tolerated) {
                Ok(updates) => updates,
                Err(failure) => {
                    let event = self.io_mapping_incident(
                        instance_key,
                        body_key,
                        element_id,
                        failure,
                        state::IoMappingRedrive::MiBodyActivation,
                    );
                    return (vec![event], Vec::new());
                }
            }
        };
        if !input_updates.is_empty() {
            events.push(Event::ScopedVariablesUpdated {
                instance_key,
                scope_key: body_key,
                variables: input_updates.clone(),
            });
        }
        // The input collection is evaluated in the body scope view (the enclosing
        // scope with any body input mappings overlaid).
        let vars: Arc<BTreeMap<String, Value>> = {
            if input_updates.is_empty() {
                enclosing_vars
            } else {
                let mut merged = (*enclosing_vars).clone();
                merged.extend(input_updates);
                Arc::new(merged)
            }
        };
        // Zeebe `MultiInstanceBodyProcessor.readInputCollectionVariable` ->
        // `evaluateArrayExpression`: anything but an ARRAY (null, a scalar, a
        // failed evaluation) is an EXTRACT_VALUE_ERROR on the body, never an
        // empty loop (#1398).
        let items = match expression::evaluate_array(&mi.input_collection, &vars)
            .and_then(|items| expression::check_cardinality(&mi.input_collection, items))
        {
            Ok(items) => items,
            Err(failure) => {
                let event = self.expression_incident(
                    instance_key,
                    body_key,
                    element_id,
                    failure,
                    Some(state::IoMappingRedrive::MiBodyActivation),
                );
                return (vec![event], Vec::new());
            }
        };
        let total = items.len();
        let sequential = mi.sequential;
        events.push(Event::MultiInstanceActivated {
            instance_key,
            body_key,
            element_id: element_id.clone(),
            sequential,
            items,
            input_element: mi.input_element.clone(),
            output_collection: mi.output_collection.clone(),
            output_element: mi.output_element.clone(),
            completion_condition: mi.completion_condition.clone(),
            cancel_remaining_instances: mi.cancel_remaining_instances,
        });
        // Zeebe `MultiInstanceBodyProcessor.onActivate` →
        // `initializeOutputCollection` (#1534): a named `outputCollection` is
        // created LOCAL to the body, one `null` slot per input element, so the
        // children (and exporters) observe it while the loop runs. Each child
        // completion rewrites its slot (`complete_mi_child`); body completion
        // propagates the aggregate to the flow scope.
        let collection_seed: Option<(String, Value)> = mi
            .output_collection
            .as_ref()
            .map(|name| (name.clone(), Value::List(vec![Value::Null; total])));
        if let Some((name, seed)) = &collection_seed {
            events.push(Event::ScopedVariablesUpdated {
                instance_key,
                scope_key: body_key,
                variables: BTreeMap::from([(name.clone(), seed.clone())]),
            });
        }

        // Arm timers/subscriptions for every boundary event attached to the
        // multi-instance activity, ON THE BODY. A boundary on an MI activity
        // interrupts the whole loop, so it belongs to the body (whose flow scope
        // is the activity's enclosing scope — giving the boundary's outgoing flow
        // the correct level) rather than to any one child. Firing routes through
        // `interrupt_activity_via_boundary`, which recognises the body and tears
        // down every active child plus the body record (#1170). Armed here, before
        // the start-listener gate below, so the boundary is live for the whole
        // life of the activity. A body with no attached boundaries yields no
        // events (the common case), so this is a no-op for every ordinary loop.
        let key_mark = self.next_local;
        match self.arm_boundary_events(instance_key, body_key, scope, &element_id) {
            Ok(armed) => {
                // Every activation-time expression of the body held: it is now
                // ACTIVATED (Zeebe `transitionToActivated`). A re-drive of a body
                // that already got this far (its `MultiInstanceActivated` record
                // exists — a later start-listener failure) does not repeat it.
                if !already_activated {
                    events.push(Event::ElementActivated {
                        instance_key,
                        element_instance_key: body_key,
                        element_id: element_id.clone(),
                        scope,
                    });
                }
                events.extend(armed);
            }
            Err(failure) => {
                // A boundary expression failure fails the body's activation
                // (#1398): nothing (not even `MultiInstanceActivated`) is kept,
                // and resolution re-drives the body activation. The body has no
                // separately-live host effect yet (its fan-out runs AFTER the
                // arming below), so a full `MiBodyActivation` re-drive is exact
                // — there is no host job to duplicate, unlike the leaf
                // service-task host (#1398 review).
                self.next_local = key_mark;
                let event = self.expression_incident(
                    instance_key,
                    body_key,
                    element_id,
                    failure,
                    Some(state::IoMappingRedrive::MiBodyActivation),
                );
                return (vec![event], Vec::new());
            }
        }

        // Start-listener gate (ADR 0037): the body rests in ACTIVATING while its
        // `start` chain runs. Zeebe fires the activity's start listeners at the
        // body boundary, before any child is instantiated, so child spawning is
        // deferred to `advance_listener` (Start), which re-derives it via
        // `spawn_multi_instance_children` once the chain drains (by which point
        // the `MultiInstanceActivated` event above has been applied). Listener-free
        // bodies fan out inline, byte-identical to before.
        let start_listeners = self.listeners_of(
            instance_key,
            &element_id,
            crate::model::ListenerEventType::Start,
        );
        if !start_listeners.is_empty() {
            // The listener's `type`/`retries` resolve against the body view
            // WITH the outputCollection seed overlaid (review r4648913482):
            // Zeebe's `initializeOutputCollection` runs before the start
            // listeners fire, so a same-named ancestor binding is shadowed by
            // the body's local null slots — never observed through the seed.
            let listener_vars;
            let view = match &collection_seed {
                Some((name, seed)) => {
                    let mut merged = (*vars).clone();
                    merged.insert(name.clone(), seed.clone());
                    listener_vars = merged;
                    &listener_vars
                }
                None => &vars,
            };
            events.push(self.execution_listener_job_event(
                instance_key,
                body_key,
                &element_id,
                crate::model::ListenerEventType::Start,
                0,
                scope,
                view,
            ));
            return (events, Vec::new());
        }

        (
            events,
            vec![first_mi_step(
                instance_key,
                element_id,
                body_key,
                total,
                sequential,
            )],
        )
    }

    /// Fans out a multi-instance body's children (or completes an empty body),
    /// re-derived from the body record: an empty loop completes the body, a
    /// sequential loop starts its first child, a parallel loop starts one child
    /// per item. Split out of [`Engine::activate_multi_instance_body`] so the fan-out can
    /// be deferred behind the body's `start` execution-listener chain (ADR 0037)
    /// and resumed from [`Engine::advance_listener`] once it drains.
    pub(super) fn spawn_multi_instance_children(
        &self,
        instance_key: Key,
        body_key: Key,
    ) -> Vec<Step> {
        match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.multi_instances.get(&body_key))
        {
            Some(mi) => vec![first_mi_step(
                instance_key,
                mi.element_id.clone(),
                body_key,
                mi.items.len(),
                mi.sequential,
            )],
            None => Vec::new(),
        }
    }

    /// Activates one child of a multi-instance body: instantiates the activity
    /// again in the body scope, binding the `index`-th item (as `inputElement`,
    /// when named) and the 1-based `loopCounter` into the child's local variable
    /// overlay. A service-task child creates a job; any other activity kind passes
    /// straight through to completion (which routes back into the loop).
    pub(super) fn activate_mi_child(
        &mut self,
        instance_key: Key,
        element_id: String,
        body_key: Key,
        index: usize,
    ) -> (Vec<Event>, Vec<Step>) {
        let (item, input_element, output_element, next_sibling) = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.multi_instances.get(&body_key))
        {
            Some(mi) => (
                mi.items.get(index).cloned().unwrap_or(Value::Null),
                mi.input_element.clone(),
                mi.output_element.clone(),
                // Zeebe parity (#1539): a parallel body's children are not all
                // queued up front. Each child's activation queues its own
                // behaviour first and then its next sibling, so Zeebe's FIFO
                // interleaving (child 1, child 1's inner start, child 2, ...)
                // and its lazy child-key minting are reproduced.
                (!mi.sequential && index + 1 < mi.items.len()).then(|| Step::ActivateMiChild {
                    instance_key,
                    element_id: element_id.clone(),
                    body_key,
                    index: index + 1,
                }),
            ),
            None => return (Vec::new(), Vec::new()),
        };

        let child_key = self.mint_key();
        let mut locals: BTreeMap<String, Value> = BTreeMap::new();
        if let Some(name) = &input_element {
            locals.insert(name.clone(), item);
        }
        locals.insert("loopCounter".to_string(), Value::Int((index as i64) + 1));
        // Zeebe parity (#1518): an `outputElement` that is just a variable (or a
        // nested property of one) is seeded as a local null on the inner
        // instance, so a job result of that name stays in this child's scope
        // instead of propagating to an ancestor shared by every parallel child.
        // `or_insert`: never clobber the input element (`outputElement="=item"`).
        if let Some(name) = output_element
            .as_deref()
            .and_then(crate::feel::variable_reference_root)
        {
            locals.entry(name).or_insert(Value::Null);
        }

        // Seed the ad-hoc container's `outputCollection` as an empty local list
        // BEFORE the per-child input mappings are applied below — mirroring the
        // normal activation path (`activate_body`), which seeds the collection
        // before running the container's inputs — so a (nonsensical but possible)
        // per-child `zeebe:input` targeting the outputCollection variable
        // overrides the seed instead of being clobbered by a seed applied
        // afterwards (#1175). Seeded into the child's `locals` (carried in
        // `MultiInstanceChildActivated.local_variables`, which replaces the child
        // scope wholesale on apply) rather than a discrete post-activation
        // `ScopedVariablesUpdated`: that establishes it with the child scope, so
        // the mappings that follow can still override it and `run_mi_child_behaviour`
        // need not re-seed it. Applies to both the JOB_WORKER and declarative
        // (BPMN_TASK) ad-hoc variants.
        if let Some(name) = self
            .adhoc_def_of(instance_key, &element_id)
            .and_then(|d| d.output_collection.clone())
        {
            locals.insert(name, Value::List(Vec::new()));
        }

        // Every child is an element activation and is charged to the per-drain
        // budget (#2301), so a nested multi-instance cannot multiply past it
        // uncharged. A refused child parks in ACTIVATING under a
        // `STEP_BUDGET_EXCEEDED` incident; resolution re-drives its activation
        // phase (`MiChildActivation`) with a fresh budget.
        if self.charge_activation(instance_key) == super::step_budget::Admission::Park {
            let mut events = vec![
                Event::ElementActivating {
                    instance_key,
                    element_instance_key: child_key,
                    element_id: element_id.clone(),
                    scope: body_key,
                    race: None,
                    started_at: 0,
                },
                Event::MultiInstanceChildActivated {
                    instance_key,
                    body_key,
                    child_key,
                    index,
                    local_variables: locals,
                },
            ];
            let mut incident = self.step_budget_incident(instance_key, child_key, element_id);
            if let Event::IncidentRaised { redrive, .. } = &mut incident {
                *redrive = Some(state::IoMappingRedrive::MiChildActivation { body_key, index });
            }
            events.push(incident);
            return (events, next_sibling.into_iter().collect());
        }

        // The scoped view this child evaluates its own FEEL attributes (job type,
        // retries, priority) against: the multi-instance body's scope (already
        // applied) overlaid with the child's own `inputElement`/`loopCounter`
        // bindings (not yet applied — carried in `locals`). So a child job type
        // like `="worker-" + loopCounter` resolves correctly.
        let mut child_vars = (*self.variables_for_element(instance_key, body_key)).clone();
        child_vars.extend(locals.clone());

        // Apply the activity's own input mappings (`zeebe:input`) per-child,
        // evaluated with `inputElement`/`loopCounter` already bound, writing the
        // results LOCAL to this child's scope — matching Zeebe, which applies an
        // MI inner activity's input mappings on each instance's activation into
        // that instance's OWN scope (`getVariableScopeKey` returns the
        // element-instance key while the loop counter is set). `activate_mi_child`
        // hand-builds the child (bypassing `activate`), so unlike a
        // normally-activated element these mappings must be applied here; they are
        // then visible both to the child's job-type/retry FEEL resolution below
        // and, for a sub-process child, to its inner flow.
        //
        // A call-activity MI child's input mappings seed only its isolated child
        // PROCESS scope — never the child element's own MI scope — so they are NOT
        // applied here: `spawn_call_activity_child` (invoked by
        // `run_mi_child_behaviour`) evaluates them exactly once into the child
        // seed. Applying them here as well would evaluate them twice (a second
        // application that compounds for a mapping referencing an earlier mapped
        // target) and would let the callee-id `=calledElement` expression see the
        // callee's own input-mapped locals (#1175). Mirrors the normal activation
        // path, which likewise routes a call activity's inputs through the spawn.
        let is_call_activity = matches!(
            self.element_kind(instance_key, &element_id),
            Some(ElementKind::CallActivity { .. })
        );
        let inputs = if is_call_activity {
            Vec::new()
        } else {
            self.io_inputs(instance_key, &element_id)
        };
        if !inputs.is_empty() {
            match self.eval_io_mappings_in(&child_vars, &inputs) {
                Ok(mut mapped) => {
                    // `loopCounter` is a reserved MI binding. The child's
                    // output-collection index is now engine-owned runtime state
                    // (`MultiInstanceState::child_indices`, read back by
                    // `complete_mi_child`), so a clobbered counter can no longer
                    // misindex a child's output. We still drop any user
                    // `zeebe:input` mapping targeting `loopCounter` so the
                    // FEEL-visible reserved binding (job type, `outputElement`,
                    // etc.) keeps reporting the true engine-owned counter rather
                    // than a mapped-over value.
                    mapped.remove("loopCounter");
                    child_vars.extend(mapped.clone());
                    locals.extend(mapped);
                }
                Err(failure) => {
                    // A per-child input mapping that fails to evaluate halts the
                    // child with an `IO_MAPPING_ERROR` incident rather than running
                    // it against a silently-unset variable (#939/#946). The child
                    // is activated and parked on the incident so the body waits for
                    // it; resolution re-drives the child's *activation* phase
                    // (`MiChildActivation`), re-applying the now-fixed inputs and
                    // re-enacting its behaviour for the same child instance —
                    // without re-emitting its activation events.
                    // The child parks in ACTIVATING (#1724): Zeebe applies the
                    // input mappings in `onActivate`, before
                    // `transitionToActivated`, so `ElementActivated` is owed
                    // until the redrive succeeds (`retry_mi_child_activation`).
                    let mut events = vec![
                        Event::ElementActivating {
                            instance_key,
                            element_instance_key: child_key,
                            element_id: element_id.clone(),
                            scope: body_key,
                            race: None,
                            started_at: 0,
                        },
                        Event::MultiInstanceChildActivated {
                            instance_key,
                            body_key,
                            child_key,
                            index,
                            local_variables: locals,
                        },
                    ];
                    let event = self.io_mapping_incident(
                        instance_key,
                        child_key,
                        element_id,
                        failure,
                        state::IoMappingRedrive::MiChildActivation { body_key, index },
                    );
                    events.push(event);
                    let followups = next_sibling.into_iter().collect();
                    return (events, followups);
                }
            }
        }

        let mut events = vec![
            Event::ElementActivating {
                instance_key,
                element_instance_key: child_key,
                element_id: element_id.clone(),
                scope: body_key,
                race: None,
                started_at: 0,
            },
            Event::MultiInstanceChildActivated {
                instance_key,
                body_key,
                child_key,
                index,
                local_variables: locals,
            },
        ];
        let activated = Event::ElementActivated {
            instance_key,
            element_instance_key: child_key,
            element_id: element_id.clone(),
            scope: body_key,
        };
        let (behaviour_events, followups) = self.run_mi_child_behaviour(
            instance_key,
            element_id,
            body_key,
            child_key,
            index,
            &child_vars,
        );
        // #1724: `ElementActivated` only once the behaviour succeeded (Zeebe
        // `onActivate` precedes `transitionToActivated`). A behaviour incident
        // parks the child in ACTIVATING; its redrive emits the marker exactly
        // once (`retry_mi_child_activation`). Inserted right after
        // `ElementActivating` so the success-path journal order is unchanged.
        if !parks_mi_child_activation(&behaviour_events, child_key) {
            events.insert(1, activated);
        }
        events.extend(behaviour_events);
        let mut followups = followups;
        followups.extend(next_sibling);
        (events, followups)
    }

    /// Runs a multi-instance child's own behaviour once its `inputElement` /
    /// `loopCounter` bindings and per-child input mappings have been applied
    /// (`child_vars` is the child's resolved scope view): a service-task child
    /// mints its job (registering an ad-hoc runtime record too when the activity
    /// is a JOB_WORKER ad-hoc container), an embedded-sub-process child opens its
    /// scope and activates its inner start event, a call-activity child spawns its
    /// own child process instance, any other kind passes straight through to
    /// completion. Shared by the first activation ([`Engine::activate_mi_child`]) and the
    /// incident re-drive ([`Engine::retry_mi_child_activation`]) so both enact identical
    /// behaviour. Boundary events on the multi-instance activity are armed on the
    /// body, not here (see [`Engine::run_mi_body_activation`]).
    ///
    /// Any expression failure (job properties, the ad-hoc active-elements
    /// collection) discards the planned events, rewinds their keys and raises
    /// the child's incident with a [`state::IoMappingRedrive::MiChildBehaviour`]
    /// redrive (#1390, #1398).
    pub(super) fn run_mi_child_behaviour(
        &mut self,
        instance_key: Key,
        element_id: String,
        body_key: Key,
        child_key: Key,
        child_index: usize,
        child_vars: &BTreeMap<String, Value>,
    ) -> (Vec<Event>, Vec<Step>) {
        let key_mark = self.next_local;
        match self.try_mi_child_behaviour(
            instance_key,
            element_id.clone(),
            body_key,
            child_key,
            child_index,
            child_vars,
        ) {
            Ok(planned) => planned,
            Err(failure) => {
                self.next_local = key_mark;
                let event = self.expression_incident(
                    instance_key,
                    child_key,
                    element_id,
                    failure,
                    Some(state::IoMappingRedrive::MiChildBehaviour {
                        body_key,
                        index: child_index,
                    }),
                );
                (vec![event], Vec::new())
            }
        }
    }

    pub(super) fn try_mi_child_behaviour(
        &mut self,
        instance_key: Key,
        element_id: String,
        body_key: Key,
        child_key: Key,
        child_index: usize,
        child_vars: &BTreeMap<String, Value>,
    ) -> Result<(Vec<Event>, Vec<Step>), expression::Failure> {
        let mut events = Vec::new();
        let mut followups = Vec::new();
        // Boundary events attached to a multi-instance activity are armed once, on
        // the BODY (`run_mi_body_activation`), never per child — a boundary on the
        // activity interrupts the whole loop. So no child branch arms them.
        match self.element_kind(instance_key, &element_id) {
            Some(ElementKind::ServiceTask {
                job_type, priority, ..
            }) => {
                let adhoc_def = self.adhoc_def_of(instance_key, &element_id);
                // A DECLARATIVE ad-hoc container (Camunda BPMN_TASK /
                // `activeElementsCollection`) used as an MI child is NOT a job
                // worker: because an ad-hoc sub-process flattens to
                // `ElementKind::ServiceTask`, minting a job here would spawn a
                // stray agent job and never evaluate its active-elements
                // collection. Mirror the normal activation path
                // (`run_activation_body`): on activation evaluate the FEEL
                // collection to inner element ids and activate them directly — no
                // job — and let them drain back through `complete_adhoc_container`'s
                // MI-child route into `complete_mi_child` (#1175). The container's
                // `outputCollection` is seeded ahead of the per-child input
                // mappings in `activate_mi_child`, so it is not re-seeded here.
                let declarative_adhoc = adhoc_def
                    .as_ref()
                    .map(|d| d.impl_type == crate::model::AdHocImplementationType::BpmnTask)
                    .unwrap_or(false);
                if declarative_adhoc {
                    #[allow(
                        clippy::expect_used,
                        reason = "declarative_adhoc implies adhoc_def is Some"
                    )]
                    let def = adhoc_def
                        .as_ref()
                        .expect("declarative_adhoc implies adhoc_def is Some");
                    events.push(Event::AdHocActivated {
                        instance_key,
                        container_key: child_key,
                        element_id: element_id.clone(),
                        output_collection: def.output_collection.clone(),
                        output_element: def.output_element.clone(),
                    });
                    // Evaluate the active-elements collection against the child's
                    // resolved scope view (`inputElement`/`loopCounter` bound) and
                    // activate each named tool into THIS child's container scope.
                    let ids = match def.active_elements_collection.as_deref() {
                        Some(expr) => {
                            self.eval_adhoc_active_elements(expr, child_vars, def, child_key)?
                        }
                        None => Vec::new(),
                    };
                    for id in &ids {
                        followups.push(Step::ActivateAdHocTool {
                            instance_key,
                            container_key: child_key,
                            element_id: id.clone(),
                            variables: BTreeMap::new(),
                            path_root: None,
                        });
                    }
                    // An empty collection has nothing to run: the container
                    // completes at once, routing straight into the loop via
                    // `complete_adhoc_container`'s MI-child branch.
                    if ids.is_empty() {
                        followups.push(Step::CompleteAdHoc {
                            instance_key,
                            container_key: child_key,
                            cancel: false,
                        });
                    }
                    // Each child container is its own scope (#4717).
                    events.extend(self.arm_event_subprocesses(
                        instance_key,
                        child_key,
                        Some(&element_id),
                        child_vars,
                    )?);
                    return Ok((events, followups));
                }
                // Zeebe `BpmnJobBehavior.evaluateJobExpressions` per child: a
                // failed type/retries expression is an EXTRACT_VALUE_ERROR
                // incident on the child, with no job (#1390).
                let retries_raw = self.retries_of(instance_key, &element_id);
                let JobProps {
                    job_type,
                    retries,
                    priority,
                } = self.resolve_job_props(
                    child_vars,
                    &job_type,
                    retries_raw.as_deref(),
                    priority.as_deref(),
                )?;
                let job_key = self.mint_key();
                events.push(Event::JobCreated {
                    job_key,
                    instance_key,
                    element_instance_key: child_key,
                    element_id: element_id.clone(),
                    job_type,
                    created_at: self.now,
                    priority,
                    retries,
                    secret_provenance: Vec::new(),
                });
                // A multi-instance child that is a JOB_WORKER ad-hoc container
                // (`adHocSubProcess` with a `zeebe:taskDefinition`) registers its
                // own ad-hoc runtime record alongside the agent job — exactly like
                // a normally-activated container (see `run_activation_body`) — so
                // the agent can activate tools into THIS child's scope and an
                // interrupting boundary on the loop can tear that scope down
                // (#1170). The container element instance is the ad-hoc scope
                // (`child_key`); its tool catalog is advertised local to it. The
                // container's `outputCollection` is seeded ahead of the per-child
                // input mappings in `activate_mi_child` (#1175), so it is not
                // re-seeded here.
                if let Some(def) = &adhoc_def {
                    events.push(Event::AdHocActivated {
                        instance_key,
                        container_key: child_key,
                        element_id: element_id.clone(),
                        output_collection: def.output_collection.clone(),
                        output_element: def.output_element.clone(),
                    });
                    let mut catalog_var = BTreeMap::new();
                    catalog_var.insert(
                        "adHocSubProcessElements".to_string(),
                        Value::List(Self::advertised_adhoc_catalog(def)),
                    );
                    events.push(Event::ScopedVariablesUpdated {
                        instance_key,
                        scope_key: child_key,
                        variables: catalog_var,
                    });
                    // Each child container is its own scope (#4717).
                    events.extend(self.arm_event_subprocesses(
                        instance_key,
                        child_key,
                        Some(&element_id),
                        child_vars,
                    )?);
                }
            }
            // A multi-instance child that is an embedded SUB-PROCESS opens its own
            // token scope (this child element instance) and activates its inner
            // start event inside it — exactly like a normally-activated
            // sub-process (see `activate`). The child rests while its inner flow
            // runs; once that scope drains, `complete_drained_subprocesses`
            // recognises the drained instance as a multi-instance child and routes
            // it back into the loop via `complete_mi_child` (output collection +
            // join / next child) rather than following the activity's outgoing
            // flow. This is what makes the nested "wave" pattern — a sequential MI
            // over waves wrapping a parallel MI over a wave's tasks — executable.
            Some(ElementKind::SubProcess { start_event }) => {
                events.extend(self.arm_event_subprocesses(
                    instance_key,
                    child_key,
                    Some(&element_id),
                    child_vars,
                )?);
                followups.push(Step::Activate {
                    instance_key,
                    element_id: start_event,
                    scope: child_key,
                    via: None,
                });
            }
            // A multi-instance child that is a CALL ACTIVITY parks its token on a
            // distinct spawned child process instance (Zeebe parity), one per
            // loop item — exactly like a normally-activated call activity (see
            // `run_activation_body`). When the child process drains,
            // `complete_call_activity` routes the loop back through
            // `complete_mi_child`. An interrupting boundary on the loop cancels
            // every one of these child instances via the body teardown (#1170).
            Some(ElementKind::CallActivity {
                called_process_id,
                propagate_all_parent_variables,
                ..
            }) => {
                let (spawn_events, spawn_followups) = self.spawn_call_activity_child(
                    instance_key,
                    child_key,
                    &element_id,
                    &called_process_id,
                    propagate_all_parent_variables,
                    child_vars,
                    // `MultiInstanceChildActivated` registers the child's scope
                    // under the body earlier in this batch.
                    call_activity::CallScope::PreRegistered,
                );
                events.extend(spawn_events);
                followups.extend(spawn_followups);
            }
            // A multi-instance child that is a USER TASK creates its own user
            // task and parks on it — exactly like a normally-activated user task
            // (see `try_activation_body`), minus the per-child boundary arming
            // (boundaries live on the body). Completing the task routes the child
            // back through `complete` → `complete_mi_child` (#1528). A form
            // linkage miss re-runs only this child's behaviour on resolve.
            Some(ElementKind::UserTask(props)) => {
                self.activate_user_task(
                    &mut events,
                    instance_key,
                    &element_id,
                    child_key,
                    child_vars,
                    &props,
                    state::IoMappingRedrive::MiChildBehaviour {
                        body_key,
                        index: child_index,
                    },
                )?;
            }
            // A multi-instance child that is a message RECEIVE TASK (#2751)
            // opens its own message subscription — the correlation key resolved
            // against the child's scope (so `inputElement` can key each item) —
            // and parks; correlating it completes this child back through
            // `complete_mi_child`. Boundaries live on the body.
            Some(ElementKind::ReceiveTask { .. }) => {
                if let Some(element) = self
                    .process_of_instance(instance_key)
                    .and_then(|p| p.element(&element_id))
                    .cloned()
                {
                    events.extend(self.arm_catch_event(
                        instance_key,
                        child_key,
                        child_vars,
                        &element,
                    )?);
                }
            }
            _ => {
                followups.push(Step::Complete {
                    instance_key,
                    element_instance_key: child_key,
                    element_id,
                });
            }
        }
        Ok((events, followups))
    }

    /// Re-drives a multi-instance child's *activation* phase after its
    /// input-mapping incident is resolved (#946): the child's
    /// `ElementActivating`/`MultiInstanceChildActivated` were emitted and are not
    /// re-emitted; its `ElementActivated` is emitted here, once, when the child
    /// is still owed it (parked in ACTIVATING, #1724) and the re-run succeeds. Reads
    /// the child's already-bound scope (which carries `inputElement`/`loopCounter`
    /// from `MultiInstanceChildActivated`), re-applies the now-fixed input
    /// mappings — writing them into the child scope — and re-enacts the child's
    /// behaviour, exactly as a clean first activation would have. A mapping that
    /// still fails re-raises the same incident.
    pub(super) fn retry_mi_child_activation(
        &mut self,
        instance_key: Key,
        element_id: String,
        body_key: Key,
        child_key: Key,
        index: usize,
        reapply_inputs: bool,
    ) -> (Vec<Event>, Vec<Step>) {
        // A resumed child activation is an element activation like any other
        // and is charged to the per-drain budget (#2301 review), so a redrive
        // can never bypass it. A refused resume re-parks with the same redrive
        // phase it was resumed from.
        if self.charge_activation(instance_key) == super::step_budget::Admission::Park {
            let mut incident = self.step_budget_incident(instance_key, child_key, element_id);
            if let Event::IncidentRaised { redrive, .. } = &mut incident {
                *redrive = Some(if reapply_inputs {
                    state::IoMappingRedrive::MiChildActivation { body_key, index }
                } else {
                    state::IoMappingRedrive::MiChildBehaviour { body_key, index }
                });
            }
            return (vec![incident], Vec::new());
        }
        let mut child_vars = (*self.variables_for_element(instance_key, child_key)).clone();
        let mut events = Vec::new();
        // A call-activity child's inputs are owned by its spawn
        // (`spawn_call_activity_child`, see `activate_mi_child`), so they are
        // never applied here, whatever the redrive source (an input-mapping or a
        // budget incident, #2301): applying them would evaluate them twice.
        let is_call_activity = matches!(
            self.element_kind(instance_key, &element_id),
            Some(ElementKind::CallActivity { .. })
        );
        let inputs = if reapply_inputs && !is_call_activity {
            self.io_inputs(instance_key, &element_id)
        } else {
            Default::default()
        };
        if !inputs.is_empty() {
            match self.eval_io_mappings_in(&child_vars, &inputs) {
                Ok(mut mapped) => {
                    // `loopCounter` stays engine-owned (see `activate_mi_child`).
                    mapped.remove("loopCounter");
                    if !mapped.is_empty() {
                        child_vars.extend(mapped.clone());
                        events.push(Event::ScopedVariablesUpdated {
                            instance_key,
                            scope_key: child_key,
                            variables: mapped,
                        });
                    }
                }
                Err(failure) => {
                    let event = self.io_mapping_incident(
                        instance_key,
                        child_key,
                        element_id,
                        failure,
                        state::IoMappingRedrive::MiChildActivation { body_key, index },
                    );
                    return (vec![event], Vec::new());
                }
            }
        }
        let activated = Event::ElementActivated {
            instance_key,
            element_instance_key: child_key,
            element_id: element_id.clone(),
            scope: body_key,
        };
        let (behaviour_events, followups) = self.run_mi_child_behaviour(
            instance_key,
            element_id,
            body_key,
            child_key,
            index,
            &child_vars,
        );
        // #1724: a child parked in ACTIVATING (its first activation failed
        // before the marker) is owed exactly one `ElementActivated`, emitted
        // once the re-driven behaviour succeeds. A legacy child (activated
        // before its incident, pre-#1724 journals) is not in the set and gets
        // none — so the marker is never duplicated.
        let owed = self
            .state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.activating.contains(&child_key));
        if owed && !parks_mi_child_activation(&behaviour_events, child_key) {
            events.push(activated);
        }
        events.extend(behaviour_events);
        (events, followups)
    }

    /// Completes one multi-instance child: collects its `output_element` (in the
    /// child's local scope) into the body's results at the child's index, then
    /// decides what comes next — fire the completion condition (complete the body
    /// early), spawn the next child (sequential), or complete the body once every
    /// child has finished (parallel).
    ///
    /// `output_overlay` carries the produced outputs of a child whose results do
    /// NOT live in its own element-instance scope: a CALL-ACTIVITY child parks its
    /// token on a distinct callee process instance, so its propagated child
    /// variables (and the activity's output-mapping result) are passed here as an
    /// already-projected overlay (the caller, `complete_call_activity`, applies the
    /// activity's `zeebe:output` itself against the callee variables). When `Some`,
    /// the overlay is laid over the child's scope view for the `output_element`
    /// evaluation and the element's own `zeebe:output` mappings are NOT re-applied
    /// here (the caller already did). When `None` (service-task / sub-process
    /// children, whose outputs are already resident in the child scope), the
    /// element's `zeebe:output` mappings are applied in-memory as before.
    pub(super) fn complete_mi_child(
        &mut self,
        instance_key: Key,
        child_eik: Key,
        element_id: String,
        body_key: Key,
        output_overlay: Option<BTreeMap<String, Value>>,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut events = vec![
            Event::ElementCompleting {
                instance_key,
                element_instance_key: child_eik,
                element_id: element_id.clone(),
            },
            Event::ElementCompleted {
                instance_key,
                element_instance_key: child_eik,
                element_id: element_id.clone(),
                ended_at: 0,
            },
        ];
        // #901: a completing multi-instance sub-process CHILD is a flow scope
        // like any other — it records its own scope subscription (recorded in
        // the body's scope) so a later whole-scope throw reaches the
        // subscriptions nested inside it. Routed through
        // `completion_compensation_subscriptions` so a child carrying its OWN
        // compensation boundary records the explicit handler subscription
        // instead — never both, and never neither.
        // Review r4478383154: when the owning body IS a compensation handler a
        // throw is waiting on, the child is undo work and registers nothing
        // (enforced inside `completion_compensation_subscriptions`).
        events.extend(self.completion_compensation_subscriptions(
            instance_key,
            child_eik,
            &element_id,
            body_key,
        ));

        // Snapshot the loop configuration and this child's index before evaluating.
        let (
            output_element,
            completion_condition,
            cancel_remaining,
            already_fulfilled,
            sequential,
            total,
            spawned,
            active_now,
            mi_element,
        ) = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.multi_instances.get(&body_key))
        {
            Some(mi) => (
                mi.output_element.clone(),
                mi.completion_condition.clone(),
                mi.cancel_remaining_instances,
                mi.completion_condition_fulfilled,
                mi.sequential,
                mi.items.len(),
                mi.spawned,
                mi.active.len(),
                mi.element_id.clone(),
            ),
            None => return (events, Vec::new()),
        };
        let index = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.multi_instances.get(&body_key))
            .and_then(|mi| mi.child_indices.get(&child_eik))
            .copied()
            // Fallback for instances rehydrated from a pre-`child_indices`
            // snapshot: derive from the child's `loopCounter` binding. Newly
            // activated children always hit the authoritative map above, so no
            // write path into the child scope can corrupt the index.
            .or_else(|| {
                self.state
                    .instances
                    .get(&instance_key)
                    .and_then(|i| i.scope_variables.get(&child_eik))
                    .and_then(|l| l.get("loopCounter"))
                    .and_then(|v| v.as_f64())
                    .map(|c| (c as i64 - 1).max(0) as usize)
            })
            .unwrap_or(0);

        // Collect this child's output (evaluated in its local scope) at its index.
        // First apply the MI element's own output mappings (`zeebe:output`) to the
        // child's local scope view, matching Zeebe: an MI inner activity's output
        // mappings are applied on each instance's completion into the instance's
        // OWN scope (`getVariableScopeKey` returns the element-instance key while
        // the loop counter is set), so `outputElement` can read them. Each inner
        // instance's mapped outputs are ALSO propagated to the flow scope as that
        // instance completes (#1982, `child_output_updates` below), in addition
        // to the aggregated `outputCollection`.
        // ONE post-output view of the completing child, shared by `outputElement`
        // AND the completion condition (#1335): Zeebe applies the child's output
        // mappings (or receives a call activity's returned variables) before the
        // body evaluates either, so both must read the same view. Building that
        // view applies the element's `zeebe:output` mappings; a mapping that
        // fails to evaluate halts the child with an incident instead of
        // completing it with a silently-unset output (#939) — resolution
        // re-drives the child's completion, reusing the preserved
        // `output_overlay` so a call-activity child collects its real
        // (already-projected) result rather than re-deriving — and losing — it
        // (#1398 review).
        //
        // The view is skipped only when nothing reads it AND there is nothing
        // to validate: a child with its own `zeebe:output` mappings evaluates
        // them even when the body aggregates nothing, so a mapping that fails
        // over the child-local `item` raises its incident instead of passing
        // silently (#1724). A call-activity child's (`output_overlay`) outputs
        // were already applied — and validated — by the caller.
        let validates_outputs =
            output_overlay.is_none() && !self.io_outputs(instance_key, &element_id).is_empty();
        // The child's own mapped outputs, written through to the flow scope
        // when the child completes (#1982): Zeebe applies an MI activity's
        // `zeebe:output` per INNER instance, merging into the body with
        // propagation (a name no ancestor holds is created at the root).
        //
        // A call-activity child (`output_overlay` is `Some`) arrives with its
        // mappings already evaluated by the caller: its mapped outputs are the
        // overlay entries named by the activity's `zeebe:output` targets (the
        // mappings override any propagated callee variable of the same name).
        // Deriving them from the static targets — rather than carrying a second
        // map — keeps the incident redrive (which preserves only the overlay)
        // correct, and never exports unmapped callee variables (#1982 review).
        let mut child_output_updates: BTreeMap<String, Value> = match &output_overlay {
            Some(overlay) => {
                let outputs = self.io_outputs(instance_key, &element_id);
                let targets: std::collections::BTreeSet<&str> = outputs
                    .iter()
                    .filter_map(|m| resolve::io_target_segments(&m.target).first().copied())
                    .collect();
                overlay
                    .iter()
                    .filter(|(name, _)| targets.contains(name.as_str()))
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect()
            }
            None => BTreeMap::new(),
        };
        let post_view: Option<Arc<BTreeMap<String, Value>>> =
            if output_element.is_none() && completion_condition.is_none() && !validates_outputs {
                None
            } else {
                let visible = self.variables_for_element(instance_key, child_eik);
                let built = match &output_overlay {
                    // A call-activity child: its produced outputs (propagated
                    // child variables + the activity's already-applied output
                    // mappings) live in `overlay`, not the child scope. The
                    // element's `zeebe:output` was applied by the caller, so it is
                    // not re-applied here.
                    Some(overlay) => {
                        let mut vars = (*visible).clone();
                        vars.extend(overlay.clone());
                        Ok(vars)
                    }
                    None => {
                        let outputs = self.io_outputs(instance_key, &element_id);
                        if outputs.is_empty() {
                            Ok((*visible).clone())
                        } else {
                            match self.eval_io_mappings_in(&visible, &outputs) {
                                Ok(mapped) => {
                                    let mut vars = (*visible).clone();
                                    vars.extend(mapped.clone());
                                    child_output_updates = mapped;
                                    Ok(vars)
                                }
                                Err(failure) => Err(failure),
                            }
                        }
                    }
                };
                match built {
                    Ok(vars) => Some(Arc::new(vars)),
                    Err(failure) => {
                        let event = self.io_mapping_incident(
                            instance_key,
                            child_eik,
                            element_id,
                            failure,
                            state::IoMappingRedrive::MiChildCompletion {
                                body_key,
                                output_overlay: output_overlay.clone(),
                            },
                        );
                        return (vec![event], Vec::new());
                    }
                }
            };
        // Zeebe `MultiInstanceBodyProcessor.updateOutputCollection`: a failed
        // `outputElement` is an EXTRACT_VALUE_ERROR on the COMPLETING child —
        // never a silent `null` slot (#1398). Resolution re-drives the child's
        // completion against the same preserved overlay.
        let output = match (output_element.as_deref(), &post_view) {
            (Some(expr), Some(view)) => match expression::evaluate_collection_element(expr, view) {
                Ok(evaluated) => Some(evaluated.value),
                Err(failure) => {
                    let event = self.expression_incident(
                        instance_key,
                        child_eik,
                        element_id,
                        failure,
                        Some(state::IoMappingRedrive::MiChildCompletion {
                            body_key,
                            output_overlay: output_overlay.clone(),
                        }),
                    );
                    return (vec![event], Vec::new());
                }
            },
            _ => None,
        };

        // After each child, a satisfied completion condition ends the body early.
        // Zeebe `MultiInstanceBodyProcessor.evaluateCompletionCondition` →
        // `evaluateBooleanExpression`: a failure (or a non-boolean / null
        // result) is an EXTRACT_VALUE_ERROR on the COMPLETING child — never a
        // silent "not yet" (#1398). Evaluated BEFORE the child's completion is
        // recorded so the incident leaves the body untouched for the redrive.
        //
        // The latch is read FIRST (#1398 review): with
        // `cancelRemainingInstances=false` a fulfilled condition is latched
        // (`MultiInstanceCompletionConditionFulfilled`) and later children skip
        // the evaluation entirely — a variable the condition reads can then
        // change (or become unreadable) without reneging the fulfilled loop.
        //
        // Zeebe evaluates the completion condition in the completing CHILD's
        // scope (#1335, `childContext.getElementInstanceKey()`): `inputElement` /
        // `loopCounter`, child locals, and the output-mapped values are visible,
        // layered over the body's ancestors — the shared `post_view`. Zeebe's
        // `updateOutputCollection` runs BEFORE `evaluateCompletionCondition`, so
        // the condition observes the completing child's slot already written
        // (review r4648913529): overlay the PROSPECTIVE collection (the body's
        // `output_values` with this child's slot replaced) onto the view. A
        // binding of the collection's name the child does NOT inherit from the
        // body — a child-local seed (`zeebe:input` / the #1518 `outputElement`
        // root) or an output-mapped value — still shadows the body collection;
        // the overlay replaces only the body scope's own (stale, pre-update)
        // binding the child view carries.
        let completion_now = if already_fulfilled {
            true
        } else {
            match (completion_condition.as_deref(), &post_view) {
                (None, _) => false,
                (Some(c), Some(view)) => {
                    let prospective = self.mi_body_prospective_collection(
                        instance_key,
                        body_key,
                        index,
                        output.clone(),
                    );
                    let child_binds_name = |name: &str| {
                        // A child-scope local of the name (seeded at activation
                        // or written by a per-child input mapping)…
                        let local = self
                            .state
                            .instances
                            .get(&instance_key)
                            .and_then(|i| i.scope_variables.get(&child_eik))
                            .is_some_and(|locals| locals.contains_key(name));
                        // …or a value the child's output mappings projected into
                        // the post-output view (not present in the raw child
                        // scope view).
                        // Matched on the target ROOT so a dotted target
                        // (`results.flag`) counts (review r4649474283).
                        let mapped = view.contains_key(name)
                            && self.io_outputs(instance_key, &element_id).iter().any(|m| {
                                resolve::io_target_segments(&m.target).first() == Some(&name)
                            });
                        // …or a callee-return / job variable supplied through
                        // the preserved `output_overlay` without a mapping.
                        let overlaid = output_overlay
                            .as_ref()
                            .is_some_and(|o| o.contains_key(name));
                        local || mapped || overlaid
                    };
                    let condition_view;
                    let view = match &prospective {
                        Some((name, collection)) if !child_binds_name(name) => {
                            let mut merged = (**view).clone();
                            merged.insert(name.clone(), collection.clone());
                            condition_view = merged;
                            &condition_view
                        }
                        _ => view,
                    };
                    match expression::evaluate_bool(c, view) {
                        Ok(b) => b,
                        Err(failure) => {
                            let event = self.expression_incident(
                                instance_key,
                                child_eik,
                                element_id,
                                failure,
                                Some(state::IoMappingRedrive::MiChildCompletion {
                                    body_key,
                                    output_overlay: output_overlay.clone(),
                                }),
                            );
                            return (vec![event], Vec::new());
                        }
                    }
                }
                // A completion condition with no `post_view` cannot occur: the
                // view is built whenever a completion condition is present.
                (Some(_), None) => unreachable!(),
            }
        };
        if !child_output_updates.is_empty() {
            let writes = self.propagated_updates(
                instance_key,
                body_key,
                child_output_updates,
                false,
                &events,
            );
            events.extend(writes);
        }
        events.push(Event::MultiInstanceChildCompleted {
            instance_key,
            body_key,
            child_key: child_eik,
            index,
            output: output.clone(),
        });
        // Zeebe `MultiInstanceBodyProcessor.updateOutputCollection` (#1534):
        // the completing child's slot is written into the BODY-local
        // `outputCollection` — only when it actually changes (Zeebe's
        // `VariableBehavior` writes no record for a same-value merge).
        if let Some(update) =
            self.mi_body_collection_update(instance_key, body_key, index, output, &events)
        {
            events.push(update);
        }

        let mut followups = Vec::new();
        // `active_now` still counts this child (its removal event above is not yet
        // applied), so the parallel body is drained when only this child remains.
        let others_active = active_now.saturating_sub(1);
        if completion_now {
            if cancel_remaining {
                // `cancelRemainingInstances=true` (the BPMN default): complete the
                // body now, cancelling the children still running.
                followups.push(Step::CompleteMiBody {
                    instance_key,
                    body_key,
                });
            } else {
                // `cancelRemainingInstances=false`: latch the fulfilment and let
                // the outstanding children run out; the body completes when the
                // last one drains (the drain check below). Latch BEFORE any
                // further evaluation so a later child never re-evaluates the
                // condition (#1398 review).
                if !already_fulfilled {
                    events.push(Event::MultiInstanceCompletionConditionFulfilled {
                        instance_key,
                        body_key,
                    });
                }
                // A sequential body never spawns another child once the
                // condition is fulfilled, so it completes as soon as the current
                // child drains even with unspawned items left; a parallel body
                // spawned all children upfront and waits for them to drain.
                if others_active == 0 && (sequential || spawned >= total) {
                    followups.push(Step::CompleteMiBody {
                        instance_key,
                        body_key,
                    });
                }
            }
        } else if sequential {
            if spawned < total {
                followups.push(Step::ActivateMiChild {
                    instance_key,
                    element_id: mi_element,
                    body_key,
                    index: spawned,
                });
            } else {
                followups.push(Step::CompleteMiBody {
                    instance_key,
                    body_key,
                });
            }
        } else if others_active == 0 && spawned >= total {
            followups.push(Step::CompleteMiBody {
                instance_key,
                body_key,
            });
        }
        (events, followups)
    }

    /// The aggregated `outputCollection` of the MI body `body_key` (uncollected
    /// slots padded with `null`), ready to overlay onto a body-scope evaluation
    /// view — `None` when the element instance is not an MI body or the body
    /// declares no `outputCollection`. Body completion
    /// ([`Self::complete_multi_instance_body`]) and the end-listener restart
    /// ([`Self::restart_listener_chain_events`]) must evaluate the activity's
    /// output mappings against the SAME aggregate view, or the restart reads a
    /// stale body-local binding of the collection name (review r5796393495).
    pub(super) fn mi_body_collection_overlay(
        &self,
        instance_key: Key,
        body_key: Key,
    ) -> Option<BTreeMap<String, Value>> {
        let mi = self
            .state
            .instances
            .get(&instance_key)?
            .multi_instances
            .get(&body_key)?;
        mi.output_collection.as_ref().map(|name| {
            BTreeMap::from([(
                name.clone(),
                Value::List(
                    mi.output_values
                        .iter()
                        .map(|o| o.clone().unwrap_or(Value::Null))
                        .collect(),
                ),
            )])
        })
    }

    /// The PROSPECTIVE body-local `outputCollection` for child `index`
    /// completing with `output` (review r4648913529): `(name, collection)` with
    /// slot `index` replaced, mirroring what
    /// [`Self::mi_body_collection_update`] will commit — `None` when the body
    /// names no collection or the index is out of range. Zeebe's
    /// `MultiInstanceBodyProcessor.updateOutputCollection` runs BEFORE
    /// `evaluateCompletionCondition`, so the completion condition must observe
    /// the completing child's slot already written; the caller overlays this
    /// onto the evaluation view.
    pub(super) fn mi_body_prospective_collection(
        &self,
        instance_key: Key,
        body_key: Key,
        index: usize,
        output: Option<Value>,
    ) -> Option<(String, Value)> {
        let mi = self
            .state
            .instances
            .get(&instance_key)?
            .multi_instances
            .get(&body_key)?;
        let name = mi.output_collection.clone()?;
        let mut slots: Vec<Value> = mi
            .output_values
            .iter()
            .map(|o| o.clone().unwrap_or(Value::Null))
            .collect();
        let slot = slots.get_mut(index)?;
        *slot = output.unwrap_or(Value::Null);
        Some((name, Value::List(slots)))
    }

    /// The body-local `outputCollection` write for child `index` completing
    /// with `output` (#1534): the collection as it stands (`output_values`,
    /// the single authority the body-scope binding mirrors) with slot `index`
    /// replaced — `None` when the body names no collection or the slot value
    /// is unchanged.
    pub(super) fn mi_body_collection_update(
        &self,
        instance_key: Key,
        body_key: Key,
        index: usize,
        output: Option<Value>,
        pending: &[Event],
    ) -> Option<Event> {
        let mi = self
            .state
            .instances
            .get(&instance_key)?
            .multi_instances
            .get(&body_key)?;
        let name = mi.output_collection.clone()?;
        let mut slots: Vec<Value> = mi
            .output_values
            .iter()
            .map(|o| o.clone().unwrap_or(Value::Null))
            .collect();
        let new = output.unwrap_or(Value::Null);
        let slot = slots.get_mut(index)?;
        *slot = new;
        let rebuilt = Value::List(slots.clone());
        // Suppress only when the body-LOCAL binding already equals the rebuilt
        // collection — a child may have overwritten the binding without
        // changing the accumulator (review: `outputElement="=null"`).
        // The comparison accounts for the batch's earlier `pending` writes: a
        // propagated child output mapping targeting `outputCollection` lands in
        // this same body scope before the restoring write (#1982 review).
        let instance = self.state.instances.get(&instance_key)?;
        let current = Self::value_in_scope(instance, pending, body_key, &name);
        if current == Ok(Some(&rebuilt)) {
            return None;
        }
        Some(Event::ScopedVariablesUpdated {
            instance_key,
            scope_key: body_key,
            variables: BTreeMap::from([(name, Value::List(slots))]),
        })
    }

    /// Completes a multi-instance body: cancels any children still running (an
    /// early completion-condition fire), writes the aggregated output collection
    /// (padding uncollected slots with `null`) into the enclosing scope, and takes
    /// its outgoing flow. The activity's output mappings are NOT re-applied here:
    /// they run per inner instance only, as in Zeebe (#1999).
    pub(super) fn complete_multi_instance_body(
        &mut self,
        instance_key: Key,
        body_key: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let (element_id, active): (ElementId, Vec<Key>) = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.multi_instances.get(&body_key))
        {
            Some(mi) => (mi.element_id.clone(), mi.active.iter().copied().collect()),
            None => return (Vec::new(), Vec::new()),
        };
        // #1724: a still-running user-task child is CANCELLED by the early
        // completion below, and its `canceling` task listeners must run first
        // (ADR 0037 §6, as for an instance cancellation). Defer the whole body
        // completion while any child's canceling chain is in flight; the last
        // chain to drain re-drives `CompleteMiBody` (`finalize_task_listener_chain`).
        if let Some(waiting) =
            self.defer_mi_body_for_canceling_listeners(instance_key, &element_id, &active)
        {
            return (waiting, Vec::new());
        }
        let scope = self.scope_of(instance_key, body_key);

        // Build the aggregated output collection (padding uncollected slots with
        // null) and evaluate the activity's output mappings against the body-scope
        // view overlaid with that collection — all while the body scope is still
        // resident (its `ElementCompleted` below tears it down).
        let collection_map = self.mi_body_collection_overlay(instance_key, body_key);
        // #1999: the body does NOT re-apply the activity's output mappings.
        // Zeebe applies them per INNER instance only (merged into the body with
        // propagation, #1982); `MultiInstanceBodyProcessor.onComplete` only
        // propagates the `outputCollection`. Re-evaluating them here against the
        // body view emitted an extra `VARIABLE UPDATED` Zeebe never writes.

        // The body is now committed to completing: mark it dead for this drain so
        // a still-queued parallel sibling activation (`ActivateMiChild`, chained
        // lazily per child since #1539) — or a duplicate `CompleteMiBody` — is
        // dropped by `step_targets_dead_scope`. Without this, a body resting in
        // COMPLETING on its end listeners still has its runtime record, so the
        // owner-exists guard would let the queued sibling mint an orphaned child.
        self.torn_down_scopes.insert(body_key);
        let mut events = Vec::new();
        // Cancel any children still running (reached here via completion condition).
        // Build the element-instance → `Created` user-task index ONCE for this
        // teardown and share it across every per-child cancellation below, so an
        // N-child teardown is O(total user tasks + N) rather than each child
        // rescanning the whole `state.user_tasks` map (#1528 review). The index
        // preserves per-bucket key order, so the emitted events are unchanged.
        let teardown_idx = (!active.is_empty()).then(|| self.teardown_index(instance_key));
        // An ad-hoc container child (a JOB_WORKER ad-hoc MI child, #1170) owns its
        // OWN active tool scope (`adhoc_instances[child].active`), its agent job,
        // and an `adhoc_instances` runtime record — none of which the leaf-only
        // `cancel_mi_child_events` knows about. Tearing such a child down with the
        // leaf path alone would orphan its activated tools (open user tasks, tool
        // jobs, nested containers) and leave its ad-hoc record behind (no
        // `AdHocCompleted`), exactly as the interrupting-boundary teardown was
        // fixed to avoid (#1170). Route it through the container-aware
        // `cancel_adhoc_active_child` (recurses tools, emits `AdHocCompleted`)
        // instead, using the body as the enclosing container key; a non-ad-hoc
        // child (service task, sub-process, call activity) keeps the leaf path.
        // Scopes to flag torn down for this drain; applied AFTER the loop because
        // `teardown_idx` borrows `self.state` immutably for its duration, so
        // the `&mut self.torn_down_scopes` inserts must wait until it is dropped.
        let mut torn_down: Vec<Key> = Vec::new();
        for child in &active {
            if self.is_adhoc_container(instance_key, *child) {
                events.extend(self.cancel_adhoc_active_child(
                    instance_key,
                    body_key,
                    *child,
                    teardown_idx.as_ref(),
                ));
            } else {
                // A non-ad-hoc MI child may itself be an embedded SUB-PROCESS that
                // opened its OWN token scope with an inner flow (inner jobs, timers,
                // nested scopes, open user tasks, call-activity children) running
                // under `child`. `cancel_mi_child_events` sweeps only resources
                // owned DIRECTLY by the child element instance, so tearing a
                // sub-process child down with the leaf path alone would leave its
                // inner job/scope active — orphaning the inner work and keeping the
                // parent process `Active` (the completion condition fires but the
                // instance never ends). Mirror the interrupting-boundary teardown:
                // sweep every descendant token first via `scope_teardown_events`
                // (which also resolves descendant incidents, resets parallel joins,
                // drops nested MI/ad-hoc records, terminates call-activity children
                // and clears scoped compensation) — a leaf child has no
                // descendants, so it returns nothing and the leaf behaviour is
                // byte-identical — then mark the scope torn down for this drain so a
                // still-queued inner activation cannot recreate a token inside the
                // dead scope (the per-drain dead-scope guard), and finally complete
                // the child element instance itself (#1170).
                // The descendants' teardown is nested INSIDE the child's
                // TERMINATING/TERMINATED pair (Zeebe depth-first order, #1535).
                let inner = self.scope_teardown_events(instance_key, *child, teardown_idx.as_ref());
                torn_down.push(*child);
                events.extend(self.cancel_mi_child_events(
                    instance_key,
                    *child,
                    inner,
                    teardown_idx.as_ref(),
                ));
            }
        }
        drop(teardown_idx);
        self.torn_down_scopes.extend(torn_down);
        // The body is an ad-hoc tool (#4761): it completes back to its container,
        // not along outgoing flows. Its output is the loop's collection; the
        // element's output mappings already ran per child (#1999).
        if let Some((container_key, inner_key)) =
            self.adhoc_tool_container_of(instance_key, body_key)
        {
            let (more, followups) = self.complete_adhoc_tool(
                instance_key,
                body_key,
                element_id,
                container_key,
                inner_key,
                Some(collection_map.unwrap_or_default()),
            );
            events.extend(more);
            return (events, followups);
        }
        // Disarm every boundary event armed on the BODY as the loop enters
        // completion (before end listeners, mirroring the sub-process/ad-hoc
        // completion paths). An interrupting boundary on an MI activity is armed
        // on the body (`run_mi_body_activation`), so a natural or zero-item
        // completion must cancel those timers/subscriptions too — otherwise a
        // later timer/message could re-enter the boundary flow of an
        // already-completed body (#1170). A body with no attached boundaries
        // yields nothing here (the common case).
        events.extend(self.cancel_boundary_timers_on(body_key));
        events.extend(self.cancel_boundary_message_subscriptions_on(body_key));
        events.extend(self.cancel_boundary_signal_subscriptions_on(body_key));
        events.extend(self.cancel_boundary_conditional_subscriptions_on(body_key));
        // The output collection propagates OUT of the body to its enclosing (flow)
        // scope — for a top-level loop that is the root, collapsing to the flat
        // `VariablesUpdated`, byte-identical to the pre-scoping engine.
        if let Some(map) = &collection_map {
            events.extend(self.propagated_updates(
                instance_key,
                scope,
                map.clone(),
                false,
                &events,
            ));
        }
        events.push(Event::ElementCompleting {
            instance_key,
            element_instance_key: body_key,
            element_id: element_id.clone(),
        });

        // End-listener gate (ADR 0037): the multi-instance body rests in COMPLETING
        // once every child has finished (Zeebe fires the activity's `end` listeners
        // at the body boundary, not per child). Its output mappings run first
        // (Zeebe ordering: mappings before listeners); `finalize_multi_instance_body`
        // emits the deferred `ElementCompleted` + `MultiInstanceCompleted` + outgoing
        // flows once the chain drains.
        if !self
            .listeners_of(
                instance_key,
                &element_id,
                crate::model::ListenerEventType::End,
            )
            .is_empty()
        {
            let mut listener_vars = (*self.variables_for_element(instance_key, body_key)).clone();
            if let Some(map) = &collection_map {
                listener_vars.extend(map.clone());
            }
            if let Some(job) = self.begin_end_listener_chain(
                instance_key,
                body_key,
                &element_id,
                scope,
                &listener_vars,
            ) {
                events.push(job);
                return (events, Vec::new());
            }
        }

        events.push(Event::ElementCompleted {
            instance_key,
            element_instance_key: body_key,
            element_id: element_id.clone(),
            ended_at: 0,
        });
        events.push(Event::MultiInstanceCompleted {
            instance_key,
            body_key,
        });
        // A multi-instance COMPENSATION HANDLER body completes back to the throw
        // event waiting on it, not along (non-existent) outgoing flows — a
        // handler has no incoming sequence flow, so it is only ever activated by
        // compensation (#897). The match is by the body's element-INSTANCE key
        // (the key the throw journaled in `handler_instance_keys`), with the
        // element-id lookup only for waits replayed from pre-#897 journals.
        // Review r4478383154: this routing runs BEFORE any subscription
        // registration — a handler body is undo work, so it records nothing
        // compensable (mirrors the leaf-activity routing order in `complete`).
        if let Some(throw_eik) = self
            .pending_compensation_handler_by_instance(instance_key, body_key)
            .or_else(|| self.pending_compensation_handler_by_id(instance_key, &element_id, scope))
        {
            let (resume_events, resume_followups) =
                self.resume_compensation_throw(instance_key, &element_id, throw_eik, body_key);
            events.extend(resume_events);
            return (events, resume_followups);
        }
        // #901: the body records its scope subscription over its children's —
        // or, when the MI activity carries its OWN compensation boundary, its
        // explicit handler subscription instead (never both, never neither:
        // `completion_compensation_subscriptions` is the single source of truth
        // for that either/or, shared with every other sub-process completion
        // path).
        events.extend(self.completion_compensation_subscriptions(
            instance_key,
            body_key,
            &element_id,
            scope,
        ));
        let mut followups = Vec::new();
        for (taken, step) in self.take_all_flows(instance_key, &element_id, scope) {
            events.extend(taken);
            followups.push(step);
        }
        (events, followups)
    }

    /// Deferred completion of a multi-instance body whose `end` execution-listener
    /// chain has drained (ADR 0037). Its output collection + mappings already
    /// propagated when the body parked; this emits the parked `ElementCompleted` +
    /// `MultiInstanceCompleted` and takes the activity's outgoing flow, re-derived
    /// from the still-resident body record.
    pub(super) fn finalize_multi_instance_body(
        &mut self,
        instance_key: Key,
        body_key: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let element_id = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.multi_instances.get(&body_key))
        {
            Some(mi) => mi.element_id.clone(),
            None => return (Vec::new(), Vec::new()),
        };
        let scope = self.scope_of(instance_key, body_key);
        let mut events = vec![
            Event::ElementCompleted {
                instance_key,
                element_instance_key: body_key,
                element_id: element_id.clone(),
                ended_at: 0,
            },
            Event::MultiInstanceCompleted {
                instance_key,
                body_key,
            },
        ];
        // A multi-instance COMPENSATION HANDLER body completes back to the throw
        // event waiting on it, not along (non-existent) outgoing flows (#897) —
        // mirrors the listener-free tail in `complete_multi_instance_body`. The
        // match is by the body's element-INSTANCE key, with the element-id
        // lookup only for waits replayed from pre-#897 journals.
        // Review r4478383154: this routing runs BEFORE any subscription
        // registration — a handler body is undo work, so it records nothing
        // compensable.
        if let Some(throw_eik) = self
            .pending_compensation_handler_by_instance(instance_key, body_key)
            .or_else(|| self.pending_compensation_handler_by_id(instance_key, &element_id, scope))
        {
            let (resume_events, resume_followups) =
                self.resume_compensation_throw(instance_key, &element_id, throw_eik, body_key);
            events.extend(resume_events);
            return (events, resume_followups);
        }
        // #901: as in `complete_multi_instance_body` — explicit handler
        // subscription when the MI activity carries its own compensation
        // boundary, otherwise the handlerless scope subscription.
        events.extend(self.completion_compensation_subscriptions(
            instance_key,
            body_key,
            &element_id,
            scope,
        ));
        let mut followups = Vec::new();
        for (taken, step) in self.take_all_flows(instance_key, &element_id, scope) {
            events.extend(taken);
            followups.push(step);
        }
        (events, followups)
    }

    /// The `canceling` task-listener gate of an early multi-instance body
    /// completion (#1724). Returns `Some(events)` when the body must wait:
    /// either a child's canceling chain is already in flight, or one is started
    /// now (the returned events) for every still-running direct user-task child
    /// whose task is `Created` with no other transition pending (a task already
    /// deferring another transition is cancelled immediately, as on instance
    /// cancellation). `None` when no chain must run — the teardown proceeds
    /// synchronously, byte-identical to an element without canceling listeners.
    pub(super) fn defer_mi_body_for_canceling_listeners(
        &mut self,
        instance_key: Key,
        element_id: &str,
        active: &[Key],
    ) -> Option<Vec<Event>> {
        if active.is_empty() {
            return None;
        }
        let listeners = self.task_listeners_of(
            instance_key,
            element_id,
            crate::model::TaskListenerEventType::Canceling,
        );
        let first = listeners.first().cloned();
        let mut in_flight = false;
        let mut starts: Vec<(Key, Key)> = Vec::new();
        for task in self.state.user_tasks.values() {
            if task.instance_key != instance_key
                || task.state != state::UserTaskState::Created
                || !active.contains(&task.element_instance_key)
            {
                continue;
            }
            match task.pending.as_ref().map(|p| p.event_type) {
                Some(crate::model::TaskListenerEventType::Canceling) => in_flight = true,
                Some(_) => {}
                None => starts.push((task.key, task.element_instance_key)),
            }
        }
        // A pinned canceling chain already in flight must hold the body even
        // when the live registry has since emptied (e.g. the sole global
        // canceling listener was deleted): check it before bailing out.
        let Some(first) = first else {
            return in_flight.then(Vec::new);
        };
        if starts.is_empty() {
            return in_flight.then(Vec::new);
        }
        let mut events = Vec::new();
        for (user_task_key, element_instance_key) in starts {
            let pending = state::PendingUserTaskTransition {
                event_type: crate::model::TaskListenerEventType::Canceling,
                assignee: None,
                update: None,
                variables: BTreeMap::new(),
                corrections: crate::model::UserTaskCorrections::default(),
                chain: Vec::new(),
                interrupting_boundary: None,
            };
            events.extend(self.start_task_listener_chain(
                user_task_key,
                instance_key,
                element_instance_key,
                element_id,
                crate::model::TaskListenerEventType::Canceling,
                pending,
                &first,
                None,
            ));
        }
        Some(events)
    }

    /// The multi-instance body whose early completion waits on the canceling
    /// chain of `user_task_key` (on MI child `child_eik`), when that chain is the
    /// LAST of the body's children still in flight (#1724) — `None` when the
    /// task is not a direct MI child, or a sibling's chain is still running.
    pub(super) fn mi_body_awaiting_canceling(
        &self,
        instance_key: Key,
        child_eik: Key,
        user_task_key: Key,
    ) -> Option<Key> {
        let (body_key, mi) = self
            .state
            .instances
            .get(&instance_key)?
            .multi_instances
            .iter()
            .find(|(_, mi)| mi.active.contains(&child_eik))?;
        let others_canceling = self.state.user_tasks.values().any(|t| {
            t.instance_key == instance_key
                && t.key != user_task_key
                && mi.active.contains(&t.element_instance_key)
                && matches!(
                    t.pending.as_ref().map(|p| p.event_type),
                    Some(crate::model::TaskListenerEventType::Canceling)
                )
        });
        (!others_canceling).then_some(*body_key)
    }

    /// Builds the events that cancel a still-running multi-instance child (its job
    /// and element instance), for an early body completion. The child is torn down
    /// WITHOUT completing, so its element lifecycle is
    /// `ElementTerminating`/`ElementTerminated` (Zeebe writes TERMINATED for a
    /// cancelled instance, #1535) — never `ElementCompleting`/`ElementCompleted`,
    /// which would report unfinished work as completed (#1528 review). Returns
    /// events (it does not emit) so it composes inside a `process_step` result.
    ///
    /// `teardown_idx` is the per-teardown element-instance → `Created`
    /// user-task index built once by [`Self::complete_multi_instance_body`] (see
    /// [`Self::teardown_index`]); `None` (the default for
    /// callers outside that teardown) falls back to scanning `state.user_tasks`.
    pub(super) fn cancel_mi_child_events(
        &self,
        instance_key: Key,
        child_eik: Key,
        inner: Vec<Event>,
        teardown_idx: Option<&boundary::TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let element_id = self
            .element_id_of_instance(instance_key, child_eik)
            .unwrap_or_default();
        // Depth-first termination order (#1535): the child's TERMINATING comes
        // FIRST — before its callee, its `inner` descendant teardown and its own
        // resource cleanup — and its TERMINATED last, so no descendant/callee
        // termination is ever reported before its parent began terminating
        // (#1528 review). `ElementTerminating` is a state no-op, so moving it
        // ahead of the cleanup changes only the journal order.
        let [terminating, terminated] =
            boundary::termination_events(instance_key, child_eik, element_id);
        let mut events = vec![terminating];
        events.extend(inner);
        // A call-activity MI child parks its token on a distinct callee PROCESS
        // INSTANCE. The `cancel_all_*_on(child_eik)` sweeps below only reach
        // resources owned by this child element instance, never the separate
        // callee, so an early body completion (satisfied completion condition)
        // would leave the callee running with nothing left to complete it.
        // Terminate the callee here; its `ProcessInstanceTerminated` also seeds
        // the command tail's `cascade_cancel_children` to reap any transitive
        // grandchildren (#1170).
        if let Some(callee) = self.call_activity_child_with(child_eik, teardown_idx) {
            events.extend(self.discard_instance_events_with(callee, teardown_idx));
        }
        if let Some(job_key) = self.active_job_with(child_eik, teardown_idx) {
            events.push(Event::JobCanceled {
                job_key,
                instance_key,
                canceled_at: self.now,
                deadline: None, // stamped centrally in `emit` (#1440)
            });
        }
        events.extend(self.cancel_all_timers_with(child_eik, teardown_idx));
        events.extend(self.cancel_all_subscriptions_with(child_eik, teardown_idx));
        // A human task parked on this element instance must be explicitly
        // cancelled: completing the element instance alone leaves its
        // `state.user_tasks` entry in `Created` (see `state::apply` — only
        // `UserTaskCanceled` moves it to `Canceled`; `ElementCompleted` does
        // not touch it), orphaning the task. This surfaces when an embedded
        // subProcess tool body holds an open user task while its container is
        // cancel-remaining'd (#872). A leaf (non-user-task) child has no such
        // entry, so this is a no-op there. The lookup uses the per-teardown
        // index when one was built (the common cancel-remaining path), so an
        // N-child teardown is O(N) overall rather than scanning every retained
        // user task once per child (#1528 review).
        let parked = match teardown_idx {
            Some(index) => index.first_created_user_task(child_eik),
            None => {
                // The `None` fallback scans every retained user task; a caller
                // tearing down N children must not pay it N times — every
                // teardown loop builds the shared index once and passes it
                // through. The probe lets a regression test assert that scan
                // count, exactly as `cancel_created_user_tasks_on` does.
                #[cfg(test)]
                self.user_task_scan_count
                    .set(self.user_task_scan_count.get() + 1);
                // Count the entries the `find` actually consumes (it stops at
                // the first match), not the whole map (#3010 review).
                let mut examined = 0usize;
                let found = self
                    .state
                    .user_tasks
                    .values()
                    .inspect(|_| examined = examined.saturating_add(1))
                    .find(|t| {
                        t.instance_key == instance_key
                            && t.element_instance_key == child_eik
                            && t.state == state::UserTaskState::Created
                    })
                    .map(|t| t.key);
                self.count_entries_examined(examined);
                found
            }
        };
        if let Some(user_task_key) = parked {
            events.push(Event::UserTaskCanceled {
                user_task_key,
                instance_key,
                canceled_at: self.now,
            });
        }
        // Resolve any incident parked on the child ROOT itself before completing
        // it. `scope_teardown_events` resolves incidents for every *descendant* it
        // sweeps (via `resolve_incidents_on`) but never for the scope root, and
        // `ElementCompleted` touches no incident state — so a child parked on a
        // root incident (a service task's `JobNoRetries`, an input/output ioMapping
        // failure) would keep the completed instance carrying a stale `hasIncident`
        // for a vanished element, and a later external resolve could re-drive the
        // dead token (#1170). `ProcessInstanceCompleted` deliberately retains
        // incidents, so an early MI completion that clears the child's MI record
        // must close the child's own incident here. The `JobCanceled` above makes
        // any parked job terminal first, so the `IncidentResolved` reducer's
        // `Failed`-only job-resurrection guard leaves the cancelled job terminal.
        // A leaf child with no incident yields nothing here, so the behaviour is
        // byte-identical in the common case — mirrors the interrupting-boundary
        // teardown's body-root incident resolution.
        events.extend(self.resolve_incidents_with(instance_key, child_eik, teardown_idx));
        // The child is CANCELLED (its completion condition's remaining instances,
        // an ad-hoc container torn down early), not completed: report it with
        // `ElementTerminating`/`ElementTerminated` — never
        // `ElementCompleting`/`ElementCompleted`, which drive completion
        // listeners, metrics and compensation eligibility for work that did not
        // finish (#1535, Zeebe's TERMINATED lifecycle for torn-down elements;
        // #1528 review).
        events.push(terminated);
        events
    }

    /// Whether `eik` is a multi-instance body of `instance_key`.
    pub(super) fn is_mi_body(&self, instance_key: Key, eik: Key) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.multi_instances.contains_key(&eik))
    }

    /// The multi-instance loop characteristics declared on `element_id`, if any.
    pub(super) fn multi_instance_of(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> Option<crate::model::MultiInstance> {
        self.process_of_instance(instance_key)?
            .element(element_id)
            .and_then(|e| e.multi_instance.clone())
    }
}

/// Whether `events` raise a multi-instance child activation-phase incident on
/// `child_key` (an input-mapping [`state::IoMappingRedrive::MiChildActivation`]
/// or a behaviour [`state::IoMappingRedrive::MiChildBehaviour`] failure — a job
/// property, user-task expression or form-linkage miss): the child stays in
/// ACTIVATING and its `ElementActivated` is withheld (#1724).
pub(super) fn parks_mi_child_activation(events: &[Event], child_key: state::Key) -> bool {
    events.iter().any(|e| {
        matches!(
            e,
            Event::IncidentRaised {
                element_instance_key,
                redrive: Some(
                    state::IoMappingRedrive::MiChildActivation { .. }
                        | state::IoMappingRedrive::MiChildBehaviour { .. }
                ),
                ..
            } if *element_instance_key == child_key
        )
    })
}

/// The step a multi-instance body queues once it is activated (#1539, #2108):
/// an empty loop completes the body; a sequential loop activates its first
/// child directly (Zeebe's `activateChildInstance`); a parallel loop goes
/// through one batch hop (Zeebe's `ProcessInstanceBatch ACTIVATE`) before its
/// first child, and each child then queues its next sibling after its own
/// behaviour (`activate_mi_child`), reproducing Zeebe's FIFO interleaving.
pub(super) fn first_mi_step(
    instance_key: Key,
    element_id: String,
    body_key: Key,
    total: usize,
    sequential: bool,
) -> Step {
    match mi_start::mi_start(total, sequential) {
        mi_start::MiStart::Complete => Step::CompleteMiBody {
            instance_key,
            body_key,
        },
        mi_start::MiStart::FirstChild => Step::ActivateMiChild {
            instance_key,
            element_id,
            body_key,
            index: 0,
        },
        mi_start::MiStart::Batch => Step::ActivateMiBatch {
            instance_key,
            element_id,
            body_key,
        },
    }
}
