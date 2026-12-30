//! Call-activity lifecycle: child spawn, output projection, and the
//! call-depth guard.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block holding the whole call-activity concern —
//! spawning a callee instance from a sequence-flow call activity or an ad-hoc
//! tool, projecting the child's output back onto the caller on completion, and
//! the recursion-depth guard. Pure movement of whole methods; no logic change.

use std::collections::BTreeMap;

use super::{Engine, Step};
use crate::event::Event;
use crate::model::{ElementKind, Value};
use crate::state::{self, Key, ProcessInstanceState};

impl Engine {
    /// Builds the [`Step::CompleteCallActivity`] that releases a parent's parked
    /// call-activity token when `child_instance_key` (a call-activity child)
    /// completes, or `None` when the instance is not a call-activity child or its
    /// parent's call-activity element instance is no longer active (interrupted /
    /// cancelled). The child's final variables are captured here so the call
    /// activity's output mappings can project them after the terminal
    /// `ProcessInstanceCompleted` drops them.
    pub(super) fn call_activity_completion_step(&self, child_instance_key: Key) -> Option<Step> {
        let child = self.state.instances.get(&child_instance_key)?;
        let parent = child.parent_process_instance_key?;
        let call_eik = child.parent_element_instance_key?;
        // A parent under a chunked cancel (#2578) is terminating: its call
        // token is never released, so it takes no outgoing flow between
        // cancel chunks.
        if self.cancel_is_pending(parent) || self.scope_teardown_halts(parent, call_eik) {
            return None;
        }
        let parent_instance = self.state.instances.get(&parent)?;
        let element_id = parent_instance.active.get(&call_eik)?.clone();
        let child_variables = (*child.variables).clone();
        Some(Step::CompleteCallActivity {
            instance_key: parent,
            element_instance_key: call_eik,
            element_id,
            child_variables,
        })
    }

    /// The durable record of a completing child's output for its parent's
    /// release (#2118), or `None` when the child has no parent parked on its
    /// call activity. Must be read before `ProcessInstanceCompleted`
    /// drops the child's variables.
    pub(super) fn call_release_retained_event(&self, child_instance_key: Key) -> Option<Event> {
        let child = self.state.instances.get(&child_instance_key)?;
        let parent = child.parent_process_instance_key?;
        let call_eik = child.parent_element_instance_key?;
        if self.cancel_is_pending(parent) || self.scope_teardown_halts(parent, call_eik) {
            return None;
        }
        self.state.instances.get(&parent)?.active.get(&call_eik)?;
        // Always retained, in full, while the parent is parked, so a
        // legacy-shaped repair resolves from this record alone, never from
        // whether the child shell is still cached (#2118). The complete
        // output is kept even when the call consumes none of it: a migration
        // can retarget the parked call to one that does.
        let variables = (*child.variables).clone();
        Some(Event::CallReleaseOutputsRetained {
            instance_key: parent,
            call_element_instance_key: call_eik,
            child_instance_key,
            variables,
        })
    }

    /// The live call-activity child instance parked on `call_eik` (a parent's
    /// call-activity element instance), if any. A call activity spawns exactly
    /// one child, found here by its `parentElementInstanceKey` back-link.
    /// Includes a `Terminating` child so an interrupt still reaps one already
    /// mid-drain, and a `Suspended` child: suspension freezes the child's
    /// progress, not its lifetime, so a host teardown must still reap it
    /// (a surviving suspended child would run orphaned work once resumed).
    /// Selection is deterministic (lowest instance key) so that, even if state
    /// ever held multiple matches (a bug or partial-replay artifact),
    /// boundary-interrupt cancellation always targets the same child.
    pub(super) fn call_activity_child_of(&self, call_eik: Key) -> Option<Key> {
        self.count_resource_scan(self.state.instances.len());
        self.live_call_activity_children()
            .filter(|(parent, _)| *parent == call_eik)
            .map(|(_, child)| child)
            .min()
    }

    /// Batched form of [`Self::call_activity_child_of`]: one partition scan
    /// indexing the live child of every call-activity element instance in
    /// `call_eiks` (lowest key wins, same lifecycle filter).
    pub(super) fn call_activity_children_of(
        &self,
        call_eiks: &std::collections::BTreeSet<Key>,
    ) -> std::collections::BTreeMap<Key, Key> {
        let mut out = std::collections::BTreeMap::new();
        if call_eiks.is_empty() {
            return out;
        }
        for (parent, child) in self.live_call_activity_children() {
            if call_eiks.contains(&parent) {
                out.entry(parent)
                    .and_modify(|c: &mut Key| *c = (*c).min(child))
                    .or_insert(child);
            }
        }
        out
    }

    /// The live callee of every call-activity element instance of
    /// `instance_key` (call eik → lowest live child key), read from the
    /// `children_by_parent` index instead of scanning every instance (#1767).
    /// Same lifecycle filter as [`Self::call_activity_child_of`].
    pub(super) fn live_callees_of_instance(&self, instance_key: Key) -> BTreeMap<Key, Key> {
        let mut out = BTreeMap::new();
        for child in self
            .state
            .children_by_parent
            .get(&instance_key)
            .into_iter()
            .flatten()
        {
            let Some(i) = self.state.instances.get(child) else {
                continue;
            };
            if !Self::is_live_child(i) {
                continue;
            }
            if let Some(p) = i.parent_element_instance_key {
                out.entry(p)
                    .and_modify(|c: &mut Key| *c = (*c).min(i.key))
                    .or_insert(i.key);
            }
        }
        out
    }

    pub(super) fn is_live_child(i: &state::ProcessInstance) -> bool {
        matches!(
            i.state,
            ProcessInstanceState::Active
                | ProcessInstanceState::Terminating
                | ProcessInstanceState::Suspended
        )
    }

    /// Whether `instance_key` has at least one live (active / terminating /
    /// suspended) call-activity child resident in hot state (#2087). Such a
    /// parent is parked on its call activity waiting for the child's
    /// completion to release it, and that release looks the parent up in
    /// RESIDENT state — so it must never be cold-spilled while the child runs.
    ///
    /// A completed child still awaiting its release (#2145, see
    /// [`Self::child_awaits_release`]) counts too: the stranded-completion
    /// safety net releases the parent through the same resident lookup.
    pub(super) fn has_live_resident_child(&self, instance_key: Key) -> bool {
        // #2118: a retained, unconsumed release keeps its parent resident.
        if self.state.has_pending_call_release_for_parent(instance_key) {
            return true;
        }
        self.has_live_or_awaiting_resident_child(instance_key)
    }

    /// The child-only half of [`Self::has_live_resident_child`]: a live
    /// resident child or a completed child awaiting its release. Batched
    /// callers (`resume_pinned_instances`) pin retained-release parents in a
    /// single pass and use this to avoid an O(parents × releases) scan.
    pub(super) fn has_live_or_awaiting_resident_child(&self, instance_key: Key) -> bool {
        self.state
            .children_by_parent
            .get(&instance_key)
            .into_iter()
            .flatten()
            .any(|child| {
                self.state
                    .instances
                    .get(child)
                    .is_some_and(Self::is_live_child)
                    || self.child_awaits_release(*child)
            })
    }

    /// Whether `child_key` is a COMPLETED call-activity child whose resident
    /// parent is still active on the call activity that spawned it — the
    /// lost-release shape (#2087). A healthy completion releases the parent in
    /// the same command, but between commands this also holds when the
    /// release itself raised an incident (e.g. a failed output mapping) that
    /// parks the parent on the call activity, and for stranded shapes the net
    /// declines to repair (output-consuming calls, execution listeners). The
    /// pin is deliberately conservative: such a child is the only record a
    /// release can be replayed from, so eviction keeps it (and its parent)
    /// resident until the incident is resolved or the instance is handled by
    /// hand (#2145).
    pub(super) fn child_awaits_release(&self, child_key: Key) -> bool {
        let Some(child) = self.state.instances.get(&child_key) else {
            return false;
        };
        let (Some(parent), Some(call_eik)) = (
            child.parent_process_instance_key,
            child.parent_element_instance_key,
        ) else {
            return false;
        };
        // #2118: once the child's output is retained durably, the shell is
        // no longer the release's only record — the parent is kept resident
        // by the retained record instead (`has_live_resident_child`).
        if self
            .state
            .pending_call_releases
            .get(&call_eik)
            .is_some_and(|r| r.parent_instance_key == parent && r.child_instance_key == child_key)
        {
            return false;
        }
        // Active OR Suspended: suspending a parked parent keeps its call
        // token in `active`, and the release is still owed once it resumes —
        // evicting the child meanwhile would lose the only record of it.
        child.state == ProcessInstanceState::Completed
            && self.state.instances.get(&parent).is_some_and(|p| {
                matches!(
                    p.state,
                    ProcessInstanceState::Active | ProcessInstanceState::Suspended
                ) && p.active.contains_key(&call_eik)
            })
    }

    /// `(parent call-activity element-instance key, child instance key)` for
    /// every live (active / terminating / suspended) child instance — the
    /// single predicate both lookups above derive from.
    fn live_call_activity_children(&self) -> impl Iterator<Item = (Key, Key)> + '_ {
        self.state.instances.values().filter_map(|i| {
            if Self::is_live_child(i) {
                i.parent_element_instance_key.map(|p| (p, i.key))
            } else {
                None
            }
        })
    }

    /// Depth of `instance_key` in the call-activity parent chain (0 for a
    /// top-level instance). Used to cap runaway recursion.
    pub(super) fn call_activity_depth(&self, instance_key: Key) -> usize {
        let mut depth = 0;
        let mut cursor = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.parent_process_instance_key);
        while let Some(parent) = cursor {
            depth += 1;
            if depth >= MAX_CALL_ACTIVITY_DEPTH {
                break;
            }
            cursor = self
                .state
                .instances
                .get(&parent)
                .and_then(|i| i.parent_process_instance_key);
        }
        depth
    }

    /// Re-drives a call activity's child-process spawn after its input-mapping
    /// incident is resolved (#946). The call-activity element instance is already
    /// ACTIVATED with its boundary events armed (they were armed on the first
    /// pass, before the input mapping failed); this re-derives the callee id and
    /// the activating variable view and re-attempts only the spawn — re-applying
    /// the now-fixed input mappings and creating the child — without re-arming the
    /// boundary events or re-emitting the element's activation.
    pub(super) fn retry_call_activity_spawn(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        preserved_seed: Option<BTreeMap<String, Value>>,
    ) -> (Vec<Event>, Vec<Step>) {
        // Ad-hoc call-activity tool (issue #1159): the tool element is pruned from
        // the flat element graph, so `element_kind` returns `None` for it and the
        // ordinary spawn path below would silently no-op. Re-run the ad-hoc tool
        // spawn (its catalog callee id + input mappings + `propagateAllParentVariables`
        // seed) instead, so resolving a spawn incident actually creates the child.
        if let Some((container_key, _inner_key)) =
            self.adhoc_tool_container_of(instance_key, element_instance_key)
        {
            return self.respawn_adhoc_call_activity_tool(
                instance_key,
                element_instance_key,
                container_key,
                element_id,
                preserved_seed,
            );
        }
        let (called, propagate_all_parent) = match self.element_kind(instance_key, &element_id) {
            Some(ElementKind::CallActivity {
                called_process_id,
                propagate_all_parent_variables,
                ..
            }) => (called_process_id, propagate_all_parent_variables),
            _ => return (Vec::new(), Vec::new()),
        };
        // Evaluate the retry in the call activity's OWN variable view, exactly
        // as its first pass did. `variables_for_element` resolves the element
        // instance's registered scope when it has one — a MULTI-INSTANCE child's
        // `inputElement` / `loopCounter` bindings (#1175), or element-local
        // variables a process-instance modification seeded into it (#1374) —
        // and otherwise falls back to the enclosing scope. Evaluating against
        // the enclosing scope instead would re-fail (or resolve wrongly) a
        // callee-id or input mapping that reads those element-local bindings.
        // An MI child's completion still routes back through `complete_mi_child`
        // (via `complete_call_activity`'s MI-child detection).
        let eval_scope = element_instance_key;
        let element_vars = (*self.variables_for_element(instance_key, eval_scope)).clone();
        // The call activity is already applied here, so its own registered
        // scope (if any) and its enclosing scope are both readable from state.
        let parent_scope = self.scope_of(instance_key, element_instance_key);
        self.spawn_call_activity_child(
            instance_key,
            element_instance_key,
            &element_id,
            &called,
            propagate_all_parent,
            &element_vars,
            CallScope::Under(parent_scope),
        )
    }

    /// Spawns the child process instance for an activating call activity and
    /// links it back to the parent (`parentProcessInstanceKey` /
    /// `parentElementInstanceKey`). The parent's call-activity element instance
    /// stays ACTIVATED (its token parked) until the child finishes. Variables
    /// cross the boundary through the call activity's input mappings and, when
    /// `propagate_all_parent` is set (Zeebe `propagateAllParentVariables`, the
    /// default), *all* variables visible in the call activity's scope — the input
    /// mappings applied on top (isolated child scope). An unknown callee, or
    /// exceeding the recursion depth cap, parks the token on a recoverable
    /// incident instead.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn spawn_call_activity_child(
        &mut self,
        parent_instance: Key,
        call_eik: Key,
        element_id: &str,
        called_process_id: &str,
        propagate_all_parent: bool,
        element_vars: &BTreeMap<String, Value>,
        call_scope: CallScope,
    ) -> (Vec<Event>, Vec<Step>) {
        // Input mappings are evaluated into the call activity's local scope
        // regardless (Zeebe: they seed the child's local variables). With
        // `propagate_all_parent` (the Zeebe `propagateAllParentVariables`
        // default), *all* variables visible in the call activity's scope also
        // cross into the child, with the input-mapping results layered on top
        // (child-local wins). With it off, only the input-mapping results cross —
        // an isolated child seeded purely by the mappings.
        let inputs = self.io_inputs(parent_instance, element_id);
        let is_multi_instance = self
            .multi_instance_of(parent_instance, element_id)
            .is_some();
        let input_results = if inputs.is_empty() {
            BTreeMap::new()
        } else {
            match self.eval_io_mappings_in(element_vars, &inputs) {
                Ok(mut updates) => {
                    // `loopCounter` is a reserved MI binding on the call
                    // activity's local scope (read back by `complete_mi_child`
                    // for `outputElement`). Drop a user input mapping targeting
                    // it, exactly as the regular MI input path does, so the
                    // local projection can never clobber the engine-owned counter.
                    if is_multi_instance {
                        updates.remove("loopCounter");
                    }
                    updates
                }
                Err(failure) => {
                    // A call-activity input mapping that fails to evaluate halts the
                    // call activity with an `IO_MAPPING_ERROR` incident rather than
                    // starting the child process against a silently-unset variable
                    // (#939/#946). Resolution re-drives only the *spawn*
                    // (`CallActivitySpawn`) for the already-activated call activity —
                    // its boundary events were armed on the first pass and must not
                    // be re-armed.
                    let event = self.io_mapping_incident(
                        parent_instance,
                        call_eik,
                        element_id.to_string(),
                        failure,
                        state::IoMappingRedrive::CallActivitySpawn,
                    );
                    return (vec![event], Vec::new());
                }
            }
        };
        // Zeebe parity (#1536): the input-mapping results are first created as
        // variables LOCAL to the call activity's element instance, then copied
        // into the child. Journaled ahead of the spawn so the order matches
        // Zeebe's record stream (call-activity VARIABLE CREATED, then the child's).
        //
        // The call activity's activation may still be pending in this same batch
        // (not yet applied to state), so its scope parent is taken from the caller
        // (`call_scope`) rather than looked up — a lookup would see no registered
        // scope and fall back to the process root, cutting a nested call off from
        // its enclosing locals or clobbering a multi-instance child's body parent.
        let mut local_events = self.local_element_variable_events_under(
            parent_instance,
            call_eik,
            match call_scope {
                CallScope::Under(parent) => Some(parent),
                CallScope::PreRegistered => None,
            },
            input_results.clone(),
            &[],
        );
        let child_vars = if propagate_all_parent {
            let mut merged = element_vars.clone();
            merged.extend(input_results);
            merged
        } else {
            input_results
        };
        let (events, steps) = self.spawn_call_activity_instance(
            parent_instance,
            call_eik,
            element_id,
            called_process_id,
            element_vars,
            child_vars,
            None,
        );
        // A recoverable spawn incident (unresolvable callee expression, unknown
        // callee, depth cap) creates no child. Its input-local writes are dropped
        // with it: the spawn retry re-evaluates the input mappings from the same
        // pre-input view, so committing them now would feed the retry its own
        // results (`n := n + 1` seeding `n + 2`) and could change how a
        // `=calledElement` expression resolves on retry.
        if !steps
            .iter()
            .any(|s| matches!(s, Step::ActivateCalledProcess { .. }))
        {
            return (events, steps);
        }
        local_events.extend(events);
        (local_events, steps)
    }

    /// Shared child-process spawn for a call activity, whether it is reached on
    /// an ordinary sequence flow ([`Engine::spawn_call_activity_child`]) or as an ad-hoc
    /// tool ([`Engine::activate_adhoc_tool`], issue #1159). Resolves the callee id (a
    /// literal or a FEEL `=` expression, evaluated against `eval_view`), guards
    /// runaway recursion, resolves the called definition, and — on success —
    /// creates the child process instance seeded with the caller-prepared
    /// `child_seed` variables, linked back to `call_eik` via
    /// `parentElementInstanceKey`/`parentProcessInstanceKey` so its completion
    /// releases the parent's parked call-activity token. An unresolvable callee
    /// expression, an unknown callee, or exceeding the depth cap parks the token
    /// on a recoverable incident instead (no child is created). The caller owns
    /// the input mappings and the `propagateAllParentVariables` seed decision, so
    /// this single site owns only the callee-resolution + spawn machinery.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn spawn_call_activity_instance(
        &mut self,
        parent_instance: Key,
        call_eik: Key,
        element_id: &str,
        called_process_id: &str,
        eval_view: &BTreeMap<String, Value>,
        child_seed: BTreeMap<String, Value>,
        // The ad-hoc tool's single-pass input projection to preserve on any
        // recoverable spawn incident (issue #1159 / #1176), or `None` for a
        // mainstream sequence-flow call activity. When `Some`, a spawn incident
        // records this projection (`AdHocCallActivitySpawn.child_seed`) so the
        // post-resolve respawn overlays it onto a FRESH all-parent view instead of
        // re-projecting the tool's (possibly chained) input mappings against the
        // already-mutated child scope; a mainstream call activity (`None`)
        // re-derives its seed idempotently from its still-stable element scope and
        // so carries the plain [`state::IoMappingRedrive::CallActivitySpawn`].
        adhoc_input_projection: Option<BTreeMap<String, Value>>,
    ) -> (Vec<Event>, Vec<Step>) {
        // The recoverable-spawn-incident redrive: for an ad-hoc tool it preserves
        // the single-pass input projection so the respawn does not re-evaluate the
        // tool's (possibly chained) input mappings; for a mainstream call activity
        // it is the plain spawn-retry marker. Built **lazily** — only an incident
        // path needs it, and the ad-hoc variant clones just the preserved input
        // projection, so the hot success path must not pay that copy: it moves the
        // original `child_seed` straight into `ProcessInstanceCreated` instead.
        let spawn_redrive = || match &adhoc_input_projection {
            Some(projection) => state::IoMappingRedrive::AdHocCallActivitySpawn {
                child_seed: projection.clone(),
            },
            None => state::IoMappingRedrive::CallActivitySpawn,
        };
        // The callee id may be a literal or a FEEL `=` expression (C8
        // `zeebe:calledElement processId`), resolved against the activating view.
        // A failing expression must surface as an expression-evaluation incident
        // that names the expression — not fall back to the raw `=…` text, which
        // would masquerade as an "unknown called process '=…'" lookup miss and
        // point diagnosis at the wrong thing.
        let called = {
            let trimmed = called_process_id.trim();
            if trimmed.starts_with('=') {
                match crate::feel::eval_string(trimmed, eval_view) {
                    Ok(id) => id,
                    Err(err) => {
                        let incident_key = self.mint_key();
                        return (
                            vec![Event::IncidentRaised {
                                incident_key,
                                instance_key: parent_instance,
                                element_instance_key: call_eik,
                                element_id: element_id.to_string(),
                                kind: state::IncidentKind::ExpressionEvaluation,
                                // Recoverable via a spawn retry (issue #1159): once
                                // the operator fixes the variables the `=calledElement`
                                // expression reads, resolving the incident re-attempts
                                // the spawn (`RetryCallActivitySpawn`) rather than
                                // completing the parked call activity / ad-hoc tool
                                // with no child.
                                redrive: Some(spawn_redrive()),
                                reason: format!(
                                    "call activity '{element_id}' could not evaluate \
                                     calledElement expression '{called_process_id}': {err}"
                                ),
                                job_key: None,
                                created_at: self.now,
                            }],
                            Vec::new(),
                        );
                    }
                }
            } else {
                called_process_id.to_string()
            }
        };
        // Guard runaway recursion (self / mutually-recursive callees).
        if self.call_activity_depth(parent_instance) >= MAX_CALL_ACTIVITY_DEPTH {
            let incident_key = self.mint_key();
            return (
                vec![Event::IncidentRaised {
                    incident_key,
                    instance_key: parent_instance,
                    element_instance_key: call_eik,
                    element_id: element_id.to_string(),
                    kind: state::IncidentKind::CalledElementError,
                    redrive: Some(spawn_redrive()),
                    reason: format!(
                        "call activity '{element_id}' exceeded the maximum child-instance depth \
                         of {MAX_CALL_ACTIVITY_DEPTH} calling '{called}' (possible unbounded \
                         recursion)"
                    ),
                    job_key: None,
                    created_at: self.now,
                }],
                Vec::new(),
            );
        }
        // Resolve the called definition (latest deployed version by id); copy the
        // fields we need so the immutable `state` borrow ends before we mint keys.
        // Suspended versions are skipped (#2177): the highest active version is
        // the callee; when every version is suspended the call raises a
        // recoverable incident (resume + resolve re-drives the spawn).
        let all_suspended = self.state.processes.contains_key(&called);
        let resolved = self
            .state
            .latest_active_process(&called)
            .map(|d| (d.key, d.version, d.definition.start_event.clone()));
        let Some((process_definition_key, version, start_event)) = resolved else {
            let reason = if all_suspended {
                format!(
                    "call activity '{element_id}' references called process '{called}' whose every deployed version is suspended"
                )
            } else {
                format!("call activity '{element_id}' references unknown called process '{called}'")
            };
            let incident_key = self.mint_key();
            return (
                vec![Event::IncidentRaised {
                    incident_key,
                    instance_key: parent_instance,
                    element_instance_key: call_eik,
                    element_id: element_id.to_string(),
                    kind: state::IncidentKind::CalledElementError,
                    // Recoverable via a spawn retry (issue #1159): deploying the
                    // missing callee and resolving the incident re-attempts the
                    // spawn instead of completing the parent with no child.
                    redrive: Some(spawn_redrive()),
                    reason,
                    job_key: None,
                    created_at: self.now,
                }],
                Vec::new(),
            );
        };
        // A callee fenced by an in-flight deletion admits no new child on this
        // partition (#2279), exactly like `CreateInstance`. Held back as a
        // recoverable incident: once the deletion is rejected (fence released)
        // resolving it re-drives the spawn; if the deletion completes, the
        // callee is gone and the re-drive reports it as unknown.
        if self
            .state
            .creation_blocked_by_deletion(&process_definition_key)
        {
            let incident_key = self.mint_key();
            return (
                vec![Event::IncidentRaised {
                    incident_key,
                    instance_key: parent_instance,
                    element_instance_key: call_eik,
                    element_id: element_id.to_string(),
                    kind: state::IncidentKind::CalledElementError,
                    redrive: Some(spawn_redrive()),
                    reason: format!(
                        "call activity '{element_id}' references called process '{called}' \
                         whose definition {process_definition_key} is being deleted"
                    ),
                    job_key: None,
                    created_at: self.now,
                }],
                Vec::new(),
            );
        }
        // Zeebe parity (#2107, #2114): `finalizeActivation` mints the child key
        // and copies the seed variables inline (`CalledProcessSeeded`), while
        // the child PROCESS activation is a queued follow-up — see
        // [`Step::ActivateCalledProcess`]. The child key is journaled here, by
        // the seed record, so a step the terminal-scope guard later drops still
        // leaves its key reservation in the journal: the live allocator and the
        // one replay rebuilds agree.
        let child_instance_key = self.mint_key();
        (
            vec![Event::CalledProcessSeeded {
                instance_key: parent_instance,
                call_element_instance_key: call_eik,
                child_instance_key,
                process_id: called.clone(),
                variables: child_seed.clone(),
            }],
            vec![Step::ActivateCalledProcess {
                instance_key: parent_instance,
                call_element_instance_key: call_eik,
                child_instance_key,
                process_id: called,
                variables: child_seed,
                process_definition_key,
                version,
                start_event,
            }],
        )
    }

    /// The context a call activity's `zeebe:output` mappings evaluate in (#2109):
    /// the variables visible from the call activity's own element-instance scope
    /// (its locals, then every ancestor up to the root) with the child's
    /// variables layered on top. Zeebe's `CallActivityProcessor.onComplete` ->
    /// `BpmnVariableMappingBehavior.applyOutputMappings` evaluates there, so a
    /// name the child never set falls through to the parent scope chain instead
    /// of resolving to `null` against the child document alone. The single
    /// canonical builder for every call-activity completion route (ordinary,
    /// multi-instance child, ad-hoc tool).
    pub(super) fn call_activity_output_context(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        child_variables: &BTreeMap<String, Value>,
    ) -> BTreeMap<String, Value> {
        let mut context = (*self.variables_for_element(instance_key, element_instance_key)).clone();
        for (name, value) in child_variables {
            context.insert(name.clone(), value.clone());
        }
        context
    }

    /// Completes a call-activity token once its child process instance finished.
    /// With `propagateAllChildVariables` (the Zeebe default) the child's final
    /// variables are merged back into the parent scope (child wins on a name
    /// collision); the call activity's output mappings then project on top
    /// (isolated scopes). Completes the element, disarms its boundary events and
    /// takes its outgoing flow. A no-op if the element instance is no longer
    /// active (a boundary event interrupted the wait before the child finished).
    pub(super) fn complete_call_activity(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        child_variables: BTreeMap<String, Value>,
    ) -> (Vec<Event>, Vec<Step>) {
        let still_active = self
            .state
            .instances
            .get(&instance_key)
            .map(|i| i.active.contains_key(&element_instance_key))
            .unwrap_or(false);
        // Defence in depth for any release route (#2578): a parent under a
        // chunked cancel never resumes.
        if !still_active
            || self.cancel_is_pending(instance_key)
            || self.scope_teardown_halts(instance_key, element_instance_key)
        {
            return (Vec::new(), Vec::new());
        }
        // A call activity used *as an ad-hoc tool* (issue #1159) is not a leaf on
        // an ordinary sequence flow: its element instance hangs off an
        // `AD_HOC_SUB_PROCESS_INNER_INSTANCE` whose scope is the ad-hoc container
        // that still lists it active. Its completion must feed the container's
        // `outputElement`/loop (via `complete_adhoc_tool`), not take an outgoing
        // sequence flow, so route it there — carrying the child's produced
        // variables so the tool's output mapping projects them for real.
        if let Some((container_key, inner_key)) =
            self.adhoc_tool_container_of(instance_key, element_instance_key)
        {
            return self.complete_adhoc_call_activity_tool(
                instance_key,
                element_instance_key,
                element_id,
                container_key,
                inner_key,
                child_variables,
            );
        }
        // Zeebe `propagateAllChildVariables` (default true when the attribute is
        // absent). When off, only the output mappings cross back.
        let propagate_all_child = match self.element_kind(instance_key, &element_id) {
            Some(ElementKind::CallActivity {
                propagate_all_child_variables,
                ..
            }) => propagate_all_child_variables,
            _ => true,
        };
        let scope = self.scope_of(instance_key, element_instance_key);

        // A call-activity that is a MULTI-INSTANCE child (its token parks in an MI
        // body whose loop element is this call activity) must NOT take the
        // activity's outgoing flow on completion — its result feeds the loop's
        // output collection / completion condition, and the loop advances the next
        // child or drains the body. `complete_call_activity` is reached directly
        // (the callee process instance drained), bypassing the MI-child detection
        // in `complete`, so without this route a normally-completing MI
        // call-activity loop would leave the callee's key in the body's `active`
        // set and hang forever (#1170). Build the child's produced-output overlay
        // exactly as the ordinary path would (propagateAllChildVariables first,
        // then the activity's own `zeebe:output`, which overrides) and hand it to
        // `complete_mi_child`.
        let is_mi_child = scope != 0
            && self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| i.multi_instances.get(&scope))
                .map(|mi| mi.element_id == element_id)
                .unwrap_or(false);
        if is_mi_child {
            let mut overlay: BTreeMap<String, Value> = BTreeMap::new();
            if propagate_all_child && !child_variables.is_empty() {
                overlay.extend(child_variables.clone());
            }
            let outputs = self.io_outputs(instance_key, &element_id);
            if !outputs.is_empty() {
                match self.eval_io_mappings_in(
                    &self.call_activity_output_context(
                        instance_key,
                        element_instance_key,
                        &child_variables,
                    ),
                    &outputs,
                ) {
                    Ok(updates) => overlay.extend(updates),
                    Err(failure) => {
                        // Same halt-on-mapping-failure semantics as the ordinary
                        // path: park the call activity on an incident whose
                        // resolution re-drives its completion against the captured
                        // child variables (#939/#946), rather than dropping the
                        // child with a silently-unset output.
                        let event = self.io_mapping_incident(
                            instance_key,
                            element_instance_key,
                            element_id,
                            failure,
                            state::IoMappingRedrive::CallActivityCompletion {
                                child_variables: child_variables.clone(),
                            },
                        );
                        return (vec![event], Vec::new());
                    }
                }
            }
            return self.complete_mi_child(
                instance_key,
                element_instance_key,
                element_id,
                scope,
                Some(overlay),
            );
        }

        // With output mappings declared, Zeebe merges the child's variables
        // LOCAL to the call activity's element instance (`mergeLocalDocument`,
        // #1536) — only the output mappings then write to the flow scope. Names
        // whose value is unchanged IN THE CALL ACTIVITY'S OWN SCOPE (e.g. an input
        // mapping round-tripped through the child) produce no write; an ancestor's
        // equal value does not count, as the call activity has no local binding
        // for it. Planned BEFORE `ElementCompleted`, whose applier tears the call
        // activity's scope down — a write after it would resurrect the scope of
        // an already-completed element.
        let outputs = self.io_outputs(instance_key, &element_id);
        let mut events = Vec::new();
        if !outputs.is_empty() {
            let changed: BTreeMap<String, Value> = {
                let local = self
                    .state
                    .instances
                    .get(&instance_key)
                    .and_then(|i| i.scope_variables.get(&element_instance_key));
                child_variables
                    .iter()
                    .filter(|(name, value)| local.and_then(|l| l.get(*name)) != Some(*value))
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect()
            };
            events.extend(self.local_element_variable_events(
                instance_key,
                element_instance_key,
                changed,
                &events,
            ));
        }
        events.extend([
            Event::ElementCompleting {
                instance_key,
                element_instance_key,
                element_id: element_id.clone(),
            },
            Event::ElementCompleted {
                instance_key,
                element_instance_key,
                element_id: element_id.clone(),
                ended_at: 0,
            },
        ]);
        events.extend(self.cancel_boundary_timers_on(element_instance_key));
        events.extend(self.cancel_boundary_message_subscriptions_on(element_instance_key));
        events.extend(self.cancel_boundary_signal_subscriptions_on(element_instance_key));
        events.extend(self.cancel_boundary_conditional_subscriptions_on(element_instance_key));
        // propagateAllChildVariables (no output mappings): merge every variable
        // the child finished with back into the parent scope (child wins on
        // collision).
        if outputs.is_empty() && propagate_all_child && !child_variables.is_empty() {
            events.extend(self.propagated_updates(
                instance_key,
                scope,
                child_variables.clone(),
                false,
                &events,
            ));
        }
        if !outputs.is_empty() {
            match self.eval_io_mappings_in(
                &self.call_activity_output_context(
                    instance_key,
                    element_instance_key,
                    &child_variables,
                ),
                &outputs,
            ) {
                Ok(updates) => {
                    if !updates.is_empty() {
                        events.extend(self.propagated_updates(
                            instance_key,
                            scope,
                            updates,
                            false,
                            &events,
                        ));
                    }
                }
                Err(failure) => {
                    // A call-activity output mapping that fails to evaluate halts the
                    // call activity with an `IO_MAPPING_ERROR` incident instead of
                    // completing it with a silently-unset output (#939/#946).
                    // Resolution re-drives its *completion* against the captured
                    // child variables (`CallActivityCompletion`) — the completed
                    // child that produced them is gone by resolution time, so they
                    // are preserved on the incident and re-projected through the
                    // output mappings.
                    let event = self.io_mapping_incident(
                        instance_key,
                        element_instance_key,
                        element_id,
                        failure,
                        state::IoMappingRedrive::CallActivityCompletion {
                            child_variables: child_variables.clone(),
                        },
                    );
                    return (vec![event], Vec::new());
                }
            }
        }
        let mut followups = Vec::new();
        for (taken, step) in self.take_all_flows(instance_key, &element_id, scope) {
            events.extend(taken);
            followups.push(step);
        }
        (events, followups)
    }
}

/// Where an activating call activity's input-local variable scope hangs, as
/// known by the caller at spawn time (the activation may not be applied yet).
#[derive(Clone, Copy, Debug)]
pub(super) enum CallScope {
    /// Register the call activity's scope under this enclosing scope (unless
    /// state already has it registered).
    Under(Key),
    /// An event planned earlier in this batch already registers the scope
    /// (listener scope, multi-instance child under its body).
    PreRegistered,
}

impl Engine {
    /// Whether `instance_key` can own a call-activity child: `false` only when
    /// its definition is known, contains no call activity in `elements`, and
    /// has no ad-hoc catalog. Ad-hoc tools (call activities and their
    /// follow-ups included) are pruned from `elements` into `d.adhoc`, so any
    /// ad-hoc container is conservatively a possible owner (r4642693352) —
    /// fail closed.
    pub(super) fn may_own_call_activity_child(&self, instance_key: Key) -> bool {
        self.process_of_instance(instance_key).is_none_or(|d| {
            !d.adhoc.is_empty()
                || d.elements
                    .values()
                    .any(|e| matches!(e.kind, ElementKind::CallActivity { .. }))
        })
    }
}

/// Maximum depth of the call-activity parent-child chain before a spawning call
/// activity parks on an incident instead of recursing further. Guards against
/// self / mutually-recursive callees that never terminate.
///
/// Zeebe parity (#2301): Zeebe bounds the same chain with
/// `EngineConfiguration.DEFAULT_MAX_PROCESS_DEPTH = 1000` and raises a
/// `CALLED_ELEMENT_ERROR` incident on the call activity, as here. Each spawn
/// is a queued step (no Rust recursion), so the full depth is safe within one
/// command.
pub(super) const MAX_CALL_ACTIVITY_DEPTH: usize = 1000;
