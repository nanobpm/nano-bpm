//! Ad-hoc sub-processes: tool activation and completion, container completion and inner-flow handling.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::adhoc_completion::{
    cancel_keeps_end_listener, cancels_container_job, closes_after_listeners, completes_now,
    drained_step, event_host_drained, records_deferral, refusal_records_cancel, runs_end_listeners,
    tracks_completion, waits_for_tools, DrainedStep, HostFacts,
};
use super::resolve::{JobProps, ResolvedUserTask};
use super::{boundary, expression, Engine, EngineError, IoMappingFailure, Step};
use crate::event::Event;
use crate::model::{ElementKind, Value};
use crate::state::{self, Key};

impl Engine {
    /// Tear down one active ad-hoc tool child during a cancel-remaining-instances
    /// completion of its container, including the dedicated inner instance the
    /// tool hangs off. A plain (leaf) tool is cancelled via
    /// [`Self::cancel_mi_child_events`]; a NESTED ad-hoc container tool
    /// (agent-of-agents, #631) also owns its OWN active descendants (second-level
    /// tools/jobs), an agent job, and an `adhoc_instances` runtime entry — none of
    /// which `cancel_mi_child_events` knows about. Cancelling such a child with
    /// the leaf path alone would orphan the nested container's element
    /// instances/jobs and leave its ad-hoc state behind (no `AdHocCompleted`). So
    /// a nested container is torn down RECURSIVELY: its descendants are cancelled
    /// (each via this same routine), its own agent job / timers / subscriptions
    /// are disarmed, the container element instance is completed, and its ad-hoc
    /// runtime state is dropped via `AdHocCompleted { cancelled: true }`. Returns
    /// events (does not emit) so it composes inside a `process_step` result.
    pub(super) fn cancel_adhoc_active_child(
        &self,
        instance_key: Key,
        container_key: Key,
        child: Key,
        teardown_idx: Option<&boundary::TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let mut events = Vec::new();
        // Pre-#632 semantics (`adhoc_tool_boundaries` off) have no parked
        // boundary path to tear down.
        let parked_inner = if self.adhoc_tool_boundaries {
            self.adhoc_dead_member_inner(instance_key, container_key, child)
        } else {
            None
        };
        // Is this active child itself a nested ad-hoc container (#631)? If so it
        // has its own runtime scope + active descendants to tear down first.
        let nested = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&child))
            .map(|a| {
                (
                    a.element_id.clone(),
                    a.active.iter().copied().collect::<Vec<Key>>(),
                )
            });
        if let Some((nested_element_id, nested_active)) = nested {
            // Recursively cancel the nested container's own active tools (which
            // may themselves be nested containers), then disarm the nested
            // container's own agent job and any boundary state, complete its
            // element instance, and drop its ad-hoc runtime state.
            // TERMINATING first: the grandchildren's teardown nests inside the
            // container's TERMINATING/TERMINATED pair (#1535 depth-first order).
            let [terminating, terminated] =
                boundary::termination_events(instance_key, child, nested_element_id);
            events.push(terminating);
            for grandchild in &nested_active {
                events.extend(self.cancel_adhoc_active_child(
                    instance_key,
                    child,
                    *grandchild,
                    teardown_idx,
                ));
            }
            events.extend(self.cancel_adhoc_event_subprocesses(instance_key, child, teardown_idx));
            if let Some(job_key) = self.active_job_with(child, teardown_idx) {
                events.push(Event::JobCanceled {
                    job_key,
                    instance_key,
                    canceled_at: self.now,
                    deadline: None, // stamped centrally in `emit` (#1440)
                });
            }
            events.extend(self.cancel_all_timers_with(child, teardown_idx));
            events.extend(self.cancel_all_subscriptions_with(child, teardown_idx));
            events.extend(self.cancel_all_signal_subscriptions_with(child, teardown_idx));
            events.extend(self.cancel_all_conditional_subscriptions_with(child, teardown_idx));
            // Resolve any incident parked on the nested container ROOT itself
            // (a failed agent job's `JobNoRetries`, an ioMapping failure) before
            // completing it — same root-incident gap as `cancel_mi_child_events`:
            // `ElementCompleted` touches no incident state and
            // `ProcessInstanceCompleted` retains incidents, so an early MI
            // completion would otherwise leave a stale active incident on the
            // removed container that a later resolve could re-drive against a dead
            // token (#1170). The `JobCanceled` above makes the parked agent job
            // terminal first, so the reducer's `Failed`-only resurrection guard
            // keeps it cancelled. Yields nothing when the container has no
            // incident, so the behaviour is byte-identical in the common case.
            events.extend(self.resolve_incidents_with(instance_key, child, teardown_idx));
            // The nested container is CANCELLED with its MI body, not completed:
            // terminate its element instance (#1535) rather than report it as
            // completed (#1528 review — same class as `cancel_mi_child_events`).
            events.push(terminated);
            events.push(Event::AdHocCompleted {
                instance_key,
                container_key: child,
                cancelled: true,
            });
        } else if let Some(parked_inner) = parked_inner {
            // An interrupted tool whose interrupting boundary's completion is
            // parked on an incident (#632 review): the tool itself is already
            // terminated (its scope mapping gone), but the boundary that took
            // over its execution path still runs under the tool's
            // `#innerInstance`. Cancel that path — the boundary, its jobs,
            // subscriptions and incident — so the container's teardown leaves
            // nothing orphaned.
            for d in self.direct_scope_children(instance_key, parked_inner) {
                events.extend(self.cancel_scope_tree_events(instance_key, d, teardown_idx));
            }
        } else {
            // A leaf tool (service/user task) has no body scope, so
            // `cancel_mi_child_events` alone tears it down. An embedded-subProcess
            // tool (#872) additionally owns its own body scope: cancel every
            // active body descendant (open user tasks, jobs, armed timers,
            // subscriptions, nested scopes) before completing the subProcess
            // element instance itself, so cancelling the container leaves nothing
            // dangling. `scope_descendants` is empty for a leaf tool, so this is a
            // no-op there and the leaf behaviour is byte-identical.
            // The body descendants are torn down INSIDE the subProcess tool's
            // TERMINATING/TERMINATED pair (#1535 depth-first order).
            // Each nested scope level's teardown is itself nested inside its own
            // parent's pair (recursively), so a multi-level tool stays
            // depth-first (#1528 review).
            events.extend(self.cancel_scope_tree_events(instance_key, child, teardown_idx));
        }
        // A `callActivity` tool (issue #1159) is a leaf in the ad-hoc scope tree
        // but drives a distinct CHILD PROCESS INSTANCE hanging off this tool
        // element (`parentElementInstanceKey == child`). Cancelling the tool
        // (a completion condition or `cancelRemainingInstances`) leaves the parent
        // process instance alive, so the generic post-command `cascade_cancel_children`
        // sweep — which only reaps children of a *terminated* instance — never
        // reaps it. Terminate the linked child here so the callee and its jobs do
        // not outlive the ad-hoc token; emitting `ProcessInstanceTerminated` also
        // seeds `cascade_cancel_children` to reap any of the callee's own
        // grandchildren transitively.
        if let Some(call_child) = self.call_activity_child_with(child, teardown_idx) {
            events.extend(self.discard_instance_events_with(call_child, teardown_idx));
        }
        // Each tool child hangs off a dedicated inner instance; tear it down too
        // so the read-model element-instance tree does not leak an orphan. Only
        // when the inner instance is still active does its element id resolve —
        // if it is already gone there is nothing to tear down, and emitting a
        // completion with an empty element_id would corrupt downstream element
        // aggregates (mirrors the defensive skip in ModifyInstance termination).
        let inner = parked_inner.unwrap_or_else(|| self.scope_of(instance_key, child));
        // Gated on `adhoc_tool_boundaries`: a pre-#632 (version < 8) entry must
        // replay byte-identically to a previous-release replica, which never
        // swept the host's siblings (#632 review).
        if self.adhoc_tool_boundaries
            && parked_inner.is_none()
            && inner != 0
            && inner != container_key
        {
            // A LIVE member's `#innerInstance` may also hold siblings of the
            // tool — a fired non-interrupting boundary (and its handler path)
            // parked on an incident (#632 review). They are not in the tool's
            // own subtree, so cancel them too before the wrapper completes,
            // or they (and their incident) outlive the container.
            for d in self.direct_scope_children(instance_key, inner) {
                if d != child {
                    events.extend(self.cancel_scope_tree_events(instance_key, d, teardown_idx));
                }
            }
        }
        if inner != 0 && inner != container_key {
            if let Some(inner_element_id) = self.element_id_of_instance(instance_key, inner) {
                events.push(Event::ElementCompleting {
                    instance_key,
                    element_instance_key: inner,
                    element_id: inner_element_id.clone(),
                });
                events.push(Event::ElementCompleted {
                    instance_key,
                    element_instance_key: inner,
                    element_id: inner_element_id,
                    ended_at: 0,
                });
            }
        }
        events
    }

    /// The `#innerInstance` of a DEAD member of `container_key`'s active set: a
    /// tool terminated by an interrupting boundary whose path completion is
    /// still pending (#632). The tool's own scope mapping is gone, so resolve
    /// its inner instance by key order: a tool child is minted immediately
    /// before its own inner instance, so the smallest active inner instance of
    /// the container keyed above `child` is the one it ran in. `None` for a
    /// live member (whose scope mapping resolves normally).
    fn adhoc_dead_member_inner(
        &self,
        instance_key: Key,
        container_key: Key,
        child: Key,
    ) -> Option<Key> {
        let instance = self.state.instances.get(&instance_key)?;
        if instance.active.contains_key(&child) {
            return None;
        }
        instance
            .scopes
            .iter()
            .filter(|(k, parent)| {
                **parent == container_key
                    && **k > child
                    && instance
                        .active
                        .get(k)
                        .is_some_and(|id| id.ends_with(super::ADHOC_INNER_INSTANCE_ID_POSTFIX))
            })
            .map(|(k, _)| *k)
            .min()
    }

    /// The member of `container_key`'s active set that runs, or ran, in the
    /// `#innerInstance` `inner_key`. A tool child is minted immediately before
    /// its own inner instance, so only the newest member older than it can be.
    pub(super) fn adhoc_member_of_inner(
        &self,
        instance_key: Key,
        container_key: Key,
        inner_key: Key,
    ) -> Option<Key> {
        let instance = self.state.instances.get(&instance_key)?;
        let adhoc = instance.adhoc_instances.get(&container_key)?;
        let member = *adhoc.active.range(..inner_key).next_back()?;
        let inner = if instance.active.contains_key(&member) {
            Some(self.scope_of(instance_key, member))
        } else {
            self.adhoc_dead_member_inner(instance_key, container_key, member)
        };
        (inner == Some(inner_key)).then_some(member)
    }

    /// The element instances whose flow scope is directly `scope`.
    fn direct_scope_children(&self, instance_key: Key, scope: Key) -> Vec<Key> {
        self.state
            .instances
            .get(&instance_key)
            .map(|i| {
                self.count_entries_examined(i.scopes.len());
                i.scopes
                    .iter()
                    .filter(|(_, p)| **p == scope)
                    .map(|(k, _)| *k)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The event sub-processes running directly in the ad-hoc container
    /// `container_key` (#4717). They are children of the container itself, not
    /// tools: they never enter its `active` set, but keep it open like one.
    pub(super) fn adhoc_live_event_subprocesses(
        &self,
        instance_key: Key,
        container_key: Key,
    ) -> Vec<Key> {
        if !self.adhoc_hosts_event_subprocess(instance_key, container_key) {
            return Vec::new();
        }
        self.direct_scope_children(instance_key, container_key)
            .into_iter()
            .filter(|k| {
                self.element_id_of_instance(instance_key, *k)
                    .and_then(|id| self.element_kind(instance_key, &id))
                    .is_some_and(|kind| matches!(kind, ElementKind::EventSubProcess { .. }))
            })
            .collect()
    }

    /// Whether the definition of the live container `container_key` contains an
    /// event sub-process directly (#4717).
    pub(super) fn adhoc_hosts_event_subprocess(
        &self,
        instance_key: Key,
        container_key: Key,
    ) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .zip(self.process_of_instance(instance_key))
            .is_some_and(|(a, p)| p.hosts_event_subprocess(&a.element_id))
    }

    /// Whether an interrupting event sub-process fired in the container: it
    /// accepts no more tools then, until it closes (Zeebe: an interrupted flow
    /// scope activates no children).
    pub(super) fn adhoc_is_interrupted(&self, instance_key: Key, container_key: Key) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .is_some_and(|a| a.interrupted)
    }

    /// Cancels the event sub-processes running in the container with everything
    /// inside them: the full scope teardown, so no descendant keeps a
    /// subscription, a multi-instance / ad-hoc record or compensation state.
    fn cancel_adhoc_event_subprocesses(
        &self,
        instance_key: Key,
        container_key: Key,
        teardown_idx: Option<&boundary::TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let running = self.adhoc_live_event_subprocesses(instance_key, container_key);
        if running.is_empty() {
            return Vec::new();
        }
        let built = teardown_idx
            .is_none()
            .then(|| self.teardown_index(instance_key));
        let index = teardown_idx.or(built.as_ref());
        let mut events = Vec::new();
        for esp in running {
            let mut members = self.scope_descendants(instance_key, esp);
            members.push(esp);
            members.sort_unstable();
            events.extend(self.element_teardown_events(instance_key, &members, index));
            self.push_scoped_compensation_cleared(&mut events, instance_key, esp, &members);
        }
        events
    }

    /// The ad-hoc containers of `instance_key` hosting an event sub-process
    /// that the current sweep window may have drained (#4717). The drain sweep,
    /// which runs once every armed trigger had its chance to fire, completes
    /// those that are [`Self::adhoc_event_host_drained`]: such a container never
    /// completes from a queued step (see [`Self::complete_adhoc_container`]).
    ///
    /// Like the sub-process sweep (#3075) this visits only what the window
    /// touched.
    pub(super) fn adhoc_event_host_candidates(&self, instance_key: Key) -> Vec<Key> {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return Vec::new();
        };
        let targeted = self.drain_watch.bounded() && self.drain_watch.tracks(instance_key);
        let mut containers: Vec<Key> = if targeted {
            self.drain_watch.candidates_of(instance_key)
        } else {
            instance.adhoc_instances.keys().copied().collect()
        };
        self.count_entries_examined(containers.len());
        containers.retain(|&c| self.adhoc_hosts_event_subprocess(instance_key, c));
        containers
    }

    /// Whether the live container `container_key`, which hosts an event
    /// sub-process, has nothing left to do (#4717): gathers the facts for
    /// [`event_host_drained`], which decides.
    pub(super) fn adhoc_event_host_drained(
        &mut self,
        instance_key: Key,
        container_key: Key,
    ) -> bool {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return false;
        };
        let Some(adhoc) = instance.adhoc_instances.get(&container_key) else {
            return false;
        };
        let mut facts = HostFacts {
            fulfilled: adhoc.completion_condition_fulfilled,
            live_child: self
                .drain_watch
                .children_of(instance_key, &instance.scopes)
                .has_child(container_key),
            ..HostFacts::default()
        };
        for job in self.state.jobs_on(container_key) {
            if job.state.is_live() {
                match job.kind {
                    state::JobKind::BpmnElement => facts.live_agent_job = true,
                    _ => facts.live_listener_job = true,
                }
            }
        }
        // The other facts cost scans and can only hold the container open too.
        if !event_host_drained(facts) {
            return false;
        }
        facts.incident = self.adhoc_container_blocked_by_incident(instance_key, container_key);
        facts.outstanding = self.adhoc_waits_for_tools(instance_key, container_key);
        facts.halted = self.in_deferred_boundary_scope(instance_key, container_key)
            || self.scope_teardown_halts(instance_key, container_key);
        event_host_drained(facts)
    }

    /// What an interrupting event sub-process ends in its ad-hoc container
    /// besides the container's children (#4717): the container's own job (its
    /// agent), its incidents, its tools' places in the `active` set and the
    /// compensation of the paths it cuts short. The container then holds only
    /// the event sub-process and completes with it. Empty for any other scope.
    pub(super) fn adhoc_interruption_events(
        &self,
        instance_key: Key,
        container_key: Key,
    ) -> Vec<Event> {
        let Some(adhoc) = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        else {
            return Vec::new();
        };
        let mut events = vec![Event::AdHocInterrupted {
            instance_key,
            container_key,
        }];
        // Jobs first: resolving an incident would resurrect a failed one.
        events.extend(
            self.state
                .jobs_on(container_key)
                .filter(|j| j.state.is_live())
                .map(|j| Event::JobCanceled {
                    job_key: j.key,
                    instance_key,
                    canceled_at: self.now,
                    deadline: None, // stamped centrally in `emit` (#1440)
                }),
        );
        events.extend(self.resolve_incidents_on(instance_key, container_key));
        events.extend(self.adhoc_live_path_compensation_cleared(instance_key, container_key));
        events.extend(
            adhoc
                .active
                .iter()
                .map(|&child_key| Event::AdHocToolCompleted {
                    instance_key,
                    container_key,
                    child_key,
                    output: None,
                }),
        );
        events
    }

    /// The ad-hoc catalog entry for `element_id` in `instance_key`'s definition,
    /// if that element is an ad-hoc sub-process container. Cloned so callers can
    /// hold it across the `&mut self` event emission that follows. This is the
    /// marker that gates all ad-hoc runtime behaviour (ADR 0023 seam 2), so the
    /// container needs no bespoke `ElementKind` variant.
    pub(super) fn adhoc_def_of(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> Option<crate::model::AdHocSubProcessDef> {
        self.adhoc_def_ref(instance_key, element_id).cloned()
    }

    /// Borrowing form of [`Self::adhoc_def_of`]: the single lookup both derive
    /// from. Use it for read-only probes (a membership test, one tool field) so
    /// hot paths never deep-clone the whole catalog (`tools` + `inner_flows`).
    pub(super) fn adhoc_def_ref(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> Option<&crate::model::AdHocSubProcessDef> {
        self.process_of_instance(instance_key)?
            .adhoc
            .iter()
            .find(|d| d.container_id == element_id)
    }

    /// Teardown events for a tool's dedicated inner-instance wrapper (gap #9).
    /// Emits `ElementCompleting` + `ElementCompleted` for the wrapper ONLY when its
    /// element id still resolves. An inner instance that has already left `active`
    /// (but lingers via `scopes`) would otherwise complete with an empty
    /// `element_id`, which corrupts downstream element aggregates — the same
    /// failure mode guarded in `cancel_adhoc_active_child` and ModifyInstance
    /// termination (regression `nested_adhoc_cancel_child_skips_already_completed_inner_instance`).
    /// Returns an empty vec when the id is unresolvable — there is nothing to tear
    /// down. Single source of truth for both the leaf and mid-chain tool paths.
    pub(super) fn adhoc_inner_instance_teardown(
        &self,
        instance_key: Key,
        inner_key: Key,
    ) -> Vec<Event> {
        match self.element_id_of_instance(instance_key, inner_key) {
            Some(inner_element_id) => vec![
                Event::ElementCompleting {
                    instance_key,
                    element_instance_key: inner_key,
                    element_id: inner_element_id.clone(),
                },
                Event::ElementCompleted {
                    instance_key,
                    element_instance_key: inner_key,
                    element_id: inner_element_id,
                    ended_at: 0,
                },
            ],
            None => Vec::new(),
        }
    }

    /// The follow-up sibling elements a just-completed ad-hoc tool chains into
    /// (issue #1154): the target of each of its outgoing `inner_flows` whose
    /// guard condition is absent or evaluates true in the tool's completed
    /// scope. Camunda drives these "structured sequence" flows out-of-band — the
    /// inner elements are pruned from the executable graph — so the container's
    /// catalog is the source of truth, not the flat flow graph. Returns the
    /// targets in document order, each with the taken flow's BPMN id (#3241);
    /// an empty result means the tool is a leaf of its execution path (the
    /// container's agent job re-emits once the path drains).
    pub(super) fn adhoc_inner_flow_targets(
        &self,
        instance_key: Key,
        container_element_id: &str,
        tool_element_id: &str,
        child_eik: Key,
    ) -> Vec<(String, Option<String>)> {
        // Borrow the container's catalog by reference (no clone of the def or its
        // tool catalog) and stream-filter its `inner_flows` — this runs on every
        // tool completion, so it stays off the hot path's allocator.
        let Some(def) = self.process_of_instance(instance_key).and_then(|p| {
            p.adhoc
                .iter()
                .find(|d| d.container_id == container_element_id)
        }) else {
            return Vec::new();
        };
        // Conditions are evaluated against the source tool's completed scope
        // (`variables_for_element`), deliberately *not* the instance-level
        // variables an exclusive-gateway guard routes on: a structured-sequence
        // flow is guarded by what the emitting tool produced. A condition that
        // fails to evaluate (or is non-boolean) is treated as not taken,
        // mirroring the conservative "don't route on a broken guard" stance.
        //
        // Each condition reads only the variables it names (#3562): building
        // the full view would deep-copy the container's growing
        // `outputCollection` on every tool completion, even with no flow.
        let taken = |cond: &Option<crate::model::Condition>| match cond {
            None => true,
            Some(cond) => {
                let names = crate::feel::referenced_variables(&cond.expression);
                let vars = self.variables_for_element_named(instance_key, child_eik, &names);
                matches!(cond.eval(&vars), Ok(true))
            }
        };
        if !self.adhoc_tool_boundaries
            || def.inner_flows.iter().any(|fl| fl.from == tool_element_id)
        {
            return def
                .inner_flows
                .iter()
                .filter(|fl| fl.from == tool_element_id && taken(&fl.condition))
                .map(|fl| (fl.to.clone(), fl.id.clone()))
                .collect();
        }
        // Legacy representation (#632 review): a definition deployed before
        // tool boundaries were captured as inner flows keeps a boundary's flows
        // into a retained (subProcess) tool in the executable graph instead —
        // and snapshot restore / deployment replay preserve that shape. Fall
        // back to those flows (targets restricted to this container's tools,
        // document order) so the handler is never silently skipped.
        let Some(source) = self
            .process_of_instance(instance_key)
            .and_then(|p| p.element(tool_element_id))
        else {
            return Vec::new();
        };
        source
            .outgoing
            .iter()
            .filter(|f| def.tools.iter().any(|t| t.element_id == f.to) && taken(&f.condition))
            .map(|f| (f.to.clone(), f.id.clone()))
            .collect()
    }

    /// The advertised tool catalog an ad-hoc container writes to its local
    /// `adHocSubProcessElements` variable on activation (Camunda
    /// `AdHocSubProcessProcessor.onActivate`): one `{ elementId, elementName }`
    /// map per activatable tool in document order, excluding known
    /// non-activatable inner nodes (`AdHocToolKind::Other`, e.g. gateways) so the
    /// agent never sees an entry it cannot activate. Shared by the token-flow
    /// container activation (`run_activation_body`) and the nested-container tool
    /// activation (`activate_adhoc_tool`, #631) so both stand up an identical
    /// catalog.
    pub(crate) fn advertised_adhoc_catalog(def: &crate::model::AdHocSubProcessDef) -> Vec<Value> {
        def.tools
            .iter()
            .filter(|t| !matches!(t.kind, crate::model::AdHocToolKind::Other))
            .map(|t| {
                Value::Map(
                    [
                        ("elementId".to_string(), Value::Str(t.element_id.clone())),
                        ("elementName".to_string(), Value::Str(t.name.clone())),
                    ]
                    .into_iter()
                    .collect(),
                )
            })
            .collect()
    }

    /// Validate that every activate-element instruction names one of the
    /// container's tools (Zeebe NOT_FOUND parity — see
    /// `AdHocSubProcessInstructionActivateProcessor` /
    /// `JobCompleteProcessor.checkAdHocSubprocessActivationTargetsAreValid`).
    /// Shared by the agent-job completion path (#614 gap 4) and the external
    /// activate-activities command (#614 gap 3) so an unknown id is rejected
    /// identically on both seams — otherwise the loop would mint a phantom child
    /// that immediately completes. Atomic: the first unknown id fails the whole
    /// batch, before any activation applies.
    pub(super) fn validate_adhoc_activation_targets(
        def: &crate::model::AdHocSubProcessDef,
        instance_key: Key,
        activate_elements: &[crate::model::AdHocActivateElement],
    ) -> Result<(), EngineError> {
        for instr in activate_elements {
            if !def.tools.iter().any(|t| t.element_id == instr.element_id) {
                return Err(EngineError::AdHocUnknownElement {
                    instance_key,
                    element_id: instr.element_id.clone(),
                });
            }
        }
        Ok(())
    }

    /// Enqueue the steps for one ad-hoc activation "turn" — shared by the
    /// agent-job completion path (#614 gap 4) and the external
    /// activate-activities command (#614 gap 3). Targets must already be
    /// validated (see [`Self::validate_adhoc_activation_targets`]). With
    /// `cancel_remaining`, cancels any in-flight tools and completes the
    /// container; otherwise activates each requested tool, and — when neither a
    /// tool is already active nor one is requested this turn — completes the
    /// container (nothing more to run).
    pub(super) fn enqueue_adhoc_turn(
        &self,
        queue: &mut VecDeque<Step>,
        instance_key: Key,
        container_key: Key,
        activate_elements: Vec<crate::model::AdHocActivateElement>,
        cancel_remaining: bool,
    ) {
        if cancel_remaining {
            if self.adhoc_only_end_listeners_left(instance_key, container_key) {
                return;
            }
            queue.push_back(Step::CompleteAdHoc {
                instance_key,
                container_key,
                cancel: true,
            });
            return;
        }
        let already_active = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .map(|a| a.active.len())
            .unwrap_or(0);
        let requested = activate_elements.len();
        for instr in activate_elements {
            queue.push_back(Step::ActivateAdHocTool {
                instance_key,
                container_key,
                element_id: instr.element_id,
                variables: instr.variables,
                path_root: None,
            });
        }
        // With no tool active and none requested, the agent has nothing more to
        // run this turn (it signals completion, or simply returns no
        // activations) — complete the container. Otherwise the container parks
        // until its tools drain, then its agent job is re-emitted for the next
        // turn.
        if already_active + requested == 0 {
            queue.push_back(Step::CompleteAdHoc {
                instance_key,
                container_key,
                cancel: false,
            });
        }
    }

    /// Whether a cancel request finds nothing to cancel because the container is
    /// completing already (#4853): an `end` listener's job is open and no tool,
    /// event sub-process or incident is left. The listener then keeps running
    /// (Zeebe rejects the request on a completing container). With anything
    /// left, the request cancels it and the `end` listeners start again.
    fn adhoc_only_end_listeners_left(&self, instance_key: Key, container_key: Key) -> bool {
        let Some(adhoc) = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        else {
            return false;
        };
        cancel_keeps_end_listener(
            self.adhoc_cancelled_end_listeners_active(instance_key, container_key),
            self.adhoc_end_listener_open(container_key),
            !adhoc.active.is_empty(),
            !self
                .adhoc_live_event_subprocesses(instance_key, container_key)
                .is_empty(),
            self.adhoc_container_blocked_by_incident(instance_key, container_key),
        )
    }

    /// Whether a container that cancels its remaining instances runs its `end`
    /// listeners (#4853): by this host's choice
    /// ([`Self::set_adhoc_cancelled_end_listeners`]) or once the partition
    /// activated [`ADHOC_CANCELLED_END_LISTENERS_CAPABILITY`]. Always for a
    /// nested one: no release without the rule runs such a definition (#4862).
    fn adhoc_cancelled_end_listeners_active(&self, instance_key: Key, container_key: Key) -> bool {
        self.adhoc_cancelled_end_listeners
            || self.adhoc_uses_nested_end_listeners(instance_key, container_key)
            || self
                .state
                .activated_capabilities
                .contains(ADHOC_CANCELLED_END_LISTENERS_CAPABILITY)
    }

    /// Whether the live container is nested in another one and declares `end`
    /// listeners (#4862).
    pub(super) fn adhoc_has_nested_end_listeners(
        &self,
        instance_key: Key,
        container_key: Key,
    ) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .and_then(|a| self.adhoc_def_ref(instance_key, &a.element_id))
            .is_some_and(|d| !d.end_listeners.is_empty())
    }

    /// Whether the live container is nested in another one and has `end`
    /// listeners (#4862): it declares them, or opened one before a migration
    /// dropped them. No release without the rules for these runs either.
    fn adhoc_uses_nested_end_listeners(&self, instance_key: Key, container_key: Key) -> bool {
        self.adhoc_has_nested_end_listeners(instance_key, container_key)
            || (self.end_listener_job_created(container_key)
                && self
                    .adhoc_tool_container_of(instance_key, container_key)
                    .is_some())
    }

    /// Whether the nested container applied its output mappings, opened its
    /// `end` listeners and got no tool since (#4862). A fact of the instance:
    /// a migration may have changed what the definition declares.
    fn adhoc_outputs_applied(&self, instance_key: Key, container_key: Key) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .is_some_and(|a| a.outputs_applied)
    }

    /// Whether the nested container's `end` listeners are done, and it got no
    /// tool since (#4862): the newest job is a completed listener, and no next
    /// one waits on an incident. Never read from the definition, which a
    /// migration may have changed.
    pub(super) fn adhoc_end_listeners_finished(
        &self,
        instance_key: Key,
        container_key: Key,
    ) -> bool {
        self.adhoc_outputs_applied(instance_key, container_key)
            && self.state.jobs_on(container_key).last().is_some_and(|j| {
                j.state == state::JobState::Completed
                    && matches!(
                        j.kind,
                        state::JobKind::ExecutionListener {
                            event_type: crate::model::ListenerEventType::End,
                            ..
                        }
                    )
            })
            && !self.end_listener_parked(instance_key, container_key)
    }

    /// The incident left by the parent when it refused the container's result
    /// after its `end` listeners ran (#4862). While it is active they need not
    /// run again; a tool activated since resolves it
    /// ([`Self::adhoc_refusal_superseded`]).
    fn adhoc_refused_result(&self, instance_key: Key, container_key: Key) -> Option<Key> {
        self.adhoc_end_listeners_finished(instance_key, container_key)
            .then(|| {
                self.state.live_incidents_of(instance_key).find(|inc| {
                    inc.element_instance_key == container_key
                        && matches!(
                            inc.redrive,
                            None | Some(state::IoMappingRedrive::Completion)
                        )
                })
            })?
            .map(|inc| inc.key)
    }

    /// A tool activated in a container whose result the parent refused is new
    /// work (#4862): the refusal no longer stands, so its incident is resolved,
    /// and the container, still due to complete, runs its `end` listeners again
    /// once the tool is done.
    fn adhoc_refusal_superseded(&self, instance_key: Key, container_key: Key) -> Vec<Event> {
        let Some(incident_key) = self.adhoc_refused_result(instance_key, container_key) else {
            return Vec::new();
        };
        let mut events = vec![Event::IncidentResolved {
            incident_key,
            instance_key,
            job_key: None,
            resolved_at: self.now,
            operation_reference: None,
        }];
        events.extend(self.adhoc_completion_deferred(instance_key, container_key));
        events
    }

    /// The output projection of a nested container that applied its mappings
    /// before its `end` listeners ran (#4862), read back from its variable view:
    /// its hand-over to the parent must neither evaluate nor write them again.
    /// `None` for any other tool, or without output mappings.
    fn adhoc_applied_outputs(
        &self,
        instance_key: Key,
        child_key: Key,
        (container_element_id, tool_element_id): (&str, &str),
    ) -> Option<BTreeMap<String, Value>> {
        if !self.adhoc_outputs_applied(instance_key, child_key) {
            return None;
        }
        let roots: BTreeSet<String> = self
            .adhoc_tool_io(instance_key, container_element_id, tool_element_id)
            .outputs
            .iter()
            .filter_map(|m| {
                crate::engine::resolve::io_target_segments(&m.target)
                    .first()
                    .map(|root| (*root).to_string())
            })
            .collect();
        if roots.is_empty() {
            return None;
        }
        let view = self.variables_for_element(instance_key, child_key);
        Some(
            roots
                .into_iter()
                .filter_map(|root| view.get(&root).cloned().map(|v| (root, v)))
                .collect(),
        )
    }

    /// Mirrors mapped outputs onto the container's own variables of the same
    /// name, which would otherwise shadow them for its `end` listeners.
    pub(super) fn adhoc_shadowed_outputs(
        &self,
        instance_key: Key,
        container_key: Key,
        outputs: &BTreeMap<String, Value>,
    ) -> Option<Event> {
        let local = self
            .state
            .instances
            .get(&instance_key)?
            .scope_variables
            .get(&container_key)?;
        let variables: BTreeMap<String, Value> = outputs
            .iter()
            .filter(|(k, _)| local.contains_key(*k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        (!variables.is_empty()).then_some(Event::ScopedVariablesUpdated {
            instance_key,
            scope_key: container_key,
            variables,
        })
    }

    /// Whether a job of one of the container's `end` listeners is live.
    fn adhoc_end_listener_open(&self, container_key: Key) -> bool {
        self.state.jobs_on(container_key).any(|j| {
            j.state.is_live()
                && matches!(
                    j.kind,
                    state::JobKind::ExecutionListener {
                        event_type: crate::model::ListenerEventType::End,
                        ..
                    }
                )
        })
    }

    /// The `zeebe:ioMapping` of one tool inside an ad-hoc container, read from the
    /// container's catalog (the tool element is pruned from the executable graph,
    /// so `io_inputs`/`io_outputs` — which look it up by element id — return
    /// nothing for it). Empty when the tool declares no mappings (ADR 0023 seam 4).
    pub(super) fn adhoc_tool_io(
        &self,
        instance_key: Key,
        container_element_id: &str,
        tool_element_id: &str,
    ) -> crate::model::IoMapping {
        // Borrow the container def rather than `adhoc_def_of`, which `.cloned()`s
        // the whole `AdHocSubProcessDef` (all `tools` + `inner_flows`). This runs
        // on every tool activation AND completion (including mid-chain), so clone
        // only the matched tool's `io`, never the entire catalog.
        self.adhoc_def_ref(instance_key, container_element_id)
            .and_then(|def| def.tools.iter().find(|t| t.element_id == tool_element_id))
            .map(|t| t.io.clone())
            .unwrap_or_default()
    }

    /// The path-seed names an ad-hoc tool child's own scope captures from a
    /// completion write (#2906): the seed of its `#innerInstance` (agent /
    /// hand-off variables). `None` when `element_instance_key` is not a live
    /// tool child, or below the `adhoc-script-tools-v1` gate (the previous
    /// release routed every name from the flow scope).
    ///
    /// A tool activated under an unmarked entry has NO recorded seed, even
    /// when it completes after the gate opens (#2979): it yields the empty
    /// set, so nothing is captured into the tool's scope and every name
    /// propagates exactly as the previous release, matching the seedless
    /// hand-off of [`Self::adhoc_handoff_path_locals`]. Never derive captured
    /// names from anything but the recorded seed, or that in-flight path loses
    /// its result (pinned by
    /// `adhoc_unmarked_activation_marked_completion_keeps_legacy_routing`).
    pub(crate) fn adhoc_tool_seeded_names(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Option<BTreeSet<String>> {
        if !self.adhoc_script_tools {
            return None;
        }
        let (container_key, inner_key) =
            self.adhoc_tool_container_of(instance_key, element_instance_key)?;
        Some(
            self.state
                .instances
                .get(&instance_key)
                .and_then(|i| i.adhoc_instances.get(&container_key))
                .and_then(|a| a.path_seeds.get(&inner_key))
                .map(|seed| seed.keys().cloned().collect())
                .unwrap_or_default(),
        )
    }

    /// Persists a completing host tool's updates to its seeded path values
    /// onto the `#innerInstance` seed BEFORE the host's scope is torn down,
    /// when a parked non-interrupting boundary of the host still runs in that
    /// inner instance (#2980). The values are exactly what a hand-off would
    /// carry ([`Self::adhoc_handoff_path_locals`]), so the resumed boundary
    /// seeds its handler with them instead of the stale original. Routed as a
    /// `ScopedVariablesUpdated` on the inner key, which state application
    /// folds into `path_seeds` (#2911). `None` when nothing changed.
    fn adhoc_persist_host_seed(
        &self,
        instance_key: Key,
        container_key: Key,
        inner_key: Key,
        tool: (&str, &str, Key),
        outputs: Option<&BTreeMap<String, Value>>,
    ) -> Option<Event> {
        let seed = self
            .state
            .instances
            .get(&instance_key)?
            .adhoc_instances
            .get(&container_key)?
            .path_seeds
            .get(&inner_key)?;
        let carried = self.adhoc_handoff_path_locals(
            instance_key,
            container_key,
            inner_key,
            Some(tool),
            outputs,
        );
        let variables: BTreeMap<String, Value> = carried
            .into_iter()
            .filter(|(k, v)| seed.get(k) != Some(v))
            .collect();
        (!variables.is_empty()).then_some(Event::ScopedVariablesUpdated {
            instance_key,
            scope_key: inner_key,
            variables,
        })
    }

    /// Splits off the completion writes of a tool WITHOUT output mappings that
    /// its `#innerInstance` seed captures (#2906, operator review of #2911):
    /// Zeebe merges them with `mergeDocumentWithPropagationOfUnmodifiedVariable`
    /// (camunda/camunda#55491), so a seeded name that an input mapping holds
    /// with an EQUAL value is not consumed by the task scope — it propagates on
    /// to the inner instance and updates a differing seed there. The tool scope
    /// flattens task-local inputs over the seed, so this is decided against the
    /// recorded path seed ([`super::equal_write::seeded_result_scope`]). The
    /// returned names are removed from `variables`; every other name keeps its
    /// existing route. Empty below the `adhoc-script-tools-v1` gate.
    pub(crate) fn adhoc_inner_seed_captures(
        &self,
        instance_key: Key,
        (container_key, inner_key): (Key, Key),
        tool: (&str, &str),
        tool_view: &BTreeMap<String, Value>,
        pending_seed: Option<&BTreeMap<String, Value>>,
        variables: &mut BTreeMap<String, Value>,
    ) -> BTreeMap<String, Value> {
        let mut captured = BTreeMap::new();
        if !self.adhoc_script_tools {
            return captured;
        }
        // An inline script tool completes in its activation batch, before the
        // `AdHocToolActivated` that records its seed applies.
        let Some(seed) = pending_seed.or_else(|| {
            self.state
                .instances
                .get(&instance_key)
                .and_then(|i| i.adhoc_instances.get(&container_key))
                .and_then(|a| a.path_seeds.get(&inner_key))
        }) else {
            return captured;
        };
        let io = self.adhoc_tool_io(instance_key, tool.0, tool.1);
        if !io.outputs.is_empty() {
            return captured;
        }
        let suppress = self.may_suppress_equal_writes(instance_key);
        for input in &io.inputs {
            let Some(root) = crate::engine::resolve::io_target_segments(&input.target)
                .first()
                .map(|r| r.to_string())
            else {
                continue;
            };
            let (Some(value), Some(seeded)) = (variables.get(&root), seed.get(&root)) else {
                continue;
            };
            let task_equal = tool_view.get(&root) == Some(value);
            if super::equal_write::seeded_result_scope(true, task_equal, seeded == value, suppress)
                == super::equal_write::SeededResultScope::Inner
            {
                if let Some(value) = variables.remove(&root) {
                    captured.insert(root, value);
                }
            }
        }
        captured
    }

    /// The path variables a mid-chain hand-off carries from a completing tool
    /// into its follow-up(s) (#2906). Zeebe holds the activate-element seed on
    /// the tool's `#innerInstance`, which the follow-up shares; the tool's own
    /// input-mapped locals and raw results die with the task. So the hand-off
    /// carries exactly the seeded names (never task-local inputs, unmapped
    /// results or non-seeded fields), each with the value the completion left
    /// on the inner instance:
    /// - with output mappings (`outputs` is `Some`), a seeded name the output
    ///   projection targets takes the projected value; every other seed keeps
    ///   its original value (the raw job/script result stayed task-local);
    /// - without output mappings, a seeded name that is NOT an input-mapping
    ///   root takes the tool scope's current value (the result propagated into
    ///   the nearest scope defining it); an input-mapped root keeps the seed
    ///   (the result landed on the task-local input and died with it).
    ///
    /// Empty below the `adhoc-script-tools-v1` gate, exactly as the previous
    /// release hands off. The single implementation for both hand-off sites
    /// (tool completion and inner boundary), so they cannot drift.
    pub(super) fn adhoc_handoff_path_locals(
        &self,
        instance_key: Key,
        container_key: Key,
        inner_key: Key,
        tool: Option<(&str, &str, Key)>,
        outputs: Option<&BTreeMap<String, Value>>,
    ) -> BTreeMap<String, Value> {
        if !self.adhoc_script_tools {
            return BTreeMap::new();
        }
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return BTreeMap::new();
        };
        let mut carried = instance
            .adhoc_instances
            .get(&container_key)
            .and_then(|a| a.path_seeds.get(&inner_key))
            .cloned()
            .unwrap_or_default();
        let Some((container_element_id, tool_element_id, tool_eik)) = tool else {
            return carried;
        };
        let io = self.adhoc_tool_io(instance_key, container_element_id, tool_element_id);
        // A compensation throw produces nothing: the path carries on with what
        // its handlers left on the inner instance (#633).
        if outputs.is_none()
            && self
                .adhoc_def_ref(instance_key, container_element_id)
                .and_then(|d| d.tools.iter().find(|t| t.element_id == tool_element_id))
                .is_some_and(|t| {
                    matches!(
                        t.kind,
                        crate::model::AdHocToolKind::CompensationThrow { .. }
                    )
                })
        {
            return carried;
        }
        if let Some(outputs) = outputs {
            Self::overlay_mapped_output_paths(&mut carried, &io.outputs, outputs);
            return carried;
        }
        let input_roots: BTreeSet<String> = io
            .inputs
            .iter()
            .map(|i| {
                crate::engine::resolve::io_target_segments(&i.target)
                    .first()
                    .copied()
                    .unwrap_or_default()
                    .to_string()
            })
            .collect();
        let scope = instance.scope_variables.get(&tool_eik);
        for (name, value) in carried.iter_mut() {
            if input_roots.contains(name) {
                continue;
            }
            if let Some(current) = scope.and_then(|m| m.get(name)) {
                *value = current.clone();
            }
        }
        carried
    }

    /// Applies ONLY the explicitly mapped output target paths of `outputs`
    /// (a tool's single-pass output projection) onto the roots already in
    /// `carried` (#2906). A dotted target (`toolCall.result`) projects a whole
    /// root object composed from the tool-local view, whose unmapped siblings
    /// (e.g. an input-mapped `toolCall.a`) are task-local and must die with the
    /// task, so only the mapped path is written. Roots absent from `carried`
    /// are left alone. The single implementation shared by the mid-chain
    /// hand-off and the leaf `outputElement` view, so they cannot disagree.
    fn overlay_mapped_output_paths(
        carried: &mut BTreeMap<String, Value>,
        mappings: &[crate::model::Mapping],
        outputs: &BTreeMap<String, Value>,
    ) {
        for mapping in mappings {
            let segments = crate::engine::resolve::io_target_segments(&mapping.target);
            let Some((root, rest)) = segments.split_first() else {
                continue;
            };
            let Some(seeded) = carried.get_mut(*root) else {
                continue;
            };
            let Some(projected) = outputs
                .get(*root)
                .and_then(|v| crate::engine::resolve::value_at_io_path(v, rest))
            else {
                continue;
            };
            Self::set_io_path(seeded, rest, projected.clone());
        }
    }

    /// Evaluates an ad-hoc tool's own `zeebe:ioMapping` INPUT mappings (sourced
    /// from the container catalog — the tool element is pruned from the flat
    /// graph) against `view`, the activating variable view. Returns the projected
    /// input updates (empty when the tool declares no inputs), or the evaluation
    /// failure so the caller can park the correct incident. Single source of truth
    /// for the tool-input projection shared by the tool's first activation
    /// (`activate_adhoc_tool`) and a call-activity tool's spawn retry
    /// (`respawn_adhoc_call_activity_tool`, issue #1159), so the two cannot drift.
    pub(super) fn adhoc_tool_input_updates(
        &self,
        instance_key: Key,
        container_element_id: &str,
        tool_element_id: &str,
        view: &BTreeMap<String, Value>,
    ) -> Result<BTreeMap<String, Value>, IoMappingFailure> {
        let inputs = self
            .adhoc_tool_io(instance_key, container_element_id, tool_element_id)
            .inputs;
        if inputs.is_empty() {
            Ok(BTreeMap::new())
        } else {
            self.eval_io_mappings_in(view, &inputs)
        }
    }

    /// Evaluates a declarative ad-hoc container's `activeElementsCollection` FEEL
    /// expression to the ordered inner element ids to activate (Camunda BPMN_TASK
    /// variant; `AdHocSubProcessProcessor.readActivateElementsCollection`
    /// evaluates it as an array of strings). Only ids that exist in the
    /// container's tool catalog are kept: nano prunes inner tools from the
    /// executable graph, so an id absent from the catalog is not an activatable
    /// element — activating it would mint a phantom child. A non-list result, a
    /// non-string entry, or an unknown id is dropped here (v1.1 does not yet raise
    /// the Camunda `EXTRACT_VALUE_ERROR`/`NOT_FOUND` incident — tracked as the
    /// validation/rejection gaps).
    pub(super) fn eval_adhoc_active_elements(
        &self,
        expr: &str,
        vars: &BTreeMap<String, Value>,
        def: &crate::model::AdHocSubProcessDef,
        container_key: Key,
    ) -> Result<Vec<String>, expression::Failure> {
        // Zeebe `AdHocSubProcessProcessor.readActivateElementsCollection`: an
        // ARRAY of STRINGs naming ad-hoc activities of this sub-process; any
        // failure or unknown id is an EXTRACT_VALUE_ERROR on the container
        // (#1398), never "no elements".
        let ids = expression::evaluate_array_of_strings(expr, vars).map_err(|f| {
            expression::Failure::extract_value(format!(
                "Failed to activate ad-hoc elements. {}",
                f.message
            ))
        })?;
        let names: std::collections::BTreeSet<&str> =
            def.tools.iter().map(|t| t.element_id.as_str()).collect();
        let missing: Vec<&str> = ids
            .iter()
            .map(String::as_str)
            .filter(|id| !names.contains(id))
            .collect();
        if !missing.is_empty() {
            return Err(expression::Failure::extract_value(format!(
                "Expected to activate activities for ad-hoc sub-process with key '{container_key}', but the given elements [{}] do not exist.",
                missing.join(", ")
            )));
        }
        Ok(ids)
    }

    /// Parks an ad-hoc CONTAINER on the `EXTRACT_VALUE_ERROR` of a tool
    /// activation expression, discarding everything the activation planned
    /// (keys rewound to `key_mark`). Resolution re-activates the tool from
    /// scratch with its original seed (`AdHocToolJobType`, #1390 / #1398).
    #[allow(
        clippy::too_many_arguments,
        reason = "the incident's full addressing + redrive payload"
    )]
    pub(super) fn adhoc_tool_incident(
        &mut self,
        instance_key: Key,
        container_key: Key,
        container_element_id: Option<String>,
        element_id: String,
        redrive_seed: BTreeMap<String, Value>,
        path_root: Option<Key>,
        failure: expression::Failure,
        key_mark: u64,
    ) -> (Vec<Event>, Vec<Step>) {
        self.next_local = key_mark;
        let event = self.expression_incident(
            instance_key,
            container_key,
            container_element_id.unwrap_or_default(),
            failure,
            Some(state::IoMappingRedrive::AdHocToolJobType {
                element_id,
                variables: redrive_seed,
                path_root,
            }),
        );
        (vec![event], Vec::new())
    }

    /// The task-creation step of a user-task ad-hoc tool, shared by the first
    /// activation and the incident retry so they cannot drift (#1193): the
    /// form linkage dispatches on the declared binding exactly like an
    /// ordinary user-task activation. Returns the event and whether it is the
    /// `UserTaskCreated` (`true`) or the resolvable form-miss incident (redrive `ActivationBody`: the tool
    /// child is already ACTIVATED, so resolution re-runs only this step).
    pub(super) fn adhoc_user_task_event(
        &mut self,
        instance_key: Key,
        child_key: Key,
        element_id: String,
        props: &crate::model::UserTaskProps,
        resolved: ResolvedUserTask,
        staged_vars: Option<&BTreeMap<String, Value>>,
    ) -> (Vec<Event>, bool) {
        let (form_key, external_form_reference) = match self
            .resolve_user_task_form_linkage(instance_key, props)
        {
            crate::engine::resolve::FormLinkage::Unbound {
                external_form_reference,
            } => (None, external_form_reference),
            crate::engine::resolve::FormLinkage::Resolved { form_key } => (Some(form_key), None),
            crate::engine::resolve::FormLinkage::Miss { reason } => {
                return (
                    vec![Event::IncidentRaised {
                        incident_key: self.mint_key(),
                        instance_key,
                        element_instance_key: child_key,
                        element_id,
                        kind: state::IncidentKind::CalledElementError,
                        redrive: Some(state::IoMappingRedrive::ActivationBody),
                        reason,
                        job_key: None,
                        created_at: self.now,
                    }],
                    false,
                );
            }
        };
        let ResolvedUserTask {
            assignee,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
        } = resolved;
        // Global task listeners fire on user-task tools exactly as on an
        // ordinary user task (#3383): the same assignee split and creating /
        // initial-assigning chain as `activate_user_task`.
        let (created_assignee, deferred_initial_assignee) =
            self.split_initial_assignee(instance_key, &element_id, assignee);
        let user_task_key = self.mint_key();
        let mut events = vec![Event::UserTaskCreated {
            user_task_key,
            instance_key,
            element_instance_key: child_key,
            element_id: element_id.clone(),
            created_at: self.now,
            assignee: created_assignee,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
            form_key,
            external_form_reference,
        }];
        events.extend(self.user_task_creation_listener_events(
            user_task_key,
            instance_key,
            child_key,
            &element_id,
            deferred_initial_assignee,
            staged_vars,
        ));
        (events, true)
    }

    /// The incident retry of a parked user-task ad-hoc TOOL child, or `None`
    /// when `child_key` is not one. Leaf tools exist only in their container's
    /// ad-hoc catalog (pruned from the executable graph), so the generic
    /// activation-body rerun cannot see them; this resumes the existing child
    /// by re-running only its task-creation step (#1193 review).
    pub(super) fn adhoc_user_task_tool_retry(
        &mut self,
        instance_key: Key,
        child_key: Key,
        element_id: &str,
    ) -> Option<Vec<Event>> {
        let container_element_id = self
            .state
            .instances
            .get(&instance_key)?
            .adhoc_instances
            .values()
            .find(|a| a.active.contains(&child_key))?
            .element_id
            .clone();
        let props = self
            .adhoc_def_of(instance_key, &container_element_id)?
            .tools
            .iter()
            .find(|t| t.element_id == element_id)
            .and_then(|t| match &t.kind {
                crate::model::AdHocToolKind::UserTask(props) => Some(props.clone()),
                _ => None,
            })?;
        // A nested ad-hoc container shares the user-task shape only by id;
        // it never parks on a form, so it is not this retry's concern.
        if self.adhoc_def_ref(instance_key, element_id).is_some() {
            return None;
        }
        let vars = self.variables_for_element(instance_key, child_key);
        let event = match self.resolve_user_task_props(&vars, &props) {
            Ok(resolved) => {
                self.adhoc_user_task_event(
                    instance_key,
                    child_key,
                    element_id.to_string(),
                    &props,
                    resolved,
                    // The retry runs against the applied tool scope.
                    None,
                )
                .0
            }
            Err(failure) => vec![self.expression_incident(
                instance_key,
                child_key,
                element_id.to_string(),
                failure,
                Some(state::IoMappingRedrive::ActivationBody),
            )],
        };
        Some(event)
    }

    /// Overlays onto `view` (the committed variables visible from `element`)
    /// every write in `pending` — buffered, not-yet-applied events of the same
    /// batch — that is visible from `element`'s scope chain: for each written
    /// name, the nearest scope (innermost first) holding it after `pending`
    /// applies supplies the value.
    fn overlay_pending_writes(
        &self,
        instance_key: Key,
        element: Key,
        view: &mut BTreeMap<String, Value>,
        pending: &[Event],
    ) {
        if pending.is_empty() {
            return;
        }
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return;
        };
        let mut names: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
        for event in pending {
            match event {
                Event::VariablesUpdated {
                    instance_key: k,
                    variables,
                }
                | Event::ScopedVariablesUpdated {
                    instance_key: k,
                    variables,
                    ..
                } if *k == instance_key => names.extend(variables.keys().map(String::as_str)),
                _ => {}
            }
        }
        if names.is_empty() {
            return;
        }
        let root = instance.key;
        let mut chain = vec![self.variable_scope_of(instance, element)];
        while let Some(&cur) = chain.last() {
            if cur == root || chain.len() > instance.scope_parents.len().saturating_add(1) {
                break;
            }
            match instance.scope_parents.get(&cur) {
                Some(&parent) if parent != cur => {
                    chain.push(if parent == 0 { root } else { parent })
                }
                _ => chain.push(root),
            }
        }
        for name in names {
            for &scope in &chain {
                match Self::value_in_scope(instance, pending, scope, name) {
                    Ok(Some(value)) => {
                        view.insert(name.to_string(), value.clone());
                        break;
                    }
                    Ok(None) => {}
                    Err(()) => break,
                }
            }
        }
    }

    /// Opens the embedded sub-process tool `element_id` of `container_key` as
    /// `child_key` without running its body: a modification activates an
    /// element inside it, or the tool is multi-instance and fans out next
    /// (#4761). It starts an execution path like any tool. A multi-instance
    /// body stays ACTIVATING until its fan-out ([`Self::run_mi_body_activation`]).
    pub(super) fn adhoc_tool_scope_events(
        &mut self,
        instance_key: Key,
        container_key: Key,
        child_key: Key,
        element_id: &str,
    ) -> Vec<Event> {
        let inner_key = self.mint_key();
        let container_id = self
            .element_id_of_instance(instance_key, container_key)
            .unwrap_or_default();
        let path_root = self
            .adhoc_def_ref(instance_key, &container_id)
            .is_some_and(|d| d.compensation)
            .then_some(inner_key);
        let mut events = self.adhoc_refusal_superseded(instance_key, container_key);
        events.extend(adhoc_tool_activation_events(
            instance_key,
            (inner_key, adhoc_inner_instance_id(&container_id)),
            element_id,
            Event::AdHocToolActivated {
                instance_key,
                container_key,
                child_key,
                local_variables: BTreeMap::new(),
                path_seed: BTreeMap::new(),
                path_root,
            },
        ));
        if self.multi_instance_of(instance_key, element_id).is_some() {
            events.retain(|e| {
                !matches!(e, Event::ElementActivated { element_instance_key, .. }
                    if *element_instance_key == child_key)
            });
        }
        events
    }

    /// The records completing the tool `child_eik` itself. A multi-instance
    /// tool (#4761) is its body, whose loop record goes with it.
    fn adhoc_tool_completed_events(
        &self,
        instance_key: Key,
        child_eik: Key,
        tool_element_id: &str,
    ) -> Vec<Event> {
        let mut events = vec![
            Event::ElementCompleting {
                instance_key,
                element_instance_key: child_eik,
                element_id: tool_element_id.to_string(),
            },
            Event::ElementCompleted {
                instance_key,
                element_instance_key: child_eik,
                element_id: tool_element_id.to_string(),
                ended_at: 0,
            },
        ];
        if self.is_multi_instance_body(instance_key, child_eik) {
            events.push(Event::MultiInstanceCompleted {
                instance_key,
                body_key: child_eik,
            });
        }
        events
    }

    /// Activates one ad-hoc "tool" child (ADR 0023 seam 2): instantiates
    /// `element_id` inside the container scope, seeding the agent's
    /// activate-element `variables` as the child's local overlay, and marks it
    /// active in the container. A service-task tool creates a job; a user-task
    /// tool parks a human task; an embedded-`subProcess` tool injects a token at
    /// its body's start event and runs the body by token flow (#872); any other
    /// kind passes straight through to completion (which feeds the loop).
    pub(super) fn activate_adhoc_tool(
        &mut self,
        instance_key: Key,
        container_key: Key,
        element_id: String,
        variables: BTreeMap<String, Value>,
        // The execution path this tool continues (#633); `None` starts one.
        path_root: Option<Key>,
        // Events an enclosing inline fan-out has buffered but not yet applied
        // (earlier siblings' writes): propagation must see them, or a later
        // sibling's restoring write is wrongly suppressed against the stale
        // committed value (#2906 review).
        pending: &[Event],
    ) -> (Vec<Event>, Vec<Step>) {
        let key_mark = self.next_local;
        let child_key = self.mint_key();
        // The scoped view the child evaluates its own FEEL attributes (job type,
        // retries, priority) against: the container scope overlaid with the
        // instruction's seed variables (applied via `AdHocToolActivated` below).
        let mut child_vars = (*self.variables_for_element(instance_key, container_key)).clone();
        // Earlier siblings of an inline fan-out have buffered writes that are
        // not yet committed: the activating view must see them, or two
        // dependent siblings (`r := r + 1`) both read the stale value (#2906
        // review).
        if self.adhoc_script_tools {
            self.overlay_pending_writes(instance_key, container_key, &mut child_vars, pending);
        }
        child_vars.extend(variables.clone());

        // The container element id anchors both the tool's catalog lookups (job
        // type below, ioMapping here) and its scope.
        let container_element_id = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .map(|a| a.element_id.clone());

        // Tool input mappings (ADR 0023 seam 4): a tool's own `zeebe:ioMapping`
        // inputs are evaluated against the activating view (container scope +
        // agent seed variables) and folded into the child's local scope, exactly
        // like a leaf activity's inputs — but sourced from the container catalog
        // because the tool element is pruned from the executable graph.
        let mut local_variables = variables;
        // The incoming seed BEFORE this tool's input mappings run: a redrive
        // must re-apply mappings to the original seed, never to their own
        // output (a self-referential `counter := counter + 1` would otherwise
        // double-apply on resolve).
        let redrive_seed = local_variables.clone();
        // The tool's own input-mapping results, kept aside so a `callActivity`
        // tool can seed its spawned child with exactly them when
        // `propagateAllParentVariables=false` (issue #1159).
        let mut applied_inputs: BTreeMap<String, Value> = BTreeMap::new();
        if let Some(cid) = container_element_id.as_deref() {
            match self.adhoc_tool_input_updates(instance_key, cid, &element_id, &child_vars) {
                Ok(input_updates) => {
                    child_vars.extend(input_updates.clone());
                    local_variables.extend(input_updates.clone());
                    applied_inputs = input_updates;
                }
                Err(failure) => {
                    // A tool input mapping that fails to evaluate halts the
                    // ad-hoc container with an `IO_MAPPING_ERROR` incident
                    // rather than running the tool against a silently-unset
                    // variable (#939/#946). The tool child is not created; the
                    // container parks on the incident, and resolution re-drives
                    // the tool's *activation* (`AdHocToolActivation`) with its
                    // original seed variables — a clean retry, since nothing was
                    // created on this pass.
                    let event = self.io_mapping_incident(
                        instance_key,
                        container_key,
                        cid.to_string(),
                        failure,
                        state::IoMappingRedrive::AdHocToolActivation {
                            element_id: element_id.clone(),
                            variables: local_variables.clone(),
                            path_root,
                        },
                    );
                    return (vec![event], Vec::new());
                }
            }
        }

        // Each tool runs beneath a dedicated `AD_HOC_SUB_PROCESS_INNER_INSTANCE`
        // element (Zeebe `BpmnAdHocSubProcessBehavior.createInnerInstance`): the
        // container's direct child in the element-instance tree is this inner
        // instance, and the tool child hangs off it. This is a read-model
        // (element-instance tree) nesting only — the inner instance opens no
        // variable scope, so the child's variable scope stays parented straight to
        // the container (`AdHocToolActivated` below), keeping variable resolution
        // and the activate-element loop byte-identical. The inner instance's id is
        // the container id with the `#innerInstance` postfix Zeebe uses.
        let inner_key = self.mint_key();
        let inner_element_id = container_element_id
            .as_deref()
            .map(adhoc_inner_instance_id)
            .unwrap_or_else(|| adhoc_inner_instance_id(&element_id));
        // The tool's kind (and its job type / user-task props) comes from the
        // container's ad-hoc catalog, not the flat element graph: the parser
        // flattens an ad-hoc container to a single job activity and prunes its
        // inner tools, keeping each tool's id + kind in `ProcessDefinition.adhoc`
        // (so the executable element map — and any model round-trip —
        // stays identical to a plain container). A JOB_WORKER-style service-task
        // tool emits a job; a user-task tool creates a real user task and parks
        // the child until it is completed (ADR 0023 v1 scopes tools =
        // service/user tasks). Any other kind passes straight through to
        // completion (feeding the loop). v1 targets single-activity tools; the
        // catalog does not carry per-tool retries for service tasks, so those
        // default (a later refinement).
        let tool_kind = container_element_id
            .as_deref()
            .and_then(|cid| self.adhoc_def_of(instance_key, cid))
            .and_then(|def| {
                def.tools
                    .iter()
                    .find(|t| t.element_id == element_id)
                    .map(|t| t.kind.clone())
            });

        // Validate the tool's job-type expression BEFORE any child-creation side
        // effect (#1390): a failing type parks the CONTAINER on an
        // EXTRACT_VALUE_ERROR incident with no inner instance, no tool child and
        // no nested-container state created, so resolving re-activates the tool
        // from scratch (`AdHocToolJobType`, the same clean-retry shape as an
        // input-mapping failure) instead of clearing the incident without
        // recreating the job. A nested agentic container's job type lives on its
        // catalog entry's `ServiceTask { job_type }` kind, so it is covered here
        // too — before its `AdHocActivated`/`outputCollection` seed.
        // A nested DECLARATIVE (BPMN_TASK) container creates no agent job, so
        // its catalog job type (falling back to its element id) is never used
        // and must not be validated.
        //
        // The expression is resolved ONCE here and the resolved value threaded
        // into the job-minting branches below: re-evaluating it after the
        // child-creation events are queued would let a non-deterministic
        // expression pass this gate and fail the second evaluation, stranding a
        // created child with `redrive: None`.
        let nested_is_declarative = self
            .adhoc_def_of(instance_key, &element_id)
            .is_some_and(|d| d.impl_type == crate::model::AdHocImplementationType::BpmnTask);
        let raw_tool_job_type = if nested_is_declarative {
            None
        } else {
            // A nested AGENTIC container whose catalog entry is missing (or not
            // a service-task kind) falls back to the element id as its job type
            // (see the nested branch below); a non-service-task leaf tool (user
            // task, subProcess, callActivity, pass-through) mints no job and
            // resolves no type.
            match &tool_kind {
                Some(crate::model::AdHocToolKind::ServiceTask { job_type, .. }) => {
                    Some(job_type.clone())
                }
                _ if self.adhoc_def_ref(instance_key, &element_id).is_some() => {
                    Some(element_id.clone())
                }
                _ => None,
            }
        };
        // Every other tool expression is resolved here too, before any
        // child-creation side effect (#1398): a user-task tool's properties and
        // a nested declarative container's active-elements collection. Any
        // failure parks the CONTAINER with the clean re-activation redrive.
        let nested_def = self.adhoc_def_of(instance_key, &element_id);
        let prep = (|| -> Result<_, expression::Failure> {
            let job_type = match &raw_tool_job_type {
                Some(raw_type) => Some(self.resolve_job_type(&child_vars, raw_type)?),
                None => None,
            };
            // A nested container's agent job takes no declared priority (#4663).
            let raw_priority = match &tool_kind {
                Some(crate::model::AdHocToolKind::ServiceTask { priority, .. })
                    if nested_def.is_none() =>
                {
                    priority.as_deref()
                }
                _ => None,
            };
            let priority = self.resolve_job_priority(&child_vars, raw_priority)?;
            let user_task = match &tool_kind {
                Some(crate::model::AdHocToolKind::UserTask(props)) if nested_def.is_none() => {
                    Some(self.resolve_user_task_props(&child_vars, props)?)
                }
                _ => None,
            };
            let nested_ids = match &nested_def {
                Some(def) if def.impl_type == crate::model::AdHocImplementationType::BpmnTask => {
                    match def.active_elements_collection.as_deref() {
                        Some(expr) => {
                            self.eval_adhoc_active_elements(expr, &child_vars, def, child_key)?
                        }
                        None => Vec::new(),
                    }
                }
                _ => Vec::new(),
            };
            // An inline script-task tool (#2906) is evaluated here, inline,
            // against the activating view (container scope + seed + inputs) —
            // never turned into a job. A failure is the same clean-retry
            // container incident as every other activation expression.
            let script_result = match &tool_kind {
                Some(crate::model::AdHocToolKind::ScriptTask {
                    expression,
                    result_variable,
                }) if nested_def.is_none() => Some((
                    result_variable.clone(),
                    expression::evaluate_feel(expression, &child_vars)?.value,
                )),
                _ => None,
            };
            Ok((job_type, priority, user_task, nested_ids, script_result))
        })();
        let (resolved_tool_job_type, tool_priority, resolved_user_task, nested_ids, script_result) =
            match prep {
                Ok(prep) => prep,
                Err(failure) => {
                    return self.adhoc_tool_incident(
                        instance_key,
                        container_key,
                        container_element_id,
                        element_id,
                        redrive_seed,
                        path_root,
                        failure,
                        key_mark,
                    );
                }
            };

        // The script result (#2906) is written like a job result of the tool:
        // into the tool's own scope (which stands in for its
        // `AD_HOC_SUB_PROCESS_INNER_INSTANCE`, holding the agent's seed and the
        // input mappings), so `outputElement` reads it; a name that scope does
        // not declare propagates on from the container upward (nearest defining
        // scope, else root) — Zeebe `mergeDocument` from the inner instance —
        // unless the tool's output mappings own the projection.
        //
        // Capture follows the canonical propagation rule (`propagate_variables`,
        // #1711): a seed holding the name with an EQUAL value does not capture
        // the write (unless equal-write suppression is off for this instance),
        // so it keeps propagating upward. A captured result is emitted as its
        // own `ScopedVariablesUpdated` on the tool scope (not folded into the
        // activation seed), so the read model projects it like any job result.
        let mut script_propagation: Option<BTreeMap<String, Value>> = None;
        let mut script_local_write: Option<BTreeMap<String, Value>> = None;
        let mut script_inner_write = BTreeMap::new();
        let script_result = script_result.and_then(|(result_variable, value)| {
            let mut update = BTreeMap::from([(result_variable, value)]);
            if let Some(cid) = container_element_id.as_deref() {
                script_inner_write = self.adhoc_inner_seed_captures(
                    instance_key,
                    (container_key, inner_key),
                    (cid, &element_id),
                    &local_variables,
                    Some(&redrive_seed),
                    &mut update,
                );
            }
            update.pop_first()
        });
        if let Some((result_variable, value)) = script_result {
            let has_outputs = container_element_id.as_deref().is_some_and(|cid| {
                !self
                    .adhoc_tool_io(instance_key, cid, &element_id)
                    .outputs
                    .is_empty()
            });
            let suppress = self.may_suppress_equal_writes(instance_key);
            let seeded_equal = local_variables.get(&result_variable) == Some(&value);
            // Only a PATH-SEEDED name is captured by the tool scope (it stands
            // in for the `#innerInstance`); a task-local input mapping's target
            // never swallows the result, which propagates on (#2906).
            let declared = redrive_seed.contains_key(&result_variable);
            let update = BTreeMap::from([(result_variable, value)]);
            match super::equal_write::script_result_route(
                has_outputs,
                declared,
                seeded_equal,
                suppress,
            ) {
                super::equal_write::ScriptResultRoute::Propagate => {
                    // The tool's completion (and its `outputElement`) is queued,
                    // so a sibling tool activated in the same turn may propagate
                    // the same variable before this one is collected. Keep a
                    // local copy in the tool's own scope so its `outputElement`
                    // reads ITS result, while the write still propagates upward.
                    // An equal local value needs no record: the canonical
                    // completion path suppresses it too (#1537).
                    if !(suppress && seeded_equal) {
                        script_local_write = Some(update.clone());
                    }
                    script_propagation = Some(update);
                }
                super::equal_write::ScriptResultRoute::WriteLocal => {
                    script_local_write = Some(update);
                }
                super::equal_write::ScriptResultRoute::Drop => {}
            }
        }

        // The path whose compensation subscriptions this tool shares (#633).
        let compensation_root = container_element_id
            .as_deref()
            .and_then(|cid| self.adhoc_def_ref(instance_key, cid))
            .is_some_and(|d| d.compensation)
            .then(|| path_root.unwrap_or(inner_key));
        let mut events = self.adhoc_refusal_superseded(instance_key, container_key);
        events.extend(adhoc_tool_activation_events(
            instance_key,
            (inner_key, inner_element_id),
            &element_id,
            Event::AdHocToolActivated {
                instance_key,
                container_key,
                child_key,
                local_variables,
                // Below the `adhoc-script-tools-v1` gate a pre-#2906 member
                // replays this record without hand-off seeding: record none.
                path_seed: if self.adhoc_script_tools {
                    redrive_seed.clone()
                } else {
                    BTreeMap::new()
                },
                path_root: compensation_root,
            },
        ));
        if let Some(variables) = script_local_write {
            events.push(Event::ScopedVariablesUpdated {
                instance_key,
                scope_key: child_key,
                variables,
            });
        }
        if !script_inner_write.is_empty() {
            // The `#innerInstance` seed captured the unchanged result (#2911).
            events.push(Event::ScopedVariablesUpdated {
                instance_key,
                scope_key: inner_key,
                variables: script_inner_write,
            });
        }
        if let Some(update) = script_propagation {
            let mut seen: Vec<Event> = pending.to_vec();
            seen.extend(events.iter().cloned());
            let writes = self.propagated_updates(instance_key, container_key, update, false, &seen);
            events.extend(writes);
        }
        let mut followups = Vec::new();

        // Nested ad-hoc sub-process tool (agent-of-agents, #631): the tool is
        // itself an `adHocSubProcess` — Zeebe's `isAdHocActivity` admits a nested
        // `AD_HOC_SUB_PROCESS` as an activatable tool. Instead of the opaque-job
        // fall-through below (which would run it as one leaf activity), stand it
        // up as a REAL second-level container: register its own ad-hoc runtime
        // scope, seed its own `outputCollection`, and either mint its own agent
        // job (JOB_WORKER) or run its declarative `activeElementsCollection`
        // (BPMN_TASK). The child element instance created above is the nested
        // container's scope; its own tools hang off it, so the read-model
        // element-instance tree nests container → inner instance → nested
        // container → its tools. Its completion propagates back through
        // `complete_adhoc_tool` of THIS container (see `complete_adhoc_container`),
        // feeding this container's `outputElement`/loop across the nesting
        // boundary.
        if let Some(nested_def) = nested_def {
            events.push(Event::AdHocActivated {
                instance_key,
                container_key: child_key,
                element_id: element_id.clone(),
                output_collection: nested_def.output_collection.clone(),
                output_element: nested_def.output_element.clone(),
            });
            // Seed the nested container's `outputCollection` to an empty array as
            // a local variable, exactly as a top-level container does on
            // activation, so its agent can read the growing collection mid-run.
            if let Some(name) = nested_def.output_collection.clone() {
                events.push(Event::ScopedVariablesUpdated {
                    instance_key,
                    scope_key: child_key,
                    variables: BTreeMap::from([(name, Value::List(Vec::new()))]),
                });
            }
            // The nested container's scope opens: arm its event sub-processes
            // (#4717). A trigger expression failure is the same clean-retry
            // incident as every other tool activation failure.
            match self.arm_event_subprocesses(
                instance_key,
                child_key,
                Some(&element_id),
                &child_vars,
            ) {
                Ok(armed) => events.extend(armed),
                Err(failure) => {
                    return self.adhoc_tool_incident(
                        instance_key,
                        container_key,
                        container_element_id,
                        element_id,
                        redrive_seed,
                        path_root,
                        failure,
                        key_mark,
                    );
                }
            }
            if nested_def.impl_type == crate::model::AdHocImplementationType::BpmnTask {
                // Declarative nested container: activate the ids named by its
                // `activeElementsCollection` directly (no agent job), completing
                // once they drain.
                let ids = nested_ids;
                for id in &ids {
                    followups.push(Step::ActivateAdHocTool {
                        instance_key,
                        container_key: child_key,
                        element_id: id.clone(),
                        variables: BTreeMap::new(),
                        path_root: None,
                    });
                }
                if ids.is_empty() {
                    followups.push(Step::CompleteAdHoc {
                        instance_key,
                        container_key: child_key,
                        cancel: false,
                    });
                }
            } else {
                // Agentic JOB_WORKER nested container: advertise its own tool
                // catalog and mint its own agent job on the nested container
                // instance. Its job type is the nested container's resolved
                // `taskDefinition`, carried on this container's catalog as the
                // tool's `ServiceTask { job_type }` kind.
                events.push(Event::ScopedVariablesUpdated {
                    instance_key,
                    scope_key: child_key,
                    variables: BTreeMap::from([(
                        "adHocSubProcessElements".to_string(),
                        Value::List(Self::advertised_adhoc_catalog(&nested_def)),
                    )]),
                });
                // Resolved once, before any child-creation side effect (above) —
                // a nested agentic container always carries `Some` here, so the
                // type is never re-evaluated against a possibly-changed view.
                let Some(job_type) = resolved_tool_job_type.clone() else {
                    unreachable!("nested agentic container resolved its job type above");
                };
                let job_key = self.mint_key();
                // The catalog carries no per-tool retries: the engine default.
                let retries = crate::state::DEFAULT_JOB_RETRIES;
                let priority = tool_priority;
                events.push(Event::JobCreated {
                    job_key,
                    instance_key,
                    element_instance_key: child_key,
                    element_id,
                    job_type,
                    created_at: self.now,
                    priority,
                    retries,
                    secret_provenance: Vec::new(),
                });
            }
            return (events, followups);
        }

        // Boundary events attached to a leaf tool (#632, Zeebe parity: a tool is
        // activated as an ordinary activity of its inner instance, so its own
        // boundaries arm on activation). Armed before the tool's job / user task /
        // called child exists, exactly like a normal activity; an arming
        // expression failure is the same clean-retry incident as the
        // embedded-subProcess tool's below. Embedded-subProcess tools arm in
        // their own arm (with their event sub-processes). Arming expressions
        // resolve against the CONTAINER's scope: the tool's inner instance is
        // only queued here, not yet a registered variable scope.
        if self.adhoc_tool_boundaries
            && matches!(
                tool_kind,
                Some(
                    crate::model::AdHocToolKind::ServiceTask { .. }
                        | crate::model::AdHocToolKind::UserTask(_)
                        | crate::model::AdHocToolKind::ScriptTask { .. }
                        | crate::model::AdHocToolKind::CallActivity { .. }
                )
            )
        {
            match self.arm_boundary_events(instance_key, child_key, container_key, &element_id) {
                Ok(armed) => events.extend(armed),
                Err(failure) => {
                    return self.adhoc_tool_incident(
                        instance_key,
                        container_key,
                        container_element_id,
                        element_id,
                        redrive_seed,
                        path_root,
                        failure,
                        key_mark,
                    );
                }
            }
        }

        match tool_kind {
            Some(crate::model::AdHocToolKind::ServiceTask { .. }) => {
                // Resolved once, before any child-creation side effect (above) —
                // a service-task tool always carries `Some` here, so the type is
                // never re-evaluated against a possibly-changed view.
                let Some(job_type) = resolved_tool_job_type else {
                    unreachable!("service-task tool resolved its job type above");
                };
                let job_key = self.mint_key();
                // The catalog carries no per-tool retries: the engine default.
                let retries = crate::state::DEFAULT_JOB_RETRIES;
                let priority = tool_priority;
                events.push(Event::JobCreated {
                    job_key,
                    instance_key,
                    element_instance_key: child_key,
                    element_id,
                    job_type,
                    created_at: self.now,
                    priority,
                    retries,
                    secret_provenance: Vec::new(),
                });
            }
            // A user-task tool parks the child on a real user task, resolving its
            // assignment/scheduling/priority expressions against the activating
            // view (container scope + seed vars + ioMapping inputs) exactly like
            // an ordinary user-task activation. It stays active until
            // `CompleteUserTask`, whose completion then routes through
            // `complete_adhoc_tool` (the child is in the container's active set),
            // feeding the container's `outputElement`/loop like any other tool.
            // Task listeners declared on the tool are pruned with it, but global
            // task listeners fire on it like on any user task (#3383).
            Some(crate::model::AdHocToolKind::UserTask(props)) => {
                let Some(resolved) = resolved_user_task else {
                    unreachable!("user-task tool resolved its properties above");
                };
                // A `deployment`/`versionTag` form miss raises a resolvable
                // incident and creates no task; the tool child stays parked
                // (its activation events are already emitted) and resolving
                // the incident re-creates only the task
                // (`adhoc_user_task_tool_retry`, #1193).
                match self.adhoc_user_task_event(
                    instance_key,
                    child_key,
                    element_id,
                    &props,
                    resolved,
                    Some(&child_vars),
                ) {
                    (created, true) => events.extend(created),
                    (incident, false) => {
                        events.extend(incident);
                        return (events, followups);
                    }
                }
            }
            // An embedded `subProcess` tool (#872): run its multi-element body by
            // ordinary token flow within the tool's scope. The tool child (the
            // subProcess element instance created above) is the body's variable
            // scope — already parented to the container by `AdHocToolActivated`,
            // so body elements resolve container + seed variables — and its token
            // scope for the inner flow. Inject a token at the body's start event
            // and park: the tool stays in the container's active set until the
            // body drains to its end event, at which point
            // `complete_drained_subprocesses` routes the drained tool through
            // `complete` → `complete_adhoc_tool` (append `outputElement`, tear
            // down the inner instance, re-emit the agent job). Boundary events on
            // the subProcess tool arm exactly like a normal embedded sub-process.
            Some(crate::model::AdHocToolKind::SubProcess { start_event }) => {
                // Pre-#632 semantics armed against the (not yet registered)
                // inner instance; kept verbatim below `CLUSTER_VERSION` 8.
                let arm_scope = if self.adhoc_tool_boundaries {
                    container_key
                } else {
                    inner_key
                };
                match self.arm_boundary_events(instance_key, child_key, arm_scope, &element_id) {
                    Ok(armed) => events.extend(armed),
                    Err(failure) => {
                        return self.adhoc_tool_incident(
                            instance_key,
                            container_key,
                            container_element_id,
                            element_id,
                            redrive_seed,
                            path_root,
                            failure,
                            key_mark,
                        );
                    }
                }
                // The tool's scope opens here — bypassing the activation body —
                // so arm the event sub-processes its body contains (#1555)
                // against the tool's post-input view, exactly like a normally
                // activated sub-process. A trigger expression failure is the
                // same clean-retry incident as a boundary's above.
                match self.arm_event_subprocesses(
                    instance_key,
                    child_key,
                    Some(&element_id),
                    &child_vars,
                ) {
                    Ok(armed) => events.extend(armed),
                    Err(failure) => {
                        return self.adhoc_tool_incident(
                            instance_key,
                            container_key,
                            container_element_id,
                            element_id,
                            redrive_seed,
                            path_root,
                            failure,
                            key_mark,
                        );
                    }
                }
                followups.push(Step::Activate {
                    instance_key,
                    element_id: start_event,
                    scope: child_key,
                    via: None,
                });
            }
            // A `callActivity` tool (issue #1159): spawn a distinct CHILD PROCESS
            // INSTANCE of its `calledElement`, exactly like a call activity on an
            // ordinary sequence flow — instead of the pass-through arm below,
            // which silently completed the tool child without ever instantiating
            // the callee (its output mapping then ran against variables the child
            // never set, manufacturing an all-null result). The tool child
            // element instance (`child_key`) is the call-activity token: it stays
            // ACTIVATED in the container's active set while the child runs, and
            // the child links back to it via `parentElementInstanceKey` so its
            // completion routes through `complete_call_activity` →
            // `complete_adhoc_call_activity_tool` (feeding the container's
            // `outputElement`/loop). The tool's input mappings were already
            // applied above (`applied_inputs`); `propagateAllParentVariables`
            // selects the child's seed — the full activating view, or only the
            // input results when suppressed.
            //
            // Only a BOUND callee (`process_id: Some`) spawns: the ad-hoc catalog
            // deliberately supports an UNBOUND call-activity tool (`processId`
            // absent → `process_id: None`, round-tripped as an unbound call by
            // model tooling), which names no callee to instantiate. An unbound tool
            // falls through to the pass-through completion arm below (its
            // pre-#1159 behaviour) rather than being handed an empty callee that
            // would raise a spurious `CalledElementError`. A FEEL-expression
            // callee is `Some("=expr")`, so it still spawns and resolves at
            // dispatch — only a genuinely absent `calledElement` is `None`.
            Some(crate::model::AdHocToolKind::CallActivity {
                process_id: Some(called),
                propagate_all_parent_variables,
                ..
            }) => {
                // The actual first-pass child seed: the full activating view under
                // `propagateAllParentVariables` (Zeebe
                // `copyAllVariablesToProcessInstance`), or just the tool's
                // input-mapping results when suppressed
                // (`copyLocalVariablesToProcessInstance`).
                let child_seed = if propagate_all_parent_variables {
                    child_vars.clone()
                } else {
                    applied_inputs.clone()
                };
                // The redrive-preserved projection is ALWAYS only the single-pass
                // input-mapping results (#1176), never the frozen full view: on a
                // spawn-incident respawn we overlay it onto a FRESH all-parent view
                // (Zeebe re-reads the call activity's current scope in
                // `finalizeActivation`), so container variables that became visible
                // after the incident still propagate under
                // `propagateAllParentVariables=true`.
                let (spawn_events, spawn_followups) = self.spawn_call_activity_instance(
                    instance_key,
                    child_key,
                    &element_id,
                    &called,
                    &child_vars,
                    child_seed,
                    Some(applied_inputs),
                );
                events.extend(spawn_events);
                followups.extend(spawn_followups);
            }
            // A compensation throw (#633): its handlers run in this tool's
            // `#innerInstance`, which becomes a variable scope holding the
            // path's seed so they read what the path sees. Registered ahead of
            // `AdHocToolActivated`, which starts folding writes into the seed.
            // The throw's own scope holds only its input mappings: a copy of
            // the seed there would hide what the handlers write.
            Some(crate::model::AdHocToolKind::CompensationThrow { activity_ref })
                if compensation_root.is_some() =>
            {
                let at = events
                    .iter()
                    .position(|e| matches!(e, Event::AdHocToolActivated { .. }))
                    .unwrap_or(events.len());
                if let Some(Event::AdHocToolActivated {
                    local_variables, ..
                }) = events.get_mut(at)
                {
                    *local_variables = applied_inputs;
                }
                let mut scope_events = vec![Event::VariableScopeCreated {
                    instance_key,
                    scope_key: inner_key,
                    parent_scope_key: container_key,
                }];
                if !redrive_seed.is_empty() {
                    scope_events.push(Event::ScopedVariablesUpdated {
                        instance_key,
                        scope_key: inner_key,
                        variables: redrive_seed,
                    });
                }
                events.splice(at..at, scope_events);
                followups.push(Step::AdHocCompensationThrow {
                    instance_key,
                    element_instance_key: child_key,
                    element_id,
                    activity_ref,
                    inner_key,
                    path_root: compensation_root.unwrap_or(inner_key),
                });
            }
            // Other / an unlisted id (including an UNBOUND `callActivity` tool with
            // no `calledElement`): no job, task, or callee to run, so the child
            // passes straight through to completion, feeding the loop.
            _ => {
                followups.push(Step::Complete {
                    instance_key,
                    element_instance_key: child_key,
                    element_id,
                });
            }
        }
        (events, followups)
    }

    /// Completes one ad-hoc tool child: records its output (the container's
    /// `outputElement` evaluated in the child's scope) into the container's
    /// accumulated results, drops it from the active set, and — once the last
    /// active tool of the turn completes — re-emits the container's agent job for
    /// the next activate-element turn (ADR 0023 seam 2).
    /// Evaluate an ad-hoc container's `<completionCondition>` (ADR 0023 seam 4)
    /// after one tool's output mappings have been projected into the container
    /// scope, and decide what the container does next. Shared by the leaf path
    /// (`complete_adhoc_tool`) and the mid-chain hand-off
    /// (`continue_adhoc_inner_flow`) so the completion semantics cannot drift
    /// between them.
    ///
    /// `output_updates` is the tool's just-applied output projection (overlaid on
    /// the container scope for the FEEL evaluation); `others` is the number of
    /// OTHER children still active (i.e. the active count excluding the tool that
    /// just completed). Zeebe latches a satisfied condition (`ElementInstance
    /// #isCompletionConditionFulfilled`), so a container that already deferred
    /// keeps completing on drain even if a later tool no longer satisfies it.
    pub(super) fn adhoc_completion_after_tool(
        &self,
        instance_key: Key,
        container_key: Key,
        container_element_id: &str,
        output_updates: &BTreeMap<String, Value>,
        others: usize,
    ) -> Result<AdHocPostTool, expression::Failure> {
        // Borrow the container's catalog entry once by reference (no clone of the
        // def or its `tools` / `inner_flows`) and reuse it for BOTH the
        // completion-condition evaluation and the `cancelRemainingInstances` read
        // — this runs on every tool completion, so it stays off the hot path's
        // allocator (mirrors `adhoc_inner_flow_targets`). A missing container has
        // no completion condition to honour, so the chain simply continues.
        let Some(def) = self.process_of_instance(instance_key).and_then(|p| {
            p.adhoc
                .iter()
                .find(|d| d.container_id == container_element_id)
        }) else {
            return Ok(AdHocPostTool::Continue);
        };
        // Zeebe `AdHocSubProcessProcessor.beforeExecutionPathCompleted`: a
        // failed condition (or a non-boolean / null result) is an
        // EXTRACT_VALUE_ERROR "Failed to evaluate completion condition. …" on
        // the completing child — never a silent "not yet" (#1398).
        let completion_now = match def.completion_condition.as_ref() {
            None => false,
            Some(cond) => {
                let mut ctx = (*self.variables_for_element(instance_key, container_key)).clone();
                ctx.extend(output_updates.iter().map(|(k, v)| (k.clone(), v.clone())));
                match expression::evaluate_bool(cond, &ctx) {
                    Ok(b) => b,
                    Err(failure) => {
                        return Err(expression::Failure {
                            message: format!(
                                "Failed to evaluate completion condition. {}",
                                failure.message
                            ),
                            ..failure
                        })
                    }
                }
            }
        };
        let already_fulfilled = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .map(|a| a.completion_condition_fulfilled)
            .unwrap_or(false);
        if !(completion_now || already_fulfilled) {
            return Ok(AdHocPostTool::Continue);
        }
        let cancel_remaining = def.cancel_remaining_instances;
        if cancel_remaining {
            // `cancelRemainingInstances=true` (the BPMN default): complete now,
            // cancelling any tools still running this turn — exactly like a
            // multi-instance body's early completion.
            return Ok(AdHocPostTool::Complete { cancel: true });
        }
        // `cancelRemainingInstances=false`: defer container completion until no
        // active children/flows remain (Zeebe
        // `BpmnAdHocSubProcessBehavior#completionConditionFulfilled`). When the
        // last outstanding tool drains, complete without cancelling; otherwise
        // latch the fulfilment and park — no new agent turn, no further
        // activation — so the container completes as its children drain.
        //
        // "Last outstanding tool" must ALSO require that no failed pre-creation
        // tool's incident parks on the container (#1390): such a tool is
        // outstanding work that never entered the active set, so `others == 0`
        // can hold while its retry is still parked. Completing now would tear
        // down the container state the retry needs — and, worse, the park in
        // `complete_adhoc_container` would then DROP this completion request:
        // the fulfilment is not yet latched, so if the recovered tool's output
        // later makes the condition false, the container re-emits the agent job
        // instead of completing. Take the latch-and-defer path instead: the
        // fulfilment is recorded now, and the incident's resolution re-drives
        // the tool whose completion then completes the container on the latched
        // condition.
        // A container hosting an event sub-process always latches (#4717): a
        // running one is outstanding work, and an armed one may still fire
        // before the drain sweep completes the container.
        if others == 0
            && !self.adhoc_container_blocked_by_incident(instance_key, container_key)
            && !self.adhoc_hosts_event_subprocess(instance_key, container_key)
        {
            return Ok(AdHocPostTool::Complete { cancel: false });
        }
        let fulfilled_event = (!already_fulfilled).then(|| {
            Box::new(Event::AdHocCompletionConditionFulfilled {
                instance_key,
                container_key,
            })
        });
        Ok(AdHocPostTool::Defer { fulfilled_event })
    }

    /// Routes the completion of a boundary event attached to an ad-hoc tool
    /// (#632, Zeebe parity: a tool is activated as an ordinary activity of its
    /// `AD_HOC_SUB_PROCESS_INNER_INSTANCE`, so its own boundary events arm and
    /// fire like any activity's). Returns `None` when `element_id` is not a
    /// boundary event running in an ad-hoc inner instance of `container_key`.
    ///
    /// The boundary's outgoing flows are inner flows of the container (pruned
    /// from the executable graph), so they are driven by the ad-hoc seam:
    ///
    /// - **Interrupting:** the tool was terminated by the boundary but still
    ///   sits in the container's `active` set. The boundary takes over the
    ///   tool's execution path (same `#innerInstance`): the dead tool is dropped
    ///   from the set with no output, and the boundary completes through the
    ///   ordinary tool-completion path (`complete_adhoc_tool`) — chaining into
    ///   its inner-flow targets, or, as a leaf, completing the path (append
    ///   `outputElement`, completion condition, agent re-drive once drained).
    /// - **Non-interrupting:** the tool keeps running in its inner instance;
    ///   each taken inner flow spawns a fresh tool child (its own execution
    ///   path) that joins the active set before the boundary completes, so the
    ///   agent job is re-emitted only once both the tool and the spawned path
    ///   drain.
    pub(super) fn complete_adhoc_tool_boundary(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        container_key: Key,
        inner_key: Key,
    ) -> Option<(Vec<Event>, Vec<Step>)> {
        // Below `CLUSTER_VERSION` 8 the boundary completes through the
        // ordinary path, exactly as the previous release did.
        if !self.adhoc_tool_boundaries {
            return None;
        }
        let interrupting = self
            .element_kind(instance_key, element_id)?
            .boundary_interrupting()?;
        let instance = self.state.instances.get(&instance_key)?;
        let adhoc = instance.adhoc_instances.get(&container_key)?;
        // The scope must be the container's inner instance, not some nested
        // token scope that happens to sit two levels below an ad-hoc record.
        if !self
            .element_id_of_instance(instance_key, inner_key)
            .is_some_and(|id| id.ends_with(super::ADHOC_INNER_INSTANCE_ID_POSTFIX))
        {
            return None;
        }
        if interrupting {
            // The interrupted tool: the newest dead (terminated) member minted
            // before this inner instance. A tool child is minted before its own
            // inner instance, and every other tool's child is minted either
            // before its tool's earlier inner instance or after this one, so
            // this resolves uniquely to the tool this inner instance wraps.
            let members: Vec<Key> = adhoc.active.iter().copied().collect();
            let live: Vec<bool> = members
                .iter()
                .map(|k| instance.active.contains_key(k))
                .collect();
            let dead = super::adhoc_tool_boundary::interrupted_tool(&members, &live, inner_key)
                .and_then(|i| members.get(i).copied())?;
            let (more, mut steps) = self.complete_adhoc_tool(
                instance_key,
                element_instance_key,
                element_id.to_string(),
                container_key,
                inner_key,
                None,
            );
            // An incident that defers THIS boundary's own completion must not
            // release the dead tool yet: resolution re-drives this completion.
            // A container-level agent-job incident (the re-emitted agent job's
            // type / retries failed to resolve) is raised AFTER the path
            // completed; its resolution only re-mints the agent job, so the
            // dead tool must be released now or no later turn can drain it
            // (#632 review).
            let blocking_incident = more.iter().any(|e| {
                matches!(
                    e,
                    Event::IncidentRaised { redrive, .. }
                        if !matches!(redrive, Some(state::IoMappingRedrive::AdHocAgentJob))
                )
            });
            // A path that continues into replacement tools releases the dead
            // tool only AFTER they join the active set (queued behind their
            // activations), so a sibling boundary completing in the same
            // command never sees the container drained (#632 review). A leaf
            // (or a completing container) releases it now, ahead of the
            // completion events, as before.
            let continues = steps
                .iter()
                .any(|s| matches!(s, Step::ActivateAdHocTool { .. }));
            // A sibling non-interrupting boundary still parked in this inner
            // instance keeps the path (and so the dead tool) outstanding; its
            // own completion releases the tool (#632 review).
            let path_pending =
                self.adhoc_inner_path_pending(instance_key, inner_key, element_instance_key);
            match super::adhoc_tool_boundary::dead_tool_release(
                blocking_incident,
                path_pending,
                continues,
            ) {
                super::adhoc_tool_boundary::DeadToolRelease::Retain => {
                    return Some((more, steps));
                }
                super::adhoc_tool_boundary::DeadToolRelease::AfterReplacements => {
                    steps.push(Step::ReleaseAdHocTool {
                        instance_key,
                        container_key,
                        child_key: dead,
                    });
                    return Some((more, steps));
                }
                super::adhoc_tool_boundary::DeadToolRelease::Now => {}
            }
            let mut events = vec![Event::AdHocToolCompleted {
                instance_key,
                container_key,
                child_key: dead,
                output: None,
            }];
            events.extend(more);
            return Some((events, steps));
        }
        let container_element_id = adhoc.element_id.clone();
        // The host tool, when it already completed while this boundary was
        // parked (#632 review): it stays in the active set as a dead member
        // whose `#innerInstance` is this one, so the path is still counted.
        let members: Vec<Key> = adhoc.active.iter().copied().collect();
        let live: Vec<bool> = members
            .iter()
            .map(|k| instance.active.contains_key(k))
            .collect();
        let retained_host =
            super::adhoc_tool_boundary::interrupted_tool(&members, &live, inner_key)
                .and_then(|i| members.get(i).copied())
                .filter(|host| {
                    self.adhoc_dead_member_inner(instance_key, container_key, *host)
                        == Some(inner_key)
                });
        // This boundary drains the path only when nothing else still runs in
        // the inner instance (another parked boundary keeps it).
        let release_host = retained_host.filter(|_| {
            !self.adhoc_inner_path_pending(instance_key, inner_key, element_instance_key)
        });
        let targets = self.adhoc_inner_flow_targets(
            instance_key,
            &container_element_id,
            element_id,
            element_instance_key,
        );
        let mut events = vec![
            Event::ElementCompleting {
                instance_key,
                element_instance_key,
                element_id: element_id.to_string(),
            },
            Event::ElementCompleted {
                instance_key,
                element_instance_key,
                element_id: element_id.to_string(),
                ended_at: 0,
            },
        ];
        // The spawned paths join the active set IN THIS STEP's batch (activated
        // inline, not queued as `Step::ActivateAdHocTool`): a sibling
        // interrupting boundary on the same tool, completing later in the same
        // command, must see them as outstanding work rather than a drained
        // container (#632 review — a queued activation is invisible to the
        // drain check). Activation reads only the container scope and the
        // catalog, neither of which this boundary's completion touches.
        // Path-local variables (a seeded `result` the completed tool captured
        // locally, or a script tool's local result copy) live in the completing
        // tool's scope, which this hand-off tears down. Carry them into each
        // follow-up's seed — one fresh copy per target, so parallel follow-ups
        // never share a scope (#2906).
        // A boundary path carries the inner instance's seed: the interrupted
        // (or still-running) tool's task-local scope never reaches it.
        // The boundary's trigger payload is LOCAL to it and, without output
        // mappings, propagates to the flow scope: a seeded name it carries
        // takes the payload's value, or the handler would be seeded with the
        // stale original and shadow the update (#2906).
        let payload_scope = (!self
            .process_of_instance(instance_key)
            .and_then(|p| p.element(element_id))
            .is_some_and(|e| !e.io.outputs.is_empty()))
        .then_some((
            container_element_id.as_str(),
            element_id,
            element_instance_key,
        ));
        let path_locals = self.adhoc_handoff_path_locals(
            instance_key,
            container_key,
            inner_key,
            payload_scope,
            None,
        );
        let path_root = self.adhoc_path_root(instance_key, container_key, inner_key);
        let mut followups = Vec::new();
        for (target, flow_id) in targets {
            events.push(Event::SequenceFlowTaken {
                instance_key,
                from: element_id.to_string(),
                to: target.clone(),
                flow_id,
            });
            let (more, steps) = self.activate_adhoc_tool(
                instance_key,
                container_key,
                target,
                path_locals.clone(),
                path_root,
                &events,
            );
            events.extend(more);
            followups.extend(steps);
        }
        let Some(host) = release_host else {
            return Some((events, followups));
        };
        // The parked boundary was the last of the retained host's path: tear
        // down the inner instance and release the host. Any spawned path
        // joined the active set in this batch, ahead of the release, so the
        // container drains only when nothing was spawned.
        // A spawned path whose activation FAILED (e.g. an unresolvable job
        // type) parks a container incident instead of `AdHocToolActivated`;
        // that buffered, not-yet-applied incident is outstanding work too, so
        // it must also keep the container from draining (#632 review).
        let spawned = events.iter().any(|e| match e {
            Event::AdHocToolActivated { .. } => true,
            Event::IncidentRaised {
                element_instance_key,
                ..
            } => *element_instance_key == container_key,
            _ => false,
        });
        events.extend(self.adhoc_inner_instance_teardown(instance_key, inner_key));
        events.push(Event::AdHocToolCompleted {
            instance_key,
            container_key,
            child_key: host,
            output: None,
        });
        if spawned {
            return Some((events, followups));
        }
        let others = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .map_or(0, |a| a.active.len().saturating_sub(1));
        match self.adhoc_completion_after_tool(
            instance_key,
            container_key,
            &container_element_id,
            &BTreeMap::new(),
            others,
        ) {
            Err(failure) => {
                // Park this boundary's completion; resolution re-drives it.
                return Some(self.adhoc_tool_completion_incident(
                    instance_key,
                    element_instance_key,
                    element_id.to_string(),
                    None,
                    failure,
                ));
            }
            Ok(AdHocPostTool::Complete { cancel }) => {
                followups.push(Step::CompleteAdHoc {
                    instance_key,
                    container_key,
                    cancel,
                });
                return Some((events, followups));
            }
            Ok(AdHocPostTool::Defer { fulfilled_event }) => {
                events.extend(fulfilled_event.map(|e| *e));
                return Some((events, followups));
            }
            Ok(AdHocPostTool::Continue) => {}
        }
        if others == 0 {
            let (more, steps) =
                self.adhoc_path_drained(instance_key, container_key, &container_element_id);
            events.extend(more);
            followups.extend(steps);
        }
        Some((events, followups))
    }

    /// Whether an element instance other than `exclude` is still pending
    /// (active) directly in the ad-hoc `#innerInstance` `inner_key` (#632
    /// review): a fired non-interrupting tool boundary parked there (e.g. on
    /// `STEP_BUDGET_EXCEEDED`) keeps the execution path outstanding. Always
    /// `false` below `CLUSTER_VERSION` 8 (no tool boundaries).
    fn adhoc_inner_path_pending(&self, instance_key: Key, inner_key: Key, exclude: Key) -> bool {
        if !self.adhoc_tool_boundaries {
            return false;
        }
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return false;
        };
        instance
            .scopes
            .iter()
            .any(|(k, p)| *p == inner_key && *k != exclude && instance.active.contains_key(k))
    }

    /// Drops `child_key` from the container's active set without output
    /// ([`Step::ReleaseAdHocTool`], #632). A no-op when the container or the
    /// member is already gone.
    pub(super) fn release_adhoc_tool(
        &self,
        instance_key: Key,
        container_key: Key,
        child_key: Key,
    ) -> Vec<Event> {
        let member = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .is_some_and(|a| a.active.contains(&child_key));
        if !member {
            return Vec::new();
        }
        vec![Event::AdHocToolCompleted {
            instance_key,
            container_key,
            child_key,
            output: None,
        }]
    }

    /// A completing tool's output-mapping projection (ADR 0023 seam 4), sourced
    /// from the container catalog (the pruned tool has no element entry, so
    /// `io_outputs` cannot see it) and evaluated in the child's still-resident
    /// local scope. A call-activity tool's projection was already evaluated
    /// once (#1159) and is used verbatim — re-evaluating it against the seeded
    /// child scope would double-apply chained mappings. A mapping that fails to
    /// evaluate yields the tool's incident (#939); resolution re-drives the
    /// completion.
    fn adhoc_tool_output_updates(
        &mut self,
        instance_key: Key,
        child_eik: Key,
        container_element_id: &str,
        tool_element_id: &str,
        precomputed_output: Option<BTreeMap<String, Value>>,
    ) -> Result<BTreeMap<String, Value>, Box<Event>> {
        if let Some(updates) = precomputed_output {
            return Ok(updates);
        }
        let outputs = self
            .adhoc_tool_io(instance_key, container_element_id, tool_element_id)
            .outputs;
        if outputs.is_empty() {
            return Ok(BTreeMap::new());
        }
        let vars = self.variables_for_element(instance_key, child_eik);
        self.eval_io_mappings_in(&vars, &outputs)
            .map_err(|failure| {
                Box::new(self.io_mapping_incident(
                    instance_key,
                    child_eik,
                    tool_element_id.to_string(),
                    failure,
                    state::IoMappingRedrive::Completion,
                ))
            })
    }

    pub(super) fn complete_adhoc_tool(
        &mut self,
        instance_key: Key,
        child_eik: Key,
        element_id: String,
        container_key: Key,
        inner_key: Key,
        // The tool's output projection, ALREADY evaluated once against the real
        // completion scope (issue #1159): the call-activity tool bridge
        // (`complete_adhoc_call_activity_tool`) projects the output mapping against
        // the child process's produced variables and passes the result here so
        // this leaf does NOT re-evaluate it. Re-evaluating against the seeded child
        // scope would double-apply chained mappings (`status -> intermediate` then
        // `intermediate -> toolCallResult`), breaking `eval_io_mappings_in`'s
        // single-pass semantics where every mapping reads the original view. An
        // ordinary (single-activity) tool passes `None` and the mapping is
        // evaluated here as before.
        precomputed_output: Option<BTreeMap<String, Value>>,
    ) -> (Vec<Event>, Vec<Step>) {
        let tool_element_id = element_id;
        let (output_element, output_collection, active_now, container_element_id) = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        {
            Some(a) => (
                a.output_element.clone(),
                a.output_collection.clone(),
                a.active.len(),
                a.element_id.clone(),
            ),
            None => return (Vec::new(), Vec::new()),
        };
        // Issue #1154: an ad-hoc tool connected to a follow-up sibling by a
        // `bpmn:sequenceFlow` is NOT a leaf of its execution path — Camunda takes
        // that flow and runs the follow-up, re-emitting the container's agent job
        // only once the whole chain drains. So before treating this tool as a
        // path-completing leaf (append `outputElement`, evaluate the completion
        // condition, re-emit the agent job below), check for outgoing inner flows
        // and, when any are taken, continue the path instead.
        let chain_targets = self.adhoc_inner_flow_targets(
            instance_key,
            &container_element_id,
            &tool_element_id,
            child_eik,
        );
        if !chain_targets.is_empty() {
            return self.continue_adhoc_inner_flow(
                instance_key,
                child_eik,
                tool_element_id,
                container_key,
                inner_key,
                chain_targets,
                precomputed_output,
            );
        }
        // Collect this tool's output (evaluated in its local scope, which is still
        // resident — its `ElementCompleted` is deferred until the append is known
        // to be safe below) — an entry in the agent's accumulated
        // `outputCollection` memory.
        //
        // Zeebe `AdHocSubProcessOutputCollectionBehavior`: a failed
        // `outputElement` is an EXTRACT_VALUE_ERROR on the COMPLETING tool child
        // — never a silent `null` entry (#1398). Like the type guard below,
        // nothing is emitted but the incident, and resolution re-drives the
        // tool's completion (reusing a call-activity tool's single-pass output
        // projection, #1176).
        // Tool output mappings (ADR 0023 seam 4): project the tool's result into
        // the container scope (see `adhoc_tool_output_updates`). Under a marked
        // (`adhoc-script-tools-v1`) entry they are evaluated BEFORE
        // `outputElement`, which reads this projection (Zeebe, #2906). An
        // unmarked entry keeps the previous release's order and scope exactly —
        // `outputElement` reads the bare tool scope and the mappings are
        // evaluated after the type guard — so a mixed-version cluster applying
        // the same unmarked command reaches the same state (#2906 review).
        let precomputed_ref = precomputed_output.clone();
        let applied = self.adhoc_applied_outputs(
            instance_key,
            child_eik,
            (&container_element_id, &tool_element_id),
        );
        let already_applied = applied.is_some();
        let no_updates = BTreeMap::new();
        let precomputed_output = applied.or(precomputed_output);
        let overlay_outputs = self.adhoc_script_tools;
        let mut early_updates: Option<BTreeMap<String, Value>> = None;
        if overlay_outputs {
            match self.adhoc_tool_output_updates(
                instance_key,
                child_eik,
                &container_element_id,
                &tool_element_id,
                precomputed_output.clone(),
            ) {
                Ok(updates) => early_updates = Some(updates),
                Err(event) => return (vec![*event], Vec::new()),
            }
        }
        let output = match output_element.as_deref() {
            None => None,
            Some(expr) => {
                // `outputElement` is evaluated on the `#innerInstance` AFTER the
                // tool's output mappings merged into it (Zeebe), so it reads the
                // single-pass projection, not the pre-mapping tool scope (#2906).
                // Only the variables the expression names (#3562): the full view
                // would deep-copy the container's growing `outputCollection`
                // on every completion, making a turn's drain quadratic.
                let names = crate::feel::referenced_variables(expr);
                let mut vars = self.variables_for_element_named(instance_key, child_eik, &names);
                if let (Some(updates), Some(_)) = (&early_updates, &precomputed_ref) {
                    // A call-activity bridge already projected the child's
                    // result into this view (#1159): apply ONLY the mapped
                    // output paths over it, never the stale seed (#2906).
                    let io =
                        self.adhoc_tool_io(instance_key, &container_element_id, &tool_element_id);
                    for (k, v) in updates {
                        if !vars.contains_key(k) {
                            vars.insert(k.clone(), v.clone());
                        }
                    }
                    Self::overlay_mapped_output_paths(&mut vars, &io.outputs, updates);
                } else if early_updates.as_ref().is_some_and(BTreeMap::is_empty) {
                    // No output mappings: read exactly what the hand-off would
                    // carry (the same path-value rules), so a task-local input
                    // binding's value dies with the task (#2906).
                    vars.extend(self.adhoc_handoff_path_locals(
                        instance_key,
                        container_key,
                        inner_key,
                        Some((&container_element_id, &tool_element_id, child_eik)),
                        None,
                    ));
                } else if let Some(updates) = &early_updates {
                    // A path-seeded root reads exactly what the hand-off would
                    // carry: its seed with ONLY the mapped target paths applied
                    // (task-local input siblings never reach the inner
                    // instance). Any other projected root overlays whole.
                    let seed = self
                        .state
                        .instances
                        .get(&instance_key)
                        .and_then(|i| i.adhoc_instances.get(&container_key))
                        .and_then(|a| a.path_seeds.get(&inner_key))
                        .cloned()
                        .unwrap_or_default();
                    let mut seeded = seed.clone();
                    if !updates.is_empty() {
                        let io = self.adhoc_tool_io(
                            instance_key,
                            &container_element_id,
                            &tool_element_id,
                        );
                        Self::overlay_mapped_output_paths(&mut seeded, &io.outputs, updates);
                    }
                    for (k, v) in updates {
                        if !seed.contains_key(k) {
                            vars.insert(k.clone(), v.clone());
                        }
                    }
                    if !updates.is_empty() {
                        vars.extend(seeded);
                    }
                }
                match expression::evaluate_collection_element(expr, &vars) {
                    Ok(evaluated) => Some(evaluated.value),
                    Err(failure) => {
                        return self.adhoc_tool_completion_incident(
                            instance_key,
                            child_eik,
                            tool_element_id,
                            precomputed_ref.as_ref(),
                            failure,
                        );
                    }
                }
            }
        };
        // Type guard (Zeebe `AdHocSubProcessOutputCollectionBehavior`): the
        // `outputCollection` target must be an array to append to. It is seeded to
        // `[]` on activation, so a non-array here means an input mapping (or the
        // agent) overwrote it with the wrong type. Read the container's *local*
        // binding directly (it is seeded/appended local to the container scope) —
        // no need to merge the whole visible variable chain.
        //
        // A MISSING binding is guarded too: a migration that renamed the
        // container's `outputCollection` re-points `AdHocState.output_collection`
        // at the target name while the accumulated list stays under its source
        // name, so the target binding is absent until repaired. Appending anyway
        // would silently discard the tool's output and let the container publish
        // an empty list — so an absent binding is treated exactly like a
        // wrong-typed one (#1630 review).
        //
        // On a type mismatch or a missing binding, DEFER the tool's completion
        // for full Zeebe parity (retry-on-resolve): park an EXTRACT_VALUE_ERROR
        // incident on the TOOL child and return WITHOUT emitting any completion
        // event. The child stays in the container's `active` set with its local
        // scope intact, so resolving the incident re-drives `Step::Complete` for
        // this child (see `ResolveIncident` → `ExpressionEvaluation`) and
        // re-attempts the append once the target has been corrected — nothing is
        // discarded.
        if output.is_some() {
            if let Some(name) = &output_collection {
                let current = self
                    .state
                    .instances
                    .get(&instance_key)
                    .and_then(|i| i.scope_variables.get(&container_key))
                    .and_then(|m| m.get(name))
                    // Only the binding's shape is needed: never clone the
                    // growing list itself, which made each append O(list) (#3562).
                    .map(|v| matches!(v, Value::List(_)));
                let unappendable = match current {
                    // Absent binding (e.g. a renamed collection not yet repaired).
                    None => true,
                    // Present but not an array.
                    Some(is_list) => !is_list,
                };
                if unappendable {
                    let incident_key = self.mint_key();
                    let reason = match &current {
                        None => format!(
                            "the output collection '{name}' of ad-hoc sub-process \
                             '{container_element_id}' is not defined: expected an array"
                        ),
                        Some(_) => format!(
                            "the output collection '{name}' of ad-hoc sub-process \
                             '{container_element_id}' has the wrong type: expected an array"
                        ),
                    };
                    // Preserve the tool's single-pass output projection on the
                    // redrive when it is a call-activity tool (#1176): the projection
                    // was already evaluated once by `complete_adhoc_call_activity_tool`
                    // against the child process's produced variables. A plain
                    // `Step::Complete` redrive would re-enter `complete_adhoc_tool`
                    // with `precomputed_output = None` and re-evaluate the tool's
                    // (possibly chained) output mappings against the seeded child
                    // scope — the double-eval PR #1171 fixed on the clean path.
                    // Carrying the projection lets the resolve reuse it verbatim. An
                    // ordinary (single-activity) tool has `None` here: its output
                    // re-evaluates idempotently against its own unmutated child scope,
                    // so it keeps the plain `redrive: None` → `Step::Complete` path.
                    let redrive = precomputed_ref.clone().map(|precomputed_output| {
                        state::IoMappingRedrive::AdHocToolOutputCollection { precomputed_output }
                    });
                    return (
                        vec![Event::IncidentRaised {
                            incident_key,
                            instance_key,
                            element_instance_key: child_eik,
                            element_id: tool_element_id,
                            kind: state::IncidentKind::ExpressionEvaluation,
                            redrive,
                            reason,
                            job_key: None,
                            created_at: self.now,
                        }],
                        Vec::new(),
                    );
                }
            }
        }
        let output_updates = match early_updates {
            Some(updates) => updates,
            None => match self.adhoc_tool_output_updates(
                instance_key,
                child_eik,
                &container_element_id,
                &tool_element_id,
                precomputed_output,
            ) {
                Ok(updates) => updates,
                Err(event) => return (vec![*event], Vec::new()),
            },
        };
        // The append is safe — complete the child now. `ElementCompleted` tears
        // its scope down when the caller applies these events, so any read of the
        // child scope (output mappings / completion condition below) must precede
        // that application (it does — events are batched, state is read live).
        //
        // The tool's dedicated inner instance (gap #9) completes WITH the child
        // (Zeebe `AdHocSubProcessInnerInstanceProcessor.afterExecutionPath
        // Completed`) so the read-model element-instance tree leaves nothing
        // dangling once the tool drains. This teardown is emitted here — after the
        // type guard — not at the top, so a deferred (incident-parked) tool keeps
        // its inner wrapper alive for the retry-on-resolve re-drive.
        let mut events =
            self.adhoc_tool_completed_events(instance_key, child_eik, &tool_element_id);
        events.extend(self.adhoc_tool_compensation_subscriptions(
            instance_key,
            child_eik,
            &tool_element_id,
            container_key,
            inner_key,
        ));
        // An embedded-subProcess tool's scope opened on activation (arming its
        // event sub-processes, #1555); completing the tool disarms them, exactly
        // like a drained sub-process's sweep does. Emitted before the scope's
        // `ElementCompleted` applies (events are batched, state read live).
        events.extend(self.disarm_event_subprocess_events(instance_key, child_eik));
        // A tool's own boundary events (#632) disarm as it completes normally.
        if self.adhoc_tool_boundaries {
            events.extend(self.disarm_boundaries_on(child_eik));
        }
        // A non-interrupting boundary of this tool parked in the same
        // `#innerInstance` (#632 review, e.g. on `STEP_BUDGET_EXCEEDED`) still
        // needs that inner instance to route its handler, and its path is
        // outstanding work. Keep the wrapper alive and keep the tool in the
        // active set as a dead member (its output is appended keyed by the
        // inner instance, a non-member); the boundary's completion releases
        // both once it drains.
        let path_pending = self.adhoc_inner_path_pending(instance_key, inner_key, child_eik);
        if path_pending {
            let has_outputs = !self
                .adhoc_tool_io(instance_key, &container_element_id, &tool_element_id)
                .outputs
                .is_empty();
            events.extend(self.adhoc_persist_host_seed(
                instance_key,
                container_key,
                inner_key,
                (&container_element_id, &tool_element_id, child_eik),
                has_outputs.then_some(&output_updates),
            ));
        } else {
            events.extend(self.adhoc_inner_instance_teardown(instance_key, inner_key));
        }
        events.push(Event::AdHocToolCompleted {
            instance_key,
            container_key,
            child_key: if path_pending { inner_key } else { child_eik },
            output,
        });
        if !already_applied && !output_updates.is_empty() {
            events.extend(self.propagated_updates(
                instance_key,
                container_key,
                output_updates.clone(),
                false,
                &events,
            ));
        }
        // Completion condition (ADR 0023 seam 4): a declared `<completionCondition>`
        // is evaluated after each tool completes, against the container scope
        // overlaid with the output mappings just projected into it. `active_now`
        // still counts this child (its removal above is not yet applied), so the
        // last tool of the turn is the one leaving one active. A retained
        // (path-pending) tool still counts.
        let others = if path_pending {
            active_now
        } else {
            active_now.saturating_sub(1)
        };
        match self.adhoc_completion_after_tool(
            instance_key,
            container_key,
            &container_element_id,
            // Applied mappings are in the scope already, and may have been
            // overwritten there while the `end` listeners ran.
            if already_applied {
                &no_updates
            } else {
                &output_updates
            },
            others,
        ) {
            Err(failure) => {
                return self.adhoc_tool_completion_incident(
                    instance_key,
                    child_eik,
                    tool_element_id,
                    precomputed_ref.as_ref(),
                    failure,
                );
            }
            Ok(AdHocPostTool::Complete { cancel }) => {
                return (
                    events,
                    vec![Step::CompleteAdHoc {
                        instance_key,
                        container_key,
                        cancel,
                    }],
                );
            }
            Ok(AdHocPostTool::Defer { fulfilled_event }) => {
                if let Some(event) = fulfilled_event {
                    events.push(*event);
                }
                return (events, Vec::new());
            }
            Ok(AdHocPostTool::Continue) => {}
        }
        if others == 0 {
            let (more, steps) =
                self.adhoc_path_drained(instance_key, container_key, &container_element_id);
            events.extend(more);
            return (events, steps);
        }
        (events, Vec::new())
    }

    /// Every tool path of the container's turn has drained (#632 review: shared
    /// by a tool's leaf completion and a parked non-interrupting boundary's
    /// late completion): park behind a container incident, complete a
    /// declarative container, or re-emit the agent job for the next turn.
    fn adhoc_path_drained(
        &mut self,
        instance_key: Key,
        container_key: Key,
        container_element_id: &str,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut events = Vec::new();
        // A sibling tool whose activation failed before its child was created
        // (#1390) never entered the active set, so the set can drain while
        // its incident parks on the container. Do NOT treat that as "the
        // turn drained": re-emitting the agent job (or completing a
        // declarative container) would let the agent complete the container
        // — or complete it directly — out from under the parked retry,
        // destroying the state its `AdHocToolJobType` redrive needs. Park
        // until the incident is resolved; resolution re-drives the tool.
        if self.adhoc_container_blocked_by_incident(instance_key, container_key) {
            return (events, Vec::new());
        }
        // The declarative (BPMN_TASK) variant activates its collection once
        // and completes when those elements drain — there is no agent to
        // re-emit a job for (ADR 0023 v1.1). The agentic (JOB_WORKER) variant
        // re-emits its job so the agent decides the next turn.
        let declarative = self
            .adhoc_def_of(instance_key, container_element_id)
            .map(|d| d.impl_type == crate::model::AdHocImplementationType::BpmnTask)
            .unwrap_or(false);
        // A container already completing (its `end` listeners are open, or
        // finished while a late tool ran) asks its agent for no further turn:
        // the drain completes it again (#633, #4779).
        if self.adhoc_drained_step(instance_key, container_key, declarative)
            == DrainedStep::Complete
        {
            return (
                events,
                vec![Step::CompleteAdHoc {
                    instance_key,
                    container_key,
                    cancel: false,
                }],
            );
        }
        // Every tool this turn has drained: re-emit the agent job so the agent
        // inspects the accumulated results and decides the next turn (activate
        // more tools, or signal completion).
        events.push(Event::AdHocIterated {
            instance_key,
            container_key,
        });
        events.extend(self.adhoc_agent_job_events(
            instance_key,
            container_key,
            container_element_id.to_string(),
        ));
        (events, Vec::new())
    }

    /// Continues an ad-hoc "structured sequence" (issue #1154): a completing tool
    /// that has one or more taken outgoing inner flows is not a leaf of its
    /// execution path, so instead of completing the path (append `outputElement`,
    /// re-emit the agent job) this completes the tool + its inner instance,
    /// projects the tool's output mappings into the container scope so the
    /// follow-up can read them, drops the tool from the active set WITHOUT
    /// appending to `outputCollection` (the leaf appends the path's result), and
    /// activates each follow-up sibling as a fresh tool child of the container.
    /// The container's `<completionCondition>` is still evaluated on this
    /// hand-off (via [`Self::adhoc_completion_after_tool`], shared with the leaf
    /// path): if it triggers completion the sub-process ends now and the
    /// follow-up sibling(s) are NOT activated. Otherwise the container's agent
    /// job is NOT re-emitted mid-chain — the just-completed tool is dropped from
    /// the active set and its follow-up sibling(s) activated in its place, so the
    /// chain simply keeps draining. The agent job is re-emitted only once the
    /// whole chain drains to a leaf (a tool with no taken outgoing inner flow).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn continue_adhoc_inner_flow(
        &mut self,
        instance_key: Key,
        child_eik: Key,
        tool_element_id: String,
        container_key: Key,
        inner_key: Key,
        targets: Vec<(String, Option<String>)>,
        // The tool's output projection, ALREADY evaluated once against the real
        // completion scope (issue #1159) — carried through from
        // `complete_adhoc_tool` for a `callActivity` tool whose result was
        // projected by the bridge (`complete_adhoc_call_activity_tool`). A tool
        // that chains into a follow-up sibling is not a leaf, but its output
        // mappings must STILL project single-pass: re-evaluating them here against
        // the seeded child scope would double-apply chained mappings
        // (`summary -> summaryCopy` then `summaryCopy -> toolCallResult`), exactly
        // the divergence the leaf path guards against. `Some` ⇒ use verbatim;
        // an ordinary tool passes `None` and the mapping is evaluated here.
        precomputed_output: Option<BTreeMap<String, Value>>,
    ) -> (Vec<Event>, Vec<Step>) {
        // Resolve the container's identity and its active count from live state.
        // The caller already early-returns when this lookup is absent, but resolve
        // it safely here too: an empty `element_id` fallback would make
        // `adhoc_tool_io` / the completion condition read IO mappings under the
        // wrong container id and continue the chain with missing projections, so a
        // genuinely missing container returns early (no events) instead. `active`
        // still counts this completing tool (its removal is not yet applied).
        let (container_element_id, active_now) = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        {
            Some(a) => (a.element_id.clone(), a.active.len()),
            None => return (Vec::new(), Vec::new()),
        };
        let mut events =
            self.adhoc_tool_completed_events(instance_key, child_eik, &tool_element_id);
        events.extend(self.adhoc_tool_compensation_subscriptions(
            instance_key,
            child_eik,
            &tool_element_id,
            container_key,
            inner_key,
        ));
        // An embedded-subProcess tool's event sub-processes (#1555) disarm as
        // its scope completes, exactly like the leaf path in
        // `complete_adhoc_tool`.
        events.extend(self.disarm_event_subprocess_events(instance_key, child_eik));
        // A tool's own boundary events (#632) disarm as it completes normally.
        if self.adhoc_tool_boundaries {
            events.extend(self.disarm_boundaries_on(child_eik));
        }
        // Tear down the tool's dedicated inner-instance wrapper (only when its id
        // resolves — see `adhoc_inner_instance_teardown`) — unless a parked
        // non-interrupting boundary of this tool still runs in it (#632
        // review): then the wrapper and the tool's active-set membership stay
        // until that boundary drains, exactly like the leaf path.
        let path_pending = self.adhoc_inner_path_pending(instance_key, inner_key, child_eik);
        if !path_pending {
            events.extend(self.adhoc_inner_instance_teardown(instance_key, inner_key));
            events.push(
                // An intermediate node of a chained path is not a path completion, so
                // `output` is `None`: nothing is appended to `outputCollection` (the
                // leaf appends the path's result). This event drops the tool from the
                // container's active set.
                Event::AdHocToolCompleted {
                    instance_key,
                    container_key,
                    child_key: child_eik,
                    output: None,
                },
            );
        }
        // Tool output mappings (ADR 0023 seam 4) still project the tool's result
        // into the container scope so the follow-up can read it — evaluated in the
        // child's local scope while it is still resident (its `ElementCompleted`
        // above tears the scope down only when the caller applies these events).
        // Kept for a completion-condition incident's redrive (#1398).
        // Whether the tool projects its result through output mappings (a
        // call-activity tool always does, via its bridge): decides what the
        // hand-off carries on the inner instance (#2906).
        //
        // A call-activity bridge always supplies `precomputed_output`, even when
        // the tool declares no output mappings (`Some(empty)`), so that alone
        // does not mean "explicit output mappings" (#2981). An unmapped
        // call-activity tool with `propagateAllChildVariables=true` propagated
        // the child's values into the nearest scope defining each name — for a
        // seeded name, the inner instance — and the bridge wrote them into the
        // tool scope, so the hand-off reads them there like any unmapped tool.
        // With propagation off, nothing crossed back: the seed is carried as-is
        // (the empty projection overlays nothing).
        let explicit_outputs = !self
            .adhoc_tool_io(instance_key, &container_element_id, &tool_element_id)
            .outputs
            .is_empty();
        let has_outputs = super::equal_write::handoff_has_outputs(
            explicit_outputs,
            precomputed_output.is_some(),
            self.adhoc_tool_propagates_all_child(
                instance_key,
                &container_element_id,
                &tool_element_id,
            ),
        );
        let precomputed_ref = precomputed_output.clone();
        let applied = self.adhoc_applied_outputs(
            instance_key,
            child_eik,
            (&container_element_id, &tool_element_id),
        );
        let already_applied = applied.is_some();
        let no_updates = BTreeMap::new();
        let output_updates = match applied.or(precomputed_output) {
            // Call-activity tool bridge (#1159): the output mapping was already
            // projected ONCE against the child's real produced variables. Use it
            // verbatim — re-evaluating it here against the seeded child scope would
            // double-apply chained mappings, so a chained-flow hand-off must
            // preserve single-pass semantics exactly like the leaf path.
            Some(updates) => updates,
            None => {
                let outputs = self
                    .adhoc_tool_io(instance_key, &container_element_id, &tool_element_id)
                    .outputs;
                if outputs.is_empty() {
                    BTreeMap::new()
                } else {
                    let vars = self.variables_for_element(instance_key, child_eik);
                    match self.eval_io_mappings_in(&vars, &outputs) {
                        Ok(updates) => updates,
                        Err(failure) => {
                            // A failing tool output mapping halts the tool with an incident
                            // rather than continuing the chain with a silently-unset output
                            // (#939); resolution re-drives its completion, re-evaluating the
                            // chain.
                            let event = self.io_mapping_incident(
                                instance_key,
                                child_eik,
                                tool_element_id,
                                failure,
                                state::IoMappingRedrive::Completion,
                            );
                            return (vec![event], Vec::new());
                        }
                    }
                }
            }
        };
        if !already_applied && !output_updates.is_empty() {
            events.extend(self.propagated_updates(
                instance_key,
                container_key,
                output_updates.clone(),
                false,
                &events,
            ));
        }
        // Completion condition (ADR 0023 seam 4) is evaluated after EVERY tool
        // completes — the mid-chain hand-off is no exception. If the container's
        // `<completionCondition>` (or a previously latched fulfilment) triggers
        // completion now, the sub-process is ending: short-circuit and complete it
        // rather than activating the follow-up sibling(s), which would spawn fresh
        // tools into a container that is already completing. A retained
        // (path-pending) tool still counts.
        // A parked non-interrupting boundary still runs in this inner
        // instance: it resumes with the host's updated seed, not the original
        // (#2980). Persisted BEFORE the completion
        // condition: a deferred container still tears the host's scope down.
        if path_pending {
            events.extend(self.adhoc_persist_host_seed(
                instance_key,
                container_key,
                inner_key,
                (&container_element_id, &tool_element_id, child_eik),
                has_outputs.then_some(&output_updates),
            ));
        }
        let others = if path_pending {
            active_now
        } else {
            active_now.saturating_sub(1)
        };
        match self.adhoc_completion_after_tool(
            instance_key,
            container_key,
            &container_element_id,
            // Applied mappings are in the scope already, and may have been
            // overwritten there while the `end` listeners ran.
            if already_applied {
                &no_updates
            } else {
                &output_updates
            },
            others,
        ) {
            Err(failure) => {
                return self.adhoc_tool_completion_incident(
                    instance_key,
                    child_eik,
                    tool_element_id,
                    precomputed_ref.as_ref(),
                    failure,
                );
            }
            Ok(AdHocPostTool::Complete { cancel }) => {
                return (
                    events,
                    vec![Step::CompleteAdHoc {
                        instance_key,
                        container_key,
                        cancel,
                    }],
                );
            }
            Ok(AdHocPostTool::Defer { fulfilled_event }) => {
                if let Some(event) = fulfilled_event {
                    events.push(*event);
                }
                return (events, Vec::new());
            }
            Ok(AdHocPostTool::Continue) => {}
        }
        // Path-local variables (a seeded `result` the completed tool captured
        // locally, or a script tool's local result copy) live in the completing
        // tool's scope, which this hand-off tears down. Carry them into each
        // follow-up's seed — one fresh copy per target, so parallel follow-ups
        // never share a scope (#2906).
        let path_locals = self.adhoc_handoff_path_locals(
            instance_key,
            container_key,
            inner_key,
            Some((&container_element_id, &tool_element_id, child_eik)),
            has_outputs.then_some(&output_updates),
        );
        // Take each outgoing inner flow and activate its target as a fresh tool
        // child of the container, continuing the execution path.
        let path_root = self.adhoc_path_root(instance_key, container_key, inner_key);
        let mut followups = Vec::new();
        for (target, flow_id) in targets {
            events.push(Event::SequenceFlowTaken {
                instance_key,
                from: tool_element_id.clone(),
                to: target.clone(),
                flow_id,
            });
            followups.push(Step::ActivateAdHocTool {
                instance_key,
                container_key,
                element_id: target,
                variables: path_locals.clone(),
                path_root,
            });
        }
        (events, followups)
    }

    /// Parks a COMPLETING ad-hoc tool child on the `EXTRACT_VALUE_ERROR` of
    /// its container's `outputElement` / `completionCondition` (#1398),
    /// emitting nothing else: resolution re-drives the tool's completion —
    /// reusing a call-activity tool's single-pass output projection (#1176),
    /// else a plain re-completion against its still-resident scope.
    pub(super) fn adhoc_tool_completion_incident(
        &mut self,
        instance_key: Key,
        child_eik: Key,
        tool_element_id: String,
        precomputed_output: Option<&BTreeMap<String, Value>>,
        failure: expression::Failure,
    ) -> (Vec<Event>, Vec<Step>) {
        let redrive = match precomputed_output {
            Some(precomputed_output) => state::IoMappingRedrive::AdHocToolOutputCollection {
                precomputed_output: precomputed_output.clone(),
            },
            None => state::IoMappingRedrive::Completion,
        };
        let event = self.expression_incident(
            instance_key,
            child_eik,
            tool_element_id,
            failure,
            Some(redrive),
        );
        (vec![event], Vec::new())
    }

    /// Builds the `JobCreated` event that (re-)emits an ad-hoc container's agent
    /// job on the container element instance, so the agent worker activates it to
    /// inspect accumulated tool results and drive the next turn.
    pub(super) fn adhoc_agent_job_events(
        &mut self,
        instance_key: Key,
        container_key: Key,
        container_element_id: String,
    ) -> Vec<Event> {
        let job_type =
            match self.adhoc_container_job_type(instance_key, container_key, &container_element_id)
            {
                Some(job_type) => job_type,
                None => return Vec::new(),
            };
        let container_vars = self.variables_for_element(instance_key, container_key);
        let retries_raw = self.retries_of(instance_key, &container_element_id);
        let props =
            self.resolve_job_props(&container_vars, &job_type, retries_raw.as_deref(), None);
        let JobProps {
            job_type,
            retries,
            priority,
        } = match props {
            Ok(props) => props,
            Err(reason) => {
                // #1390 / #1398: a failed container job-type / retries expression parks the
                // container on an EXTRACT_VALUE_ERROR incident — no agent job.
                // The `AdHocAgentJob` redrive re-mints ONLY the agent job on
                // resolution, preserving the container's collected results and
                // ad-hoc state (re-running its activation would reset them).
                return vec![self.expression_incident(
                    instance_key,
                    container_key,
                    container_element_id,
                    reason,
                    Some(state::IoMappingRedrive::AdHocAgentJob),
                )];
            }
        };
        // Tools activated from outside can drain while an agent job is open.
        let mut events = self.cancel_container_jobs(instance_key, container_key, false);
        let job_key = self.mint_key();
        events.push(Event::JobCreated {
            job_key,
            instance_key,
            element_instance_key: container_key,
            element_id: container_element_id,
            job_type,
            created_at: self.now,
            priority,
            retries,
            secret_provenance: Vec::new(),
        });
        events
    }

    /// Resolves the agent-job type of an ad-hoc container. A top-level container
    /// carries it on its executable `ServiceTask` element. A NESTED container
    /// (agent-of-agents, #631) is pruned from the executable graph, so its
    /// `taskDefinition` is not readable by element id; it is instead carried on
    /// the PARENT container's tool catalog as this tool's
    /// `AdHocToolKind::ServiceTask { job_type }`. Falls back to the catalog when
    /// the element graph has no entry.
    pub(super) fn adhoc_container_job_type(
        &self,
        instance_key: Key,
        container_key: Key,
        container_element_id: &str,
    ) -> Option<String> {
        if let Some(ElementKind::ServiceTask { job_type, .. }) =
            self.element_kind(instance_key, container_element_id)
        {
            return Some(job_type);
        }
        // Nested container: walk the element-instance tree (inner instance →
        // parent container) and read this tool's job type off the parent catalog.
        // Ancestors innermost-first: [inner instance, parent container, …].
        let parent = self
            .ancestor_element_instances(instance_key, container_key)
            .get(1)
            .copied()
            .unwrap_or(0);
        let parent_element_id = self.element_id_of_instance(instance_key, parent)?;
        self.adhoc_def_of(instance_key, &parent_element_id)?
            .tools
            .iter()
            .find(|t| t.element_id == container_element_id)
            .and_then(|t| match &t.kind {
                crate::model::AdHocToolKind::ServiceTask { job_type, .. } => Some(job_type.clone()),
                _ => None,
            })
    }

    /// The redrive seed for a failed ad-hoc tool activation
    /// ([`state::IoMappingRedrive::AdHocToolJobType`]) corrected by the
    /// operator's post-incident writes — the `SetVariables` written since the
    /// incident was raised, which Zeebe propagation lands in the nearest scope
    /// defining each name (the container scope, an ancestor, or the root).
    /// Without the correction a seed value that IS the failure (`=toolType`
    /// seeded `toolType = 42` by the agent) shadows the corrected variable
    /// forever: the retry re-applies the seed and fails again with no scope the
    /// operator could ever edit.
    ///
    /// The retry resolves against the container's CURRENT scope view, with the
    /// scope chain's binding of a name winning over the frozen seed. The
    /// activation view resolved a seed name to the seed (it shadowed every
    /// scope), so any current chain binding of a seed name post-dates the seed
    /// — it is the operator's correction channel, and it wins. A name the seed
    /// does not carry is left inherited (never copied into the tool's local
    /// scope), exactly as the original activation's view resolved it. This mirrors Zeebe, where resolving an
    /// incident re-evaluates the element against the current variables.
    pub(super) fn adhoc_tool_redrive_seed(
        &self,
        instance_key: Key,
        container_key: Key,
        seed: BTreeMap<String, Value>,
    ) -> BTreeMap<String, Value> {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return seed;
        };
        // Collect the scope chain's bindings NEAREST scope first (the same
        // resolution order the original activation's evaluation view used).
        let mut chain: Vec<&BTreeMap<String, Value>> = Vec::new();
        let mut cur = self.variable_scope_of(instance, container_key);
        loop {
            let scope_vars = if cur == 0 || cur == instance.key {
                Some(instance.variables.as_ref())
            } else {
                instance.scope_variables.get(&cur)
            };
            if let Some(vars) = scope_vars {
                chain.push(vars);
            }
            if cur == 0 || cur == instance.key {
                break;
            }
            // `scope_parents` records `0` for a scope hanging straight off the
            // root (the root is implicit); any unregistered key also ends the
            // walk at the root, which the next iteration visits.
            cur = instance.scope_parents.get(&cur).copied().unwrap_or(0);
        }
        // Merge, per name. The retry resolves against the container's CURRENT
        // scope view overlaid with the frozen seed — except that a seed value
        // which IS the failure (`=toolType` seeded `toolType = 42`) would
        // shadow the operator's correction forever, so the overlay inverts that
        // one precedence: the scope chain's current binding of a name wins over
        // the seed. The activation view resolved a seed name to the seed (it
        // shadowed every scope), so any current chain binding of a seed name
        // post-dates the seed — it is the operator's correction channel, and it
        // wins. Nearest scope wins when several scopes hold the name.
        // Only names the seed carries are overridden; names it does not carry
        // stay INHERITED (not copied into the tool's local scope), otherwise a
        // persisted local copy would shadow later writes to the enclosing scope
        // and an `outputElement` would read the stale local value.
        let mut merged = seed;
        for (name, value) in merged.iter_mut() {
            if let Some(current) = chain.iter().find_map(|vars| vars.get(name)) {
                *value = current.clone();
            }
        }
        merged
    }

    /// `JobCanceled` for the jobs still open on the container itself (its agent
    /// job, or an `end` listener), which would otherwise outlive it or run next
    /// to their replacement. As in Zeebe, a container has at most one: every
    /// place that mints a container job or completes the container calls this
    /// first (#633). A job whose completion led here is already terminal.
    ///
    /// [`cancels_container_job`] decides which; `cancel` says a cancel-remaining
    /// teardown asks. In all cases this must precede
    /// [`Self::resolve_incidents_on`], which would resurrect a failed job.
    fn cancel_container_jobs(
        &self,
        instance_key: Key,
        container_key: Key,
        cancel: bool,
    ) -> Vec<Event> {
        let tracked = self.adhoc_tracks_completion(instance_key, container_key);
        let after_cancel = self.adhoc_cancelled_end_listeners_active(instance_key, container_key);
        self.state
            .jobs_on(container_key)
            .filter(|j| {
                cancels_container_job(
                    tracked,
                    cancel,
                    after_cancel,
                    j.state.is_live(),
                    j.state == state::JobState::Failed,
                )
            })
            .map(|j| Event::JobCanceled {
                job_key: j.key,
                instance_key,
                canceled_at: self.now,
                deadline: None, // stamped centrally in `emit` (#1440)
            })
            .collect()
    }

    /// Whether the live container `container_key` completes only once nothing
    /// it started is outstanding, and leaves no job of its own behind. Always
    /// for a container that takes part in compensation (#633); for any other
    /// (#4779), once the host setting
    /// ([`Self::set_adhoc_completion_waits`]) or the partition's activation of
    /// [`ADHOC_COMPLETION_WAIT_CAPABILITY`] says so, or if it hosts an event
    /// sub-process (#4717).
    pub(super) fn adhoc_tracks_completion(&self, instance_key: Key, container_key: Key) -> bool {
        let compensation = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .and_then(|a| self.adhoc_def_ref(instance_key, &a.element_id))
            .is_some_and(|d| d.compensation);
        tracks_completion(
            self.adhoc_completion_wait_active(instance_key, container_key),
            compensation,
        )
    }

    /// Whether the container runs the completion wait (#4779): by this host's or
    /// partition's choice, or because it hosts an event sub-process (#4717) or
    /// is nested with `end` listeners (#4862). No release without the wait runs
    /// such a definition, so it needs no latch.
    fn adhoc_completion_wait_active(&self, instance_key: Key, container_key: Key) -> bool {
        self.adhoc_completion_waits
            || self
                .state
                .activated_capabilities
                .contains(ADHOC_COMPLETION_WAIT_CAPABILITY)
            || self.adhoc_hosts_event_subprocess(instance_key, container_key)
            || self.adhoc_uses_nested_end_listeners(instance_key, container_key)
    }

    /// Gathers the inputs of [`drained_step`]. An agent that ended its loop
    /// gets no further turn when a late tool drains (#633, #4779). Besides the
    /// recorded mark, an open `end` listener job says so: it needs no mark, so
    /// a completion that began before the partition activated the wait counts
    /// too, on every replica alike.
    fn adhoc_drained_step(
        &self,
        instance_key: Key,
        container_key: Key,
        declarative: bool,
    ) -> DrainedStep {
        let marked = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .is_some_and(|a| a.completing);
        let end_listener_open = self.adhoc_end_listener_open(container_key);
        drained_step(
            declarative,
            marked,
            self.adhoc_completion_wait_active(instance_key, container_key),
            end_listener_open,
        )
    }

    /// Records that a natural completion of the container was due but has to
    /// wait (#4779): every path that defers one returns this, so the intent
    /// survives until the last tool drains. Nothing when already recorded, or
    /// while the wait is not active (a previous release cannot decode it).
    fn adhoc_completion_deferred(&self, instance_key: Key, container_key: Key) -> Vec<Event> {
        let Some(adhoc) = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        else {
            return Vec::new();
        };
        if records_deferral(
            self.adhoc_completion_wait_active(instance_key, container_key),
            adhoc.completing,
        ) {
            vec![Event::AdHocCompletionDeferred {
                instance_key,
                container_key,
                cancelled: false,
            }]
        } else {
            Vec::new()
        }
    }

    /// `true` while an ACTIVE incident parks on this ad-hoc container element
    /// instance (e.g. a tool whose job-type expression failed before its child
    /// was created — #1390). Such a tool is outstanding work that never entered
    /// the container's `active` set, so natural advancement (re-emitting the
    /// agent job when the active set drains, or completing a declarative
    /// container) must not proceed while its incident is unresolved: a re-minted
    /// agent could complete the container out from under the parked retry, and
    /// completing the container destroys the state the retry needs.
    pub(super) fn adhoc_container_blocked_by_incident(
        &self,
        instance_key: Key,
        container_key: Key,
    ) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .map(|i| {
                i.incidents.iter().any(|k| {
                    self.state
                        .incidents
                        .get(k)
                        .map(|inc| {
                            inc.state == state::IncidentState::Active
                                && inc.element_instance_key == container_key
                        })
                        .unwrap_or(false)
                })
            })
            .unwrap_or(false)
    }

    /// Completes an ad-hoc container ([`Self::complete_adhoc_container_now`]).
    /// The natural completion of one that hosts an event sub-process is left to
    /// the drain sweep (#4717): completing disarms the triggers, so it must wait
    /// until each had its chance to fire (a condition that already holds, a
    /// buffered message, outputs just written) and no handler runs.
    pub(super) fn complete_adhoc_container(
        &mut self,
        instance_key: Key,
        container_key: Key,
        cancel: bool,
    ) -> (Vec<Event>, Vec<Step>) {
        if !cancel && self.adhoc_hosts_event_subprocess(instance_key, container_key) {
            self.drain_watch.note(instance_key, container_key);
            return (
                self.adhoc_completion_deferred(instance_key, container_key),
                Vec::new(),
            );
        }
        self.complete_adhoc_container_now(instance_key, container_key, cancel)
    }

    /// Completes an ad-hoc container (ADR 0023 seam 2): when `cancel`, cancels any
    /// tool children still running; writes the aggregated `outputCollection` into
    /// the enclosing (flow) scope; drops the container's runtime state; and takes
    /// the container's outgoing flow so the parent token continues.
    pub(super) fn complete_adhoc_container_now(
        &mut self,
        instance_key: Key,
        container_key: Key,
        cancel: bool,
    ) -> (Vec<Event>, Vec<Step>) {
        // `reported_cancelled`: an earlier completion cancelled the remaining
        // instances and was held open past its `end` listeners (#4853). It only
        // reaches `AdHocCompleted`; `cancel` alone decides the teardown.
        let (element_id, output_collection, active, reported_cancelled) = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        {
            Some(a) => (
                a.element_id.clone(),
                a.output_collection.clone(),
                a.active.iter().copied().collect::<Vec<Key>>(),
                cancel || a.cancelled,
            ),
            None => return (Vec::new(), Vec::new()),
        };
        let scope = self.scope_of(instance_key, container_key);

        // A NATURAL completion must not advance the container while an active
        // incident parks on it: a tool whose activation failed before its child
        // was created (#1390, e.g. a bad job-type expression) is outstanding
        // work that never entered the `active` set, so the set can drain (or an
        // agent can signal completion) while the failure is unresolved.
        // Completing here would tear down the container state the incident's
        // `AdHocToolJobType` redrive needs to retry the tool. Park instead; the
        // incident's resolution re-drives the container. An explicit `cancel`
        // (agent `cancelRemainingInstances`, MI cancel-remaining, terminate)
        // still proceeds — it is the sanctioned way out of a parked container.
        // Nor around a running tool or execution path (#633, #4779).
        // Neither is looked up for a cancelling one, which never waits.
        let blocked_by_incident =
            !cancel && self.adhoc_container_blocked_by_incident(instance_key, container_key);
        let tools_outstanding = !cancel && self.adhoc_waits_for_tools(instance_key, container_key);
        if !completes_now(cancel, blocked_by_incident, tools_outstanding) {
            return (
                self.adhoc_completion_deferred(instance_key, container_key),
                Vec::new(),
            );
        }

        // A MISSING `outputCollection` binding (a migration renamed the
        // collection while the accumulated list stays under its source name,
        // #1630 review) must not complete: substituting `[]` would silently
        // discard every collected output. Defer — before any teardown or
        // propagation — with a recoverable incident on the container whose
        // resolution re-drives this completion (same `cancel` flag) once the
        // operator has repaired the binding. Mirrors the per-tool append guard
        // in `complete_adhoc_tool`.
        if let Some(name) = &output_collection {
            let bound = self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| i.scope_variables.get(&container_key))
                .is_some_and(|m| m.contains_key(name));
            if !bound {
                let incident_key = self.mint_key();
                return (
                    vec![Event::IncidentRaised {
                        incident_key,
                        instance_key,
                        element_instance_key: container_key,
                        element_id: element_id.clone(),
                        kind: state::IncidentKind::ExpressionEvaluation,
                        redrive: Some(state::IoMappingRedrive::AdHocContainerCompletion { cancel }),
                        reason: format!(
                            "the output collection '{name}' of ad-hoc sub-process \
                             '{element_id}' is not defined: expected an array"
                        ),
                        job_key: None,
                        created_at: self.now,
                    }],
                    Vec::new(),
                );
            }
        }

        // A JOB_WORKER ad-hoc container that is a MULTI-INSTANCE child (its token
        // parks in an MI body whose loop element is this container): its
        // completion must feed the loop's output collection / completion condition
        // and advance the loop, NOT take the activity's outgoing flow. This path
        // is reached directly when the container's agent turn completes, bypassing
        // the MI-child detection in `complete`, so without this route a
        // normally-completing MI ad-hoc loop leaves the container's key in the
        // body's `active` set and hangs forever (#1170). The container's own
        // `outputCollection` variable (seeded on activation, appended per tool)
        // lives in the container/child scope, so `complete_mi_child` reads it via
        // the child scope view for the MI `output_element`.
        let is_mi_child = scope != 0
            && self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| i.multi_instances.get(&scope))
                .map(|mi| mi.element_id == element_id)
                .unwrap_or(false);
        // Detect up front whether this container is itself an active tool of a
        // PARENT ad-hoc container (nested agent-of-agents, #631). Detected exactly
        // like the tool-completion routing in `complete`: walk the
        // element-instance tree (inner instance → parent container) and confirm
        // the parent still lists this container active. `scope` is this
        // container's inner-instance wrapper, so it doubles as `inner_key`.
        let inner_key = scope;
        let parent_container = if inner_key != 0 {
            self.scope_of(instance_key, inner_key)
        } else {
            0
        };
        let is_nested_tool = parent_container != 0
            && self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| i.adhoc_instances.get(&parent_container))
                .map(|a| a.active.contains(&container_key))
                .unwrap_or(false);

        // The listeners of a nested container ran already when its result was
        // refused by the parent, which left an incident here (#4862): a cancel
        // request then hands the result over again without running them twice.
        let end_listeners_done = is_nested_tool
            && self
                .adhoc_refused_result(instance_key, container_key)
                .is_some();

        // The container's own output mappings (`zeebe:output`, #4222): Zeebe's
        // `AdHocSubProcessProcessor#onComplete` propagates the output
        // collection, then applies the element's output mappings from the
        // container scope to its flow scope (the Camunda AI Agent connector
        // returns its answer exactly this way: `agent -> agent`). Evaluated
        // here, BEFORE any teardown or propagation, so a failing mapping
        // parks the container on an `IO_MAPPING_ERROR` incident with nothing
        // emitted; its resolution re-drives this whole completion (same
        // `cancel` flag), which then tears down and propagates exactly once.
        // The container scope already holds the accumulated output
        // collection, so a mapping may read it. No mapping → nothing leaves
        // but the collection (Zeebe applies none). A multi-instance child
        // applies its element's mappings in `complete_mi_child`, and a
        // nested container's crossing projects them through the parent's
        // tool catalog in `complete_adhoc_tool`, so both are skipped here,
        // unless the nested one declares `end` listeners: those run after its
        // mappings (ADR 0037), so they apply here, once (#4862).
        // Unmarked replicated entries (`adhoc_container_outputs` off) keep
        // the previous release's completion bit-for-bit, until the
        // partition's one-way activation latch is recorded.
        let applies_outputs = if is_nested_tool {
            !end_listeners_done && self.adhoc_has_nested_end_listeners(instance_key, container_key)
        } else {
            self.adhoc_container_outputs() && !is_mi_child
        };
        let container_outputs = if applies_outputs {
            let outputs = self.io_outputs(instance_key, &element_id);
            if outputs.is_empty() {
                BTreeMap::new()
            } else {
                let visible = self.variables_for_element(instance_key, container_key);
                match self.eval_io_mappings_in(&visible, &outputs) {
                    Ok(updates) => updates,
                    Err(failure) => {
                        return (
                            vec![self.io_mapping_incident(
                                instance_key,
                                container_key,
                                element_id,
                                failure,
                                state::IoMappingRedrive::AdHocContainerCompletion { cancel },
                            )],
                            Vec::new(),
                        );
                    }
                }
            }
        } else {
            BTreeMap::new()
        };

        if is_mi_child {
            let mut events = Vec::new();
            // A `cancel`-remaining-instances completion still tears the container's
            // own live tools down (each hangs off a dedicated inner instance)
            // before the child completes; a natural completion has none active.
            if cancel {
                let teardown_idx = (!active.is_empty()).then(|| self.teardown_index(instance_key));
                for child in &active {
                    events.extend(self.cancel_adhoc_active_child(
                        instance_key,
                        container_key,
                        *child,
                        teardown_idx.as_ref(),
                    ));
                }
                // Resolve any incident parked on the CONTAINER itself (a failed
                // pre-creation tool activation, #1390) before its state is torn
                // down: the sweep above only covers CREATED children, and
                // `AdHocCompleted` touches no incident state, so the incident
                // would otherwise stay active against the removed container —
                // a later external resolve would re-drive a retry whose state
                // is gone. No-op when the container carries no incident.
                events.extend(self.cancel_adhoc_event_subprocesses(
                    instance_key,
                    container_key,
                    teardown_idx.as_ref(),
                ));
                events.extend(self.cancel_container_jobs(instance_key, container_key, true));
                events.extend(self.resolve_incidents_on(instance_key, container_key));
                events
                    .extend(self.adhoc_live_path_compensation_cleared(instance_key, container_key));
            }
            events.extend(self.adhoc_closing_events(instance_key, container_key, cancel));
            // Drop the container's ad-hoc runtime record; its `outputCollection`
            // stays resident in the child scope for the MI `output_element` below.
            events.push(Event::AdHocCompleted {
                instance_key,
                container_key,
                cancelled: reported_cancelled,
            });
            let (mi_events, mi_followups) =
                self.complete_mi_child(instance_key, container_key, element_id, scope, None);
            events.extend(mi_events);
            return (events, mi_followups);
        }

        let mut events = Vec::new();
        // Cancel any tools still running (a cancel-remaining-instances request).
        // Each active tool child hangs off a dedicated inner instance, so tearing
        // the child down also tears down its inner instance — otherwise the
        // read-model element-instance tree would leak an orphaned inner instance.
        // A nested ad-hoc container tool (#631) is torn down recursively (its own
        // descendants + agent job + ad-hoc state), which `cancel_adhoc_active_child`
        // handles — cancelling it as a leaf would orphan its internals.
        if cancel {
            let teardown_idx = (!active.is_empty()).then(|| self.teardown_index(instance_key));
            for child in &active {
                events.extend(self.cancel_adhoc_active_child(
                    instance_key,
                    container_key,
                    *child,
                    teardown_idx.as_ref(),
                ));
            }
            // Resolve any incident parked on the CONTAINER itself (a failed
            // pre-creation tool activation, #1390) before its state is torn
            // down: the sweep above only covers CREATED children, and
            // `AdHocCompleted` touches no incident state, so the incident would
            // otherwise stay active against the removed container — a later
            // external resolve would re-drive a retry whose state is gone.
            // No-op when the container carries no incident.
            events.extend(self.cancel_adhoc_event_subprocesses(
                instance_key,
                container_key,
                teardown_idx.as_ref(),
            ));
            events.extend(self.cancel_container_jobs(instance_key, container_key, true));
            events.extend(self.resolve_incidents_on(instance_key, container_key));
            events.extend(self.adhoc_live_path_compensation_cleared(instance_key, container_key));
        }
        // The output collection propagates OUT of the container to its enclosing
        // (flow) scope — for a top-level container that is the root, collapsing to
        // the flat `VariablesUpdated`. Its value is read from the container-scope
        // variable directly (the single source of truth, seeded on activation and
        // appended to as each tool completed), and propagated AS-IS: with the
        // retry-on-resolve type guard in `complete_adhoc_tool`, a non-array here
        // can only be a value the guard deliberately preserved, so coercing it to
        // `[]` would silently corrupt it. A never-seeded collection defaults to an
        // empty array.
        //
        // A NESTED container (agent-of-agents, #631) is the exception: its result
        // must cross the nesting boundary ONLY via the parent's tool-completion
        // path below (projected through the PARENT's `outputElement`). Propagating
        // its own `outputCollection` (e.g. `subResults`) into the enclosing parent
        // scope here would both leak the nested container's internal collection
        // into the parent's variables and apply that update even when the boundary
        // crossing is later DEFERRED (incident) by `complete_adhoc_tool`. So skip
        // this propagation entirely when nested.
        let collection_map = output_collection.map(|name| {
            let value = self
                .state
                .instances
                .get(&instance_key)
                .and_then(|i| i.scope_variables.get(&container_key))
                .and_then(|m| m.get(&name))
                .cloned()
                .unwrap_or_else(|| Value::List(Vec::new()));
            BTreeMap::from([(name, value)])
        });
        if let Some(map) = &collection_map {
            if !is_nested_tool {
                events.extend(self.propagated_updates(
                    instance_key,
                    scope,
                    map.clone(),
                    false,
                    &events,
                ));
            }
        }
        // Then the container's output mappings (evaluated above), into the
        // same enclosing scope (#4222).
        if !container_outputs.is_empty() {
            events.extend(self.propagated_updates(
                instance_key,
                scope,
                container_outputs.clone(),
                false,
                &events,
            ));
        }

        if end_listeners_done && cancel {
            // As at the gate below: the container may stay, without its tools.
            events.extend(self.adhoc_remaining_cancelled(instance_key, container_key, &active));
        }

        let has_end_listeners = !self
            .listeners_of(
                instance_key,
                &element_id,
                crate::model::ListenerEventType::End,
            )
            .is_empty();
        if is_nested_tool && (!has_end_listeners || end_listeners_done) {
            let (more, followups) = self.leave_nested_adhoc_container(
                instance_key,
                container_key,
                element_id,
                parent_container,
                inner_key,
                cancel,
                reported_cancelled,
            );
            // The parent refused the result, so the container stays, without
            // the tools it just cancelled: still in its active set, they would
            // hold it open for good once the incident is resolved (#4768).
            let refused = !more
                .iter()
                .any(|e| matches!(e, Event::AdHocToolCompleted { .. }));
            if refusal_records_cancel(
                cancel,
                refused,
                end_listeners_done,
                self.adhoc_completion_wait_active(instance_key, container_key),
            ) {
                events.extend(self.adhoc_remaining_cancelled(instance_key, container_key, &active));
            }
            events.extend(more);
            return (events, followups);
        }

        events.push(Event::ElementCompleting {
            instance_key,
            element_instance_key: container_key,
            element_id: element_id.clone(),
        });

        // End-listener gate (ADR 0037): fires the container's `end` listeners at
        // the container boundary once its tools have drained.
        // `finalize_adhoc_container` emits the parked `ElementCompleted` +
        // `AdHocCompleted` + outgoing flows. A completion that cancelled the
        // remaining instances (`cancel`) runs them too, as in Zeebe (#4853);
        // until that is active it stays inline, like the previous release.
        // A nested container's result reaches the parent only afterwards (#4862).
        if runs_end_listeners(
            cancel,
            self.adhoc_cancelled_end_listeners_active(instance_key, container_key),
            has_end_listeners,
        ) {
            let mut listener_vars =
                (*self.variables_for_element(instance_key, container_key)).clone();
            if let Some(map) = &collection_map {
                listener_vars.extend(map.clone());
            }
            // A mapped output whose name is also a container local would be
            // SHADOWED by that local for every end listener (the propagation
            // above never touches the container's own scope). Mirror it onto
            // the shadowing local once, before the chain opens — as the
            // terminate/end path does in `lifecycle.rs`.
            events.extend(self.adhoc_shadowed_outputs(
                instance_key,
                container_key,
                &container_outputs,
            ));
            listener_vars.extend(container_outputs);
            if let Some(job) = self.begin_end_listener_chain(
                instance_key,
                container_key,
                &element_id,
                scope,
                &listener_vars,
            ) {
                // Disarm any boundary events so none can fire during the
                // COMPLETING window the end chain opens (defensive/symmetric with
                // the sub-process path; a no-op when the container carries none).
                events.extend(self.disarm_boundaries_on(container_key));
                events.extend(self.disarm_event_subprocess_events(instance_key, container_key));
                if cancel {
                    events.extend(self.adhoc_remaining_cancelled(
                        instance_key,
                        container_key,
                        &active,
                    ));
                } else {
                    // A tool that ran while a chain was open completes the
                    // container again: the fresh chain sees its result. (A
                    // cancelling teardown already cancelled the open job.)
                    events.extend(self.cancel_container_jobs(instance_key, container_key, false));
                }
                events.push(job);
                return (events, Vec::new());
            }
        }

        events.extend(self.adhoc_closing_events(instance_key, container_key, cancel));
        events.push(Event::ElementCompleted {
            instance_key,
            element_instance_key: container_key,
            element_id: element_id.clone(),
            ended_at: 0,
        });
        events.push(Event::AdHocCompleted {
            instance_key,
            container_key,
            cancelled: reported_cancelled,
        });
        let (more, followups) =
            self.leave_adhoc_container(instance_key, container_key, &element_id, scope);
        events.extend(more);
        (events, followups)
    }

    /// The record of a container that outlives the cancellation of its remaining
    /// instances: the cancelled tools leave its active set, and the cancellation
    /// is recorded for the eventual `AdHocCompleted` (#4853). Steps already
    /// queued for the container (an activation, a second tool that met the
    /// completion condition) are dead, as when it completes at once.
    fn adhoc_remaining_cancelled(
        &mut self,
        instance_key: Key,
        container_key: Key,
        active: &[Key],
    ) -> Vec<Event> {
        self.torn_down_scopes.insert(container_key);
        active
            .iter()
            .map(|&child_key| Event::AdHocToolCompleted {
                instance_key,
                container_key,
                child_key,
                output: None,
            })
            .chain([Event::AdHocCompletionDeferred {
                instance_key,
                container_key,
                cancelled: true,
            }])
            .collect()
    }

    /// Completes a container that is itself a tool of a parent container
    /// (agent-of-agents, #631), once its `end` listeners are done (#4862).
    /// Rather than take a (pruned, non-existent) outgoing flow, its completion
    /// crosses the nesting boundary through the parent's `complete_adhoc_tool`,
    /// the path of an ordinary tool completion: it projects this container's
    /// result via the PARENT's `outputElement`, drops it from the parent's active
    /// set (tearing down its wrapping inner instance), and re-emits the parent's
    /// agent job once the parent's tools drain.
    #[allow(clippy::too_many_arguments)]
    fn leave_nested_adhoc_container(
        &mut self,
        instance_key: Key,
        container_key: Key,
        element_id: String,
        parent_container: Key,
        inner_key: Key,
        cancel: bool,
        reported_cancelled: bool,
    ) -> (Vec<Event>, Vec<Step>) {
        let (mut tool_events, followups) = self.complete_adhoc_tool(
            instance_key,
            container_key,
            element_id,
            parent_container,
            inner_key,
            None,
        );
        // `complete_adhoc_tool` DEFERS (raising an incident, no
        // `AdHocToolCompleted`) if the parent's outputCollection is mis-typed;
        // in that case leave this container's runtime state intact so resolving
        // the incident re-drives the completion, mirroring the tool-level
        // retry-on-resolve. Only tear the nested container's ad-hoc state down
        // once the boundary crossing actually completed.
        if !tool_events
            .iter()
            .any(|e| matches!(e, Event::AdHocToolCompleted { .. }))
        {
            return (tool_events, followups);
        }
        // The container entered COMPLETING before its listeners ran.
        if self.end_listener_job_created(container_key) {
            tool_events.retain(|e| {
                !matches!(e, Event::ElementCompleting { element_instance_key, .. }
                    if *element_instance_key == container_key)
            });
        }
        // A deferred container still takes new tools, so its paths are not
        // sealed until it really completes (#633).
        let mut events = self.adhoc_closing_events(instance_key, container_key, cancel);
        events.extend(tool_events);
        events.push(Event::AdHocCompleted {
            instance_key,
            container_key,
            cancelled: reported_cancelled,
        });
        (events, followups)
    }

    /// What follows a container's `ElementCompleted`: its compensation
    /// subscriptions (#633) and its outgoing flows, or, for a container that is
    /// itself a compensation handler, the throw waiting on it.
    fn leave_adhoc_container(
        &mut self,
        instance_key: Key,
        container_key: Key,
        element_id: &str,
        scope: Key,
    ) -> (Vec<Event>, Vec<Step>) {
        let mut events = Vec::new();
        if self
            .adhoc_def_ref(instance_key, element_id)
            .is_some_and(|d| d.compensation)
        {
            if let Some(throw_eik) =
                self.sub_process_handler_throw(instance_key, container_key, element_id, scope)
            {
                return self.resume_compensation_throw(
                    instance_key,
                    element_id,
                    throw_eik,
                    container_key,
                );
            }
            events.extend(self.completion_compensation_subscriptions(
                instance_key,
                container_key,
                element_id,
                scope,
            ));
        }
        let mut followups = Vec::new();
        for (taken, step) in self.take_all_flows(instance_key, element_id, scope) {
            events.extend(taken);
            followups.push(step);
        }
        (events, followups)
    }

    /// The execution path the tool in `inner_key` belongs to (#633), or `None`
    /// when the container takes no part in compensation.
    fn adhoc_path_root(
        &self,
        instance_key: Key,
        container_key: Key,
        inner_key: Key,
    ) -> Option<Key> {
        self.state
            .instances
            .get(&instance_key)?
            .adhoc_instances
            .get(&container_key)?
            .path_roots
            .get(&inner_key)
            .copied()
    }

    /// Whether a container still has a running tool or an unfinished execution
    /// path (#633, #4779). Every natural completion checks this, however it was
    /// reached (a drained turn, a resolved incident, finished `end` listeners):
    /// a tool can be activated from outside while the completion is pending, and
    /// completing around it would orphan the tool and skip its compensation. The
    /// tool re-drives the completion when it finishes.
    ///
    /// Until the wait is active this must answer exactly as the previous
    /// release does: recorded paths hold the container open whatever its
    /// definition says (a migration that removes compensation keeps them), and
    /// `active` is not consulted.
    fn adhoc_waits_for_tools(&self, instance_key: Key, container_key: Key) -> bool {
        let Some(adhoc) = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        else {
            return false;
        };
        // A tool that failed to activate is in neither record, only on the
        // container's incident.
        waits_for_tools(
            !adhoc.path_roots.is_empty(),
            self.adhoc_completion_wait_active(instance_key, container_key),
            !adhoc.active.is_empty(),
            self.adhoc_tracks_completion(instance_key, container_key),
            self.adhoc_container_blocked_by_incident(instance_key, container_key),
        )
    }

    /// The compensation subscriptions a completing tool records (#633), in the
    /// scope of its execution path (Zeebe: its `#innerInstance`).
    fn adhoc_tool_compensation_subscriptions(
        &self,
        instance_key: Key,
        child_eik: Key,
        tool_element_id: &str,
        container_key: Key,
        inner_key: Key,
    ) -> Vec<Event> {
        self.adhoc_path_root(instance_key, container_key, inner_key)
            .map(|root| {
                self.completion_compensation_subscriptions(
                    instance_key,
                    child_eik,
                    tool_element_id,
                    root,
                )
            })
            .unwrap_or_default()
    }

    /// The unfinished execution paths of an ad-hoc container (#633), as the
    /// scopes they span: each path's root and its running inner instances. A
    /// path is also unfinished while the activation of its next tool is parked
    /// on a container incident: that tool has no inner instance yet.
    fn adhoc_unfinished_paths(
        &self,
        instance: &state::ProcessInstance,
        adhoc: &state::AdHocState,
        container_key: Key,
    ) -> BTreeSet<Key> {
        let running = adhoc
            .path_roots
            .iter()
            .flat_map(|(inner, root)| [*inner, *root]);
        running
            .chain(self.adhoc_parked_path_roots(instance, container_key))
            .collect()
    }

    /// The paths whose next tool's activation is parked on an active incident
    /// of the container (#633).
    fn adhoc_parked_path_roots<'a>(
        &'a self,
        instance: &'a state::ProcessInstance,
        container_key: Key,
    ) -> impl Iterator<Item = Key> + 'a {
        instance
            .incidents
            .iter()
            .filter_map(|k| self.state.incidents.get(k))
            .filter(move |i| {
                i.state == state::IncidentState::Active && i.element_instance_key == container_key
            })
            .filter_map(|i| match &i.redrive {
                Some(
                    state::IoMappingRedrive::AdHocToolActivation { path_root, .. }
                    | state::IoMappingRedrive::AdHocToolJobType { path_root, .. },
                ) => *path_root,
                _ => None,
            })
    }

    /// What every batch emitting a container's `AdHocCompleted` records first:
    /// the event sub-processes it armed are disarmed (#4717), the jobs it leaves
    /// behind are cancelled (a `cancel` teardown already did, ahead of its
    /// incidents) and its finished paths are sealed (#633).
    fn adhoc_closing_events(
        &self,
        instance_key: Key,
        container_key: Key,
        cancel: bool,
    ) -> Vec<Event> {
        let mut events = self.disarm_event_subprocess_events(instance_key, container_key);
        if !cancel {
            events.extend(self.cancel_container_jobs(instance_key, container_key, false));
        }
        events.extend(self.adhoc_path_seal_events(instance_key, container_key));
        events
    }

    /// The scope subscriptions of a completing container's finished execution
    /// paths (#633, Zeebe `AdHocSubProcessInnerInstanceProcessor`
    /// `createCompensationSubscription`): one per path that completed a
    /// compensable activity, in the order the paths finished, without those
    /// already sealed. Only a throw in an event sub-process of the container can
    /// trigger them before the container completes, so a container that hosts
    /// one seals each path as it ends (#4798, `seal_ended_adhoc_paths`). Any
    /// other records them all at once: call this only for the batch that emits
    /// the container's `AdHocCompleted`, which removes the record read here.
    /// While that is deferred (an incident, `end` listeners) the container can still
    /// take new tools. An unfinished path is being cancelled and records
    /// none. The cost is the container's own paths, not the instance's
    /// compensation history.
    pub(super) fn adhoc_path_seal_events(
        &self,
        instance_key: Key,
        container_key: Key,
    ) -> Vec<Event> {
        self.adhoc_recent_path_seal_events(instance_key, container_key, usize::MAX)
    }

    /// [`Self::adhoc_path_seal_events`] of the paths among the container's
    /// `recent` newest path ends, without reading the older ones: sealing each
    /// path as it ends must not cost the container's whole history (#4798).
    pub(super) fn adhoc_recent_path_seal_events(
        &self,
        instance_key: Key,
        container_key: Key,
        recent: usize,
    ) -> Vec<Event> {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return Vec::new();
        };
        let Some(adhoc) = instance.adhoc_instances.get(&container_key) else {
            return Vec::new();
        };
        // Newest first, so a path is met at its last end.
        let mut seen: BTreeSet<Key> = BTreeSet::new();
        let mut finished: Vec<Key> = adhoc
            .path_ends
            .iter()
            .rev()
            .take(recent)
            .copied()
            .filter(|root| {
                #[cfg(test)]
                PATH_END_VISITS.with(|c| c.set(c.get() + 1));
                seen.insert(*root)
                    && instance.compensable.has_scope(*root)
                    && !instance
                        .compensable
                        .has_element_instance(container_key, *root)
            })
            .collect();
        if finished.is_empty() {
            return Vec::new();
        }
        let unfinished = self.adhoc_unfinished_paths(instance, adhoc, container_key);
        finished.retain(|root| !unfinished.contains(root));
        finished.reverse();
        finished
            .into_iter()
            .map(|root| Event::CompensationSubscriptionCreated {
                instance_key,
                element_instance_key: root,
                element_id: adhoc_inner_instance_id(&adhoc.element_id),
                handler: String::new(),
                scope: container_key,
                scope_subscription: true,
                boundary_id: String::new(),
                multi_instance_body: Some(false),
            })
            .collect()
    }

    /// The container and execution path of the live inner instance `inner_key`
    /// (#633), or `None` for any other element instance.
    pub(super) fn adhoc_path_of(&self, instance_key: Key, inner_key: Key) -> Option<(Key, Key)> {
        let container_key = self.scope_of(instance_key, inner_key);
        let root = self.adhoc_path_root(instance_key, container_key, inner_key)?;
        Some((container_key, root))
    }

    /// Drops the compensation state of the execution paths a modification
    /// terminated (#633): Zeebe terminates a path's inner instance then, which
    /// deletes its subscriptions. `ended` holds, per container, the `(path,
    /// inner instance)` pairs it terminated. A path with other work keeps its
    /// state, because it can still finish. Called once per modification, after
    /// its terminations: one pass and one event, however many paths it ended. A
    /// container terminated along the way already dropped its own.
    pub(super) fn adhoc_terminated_paths_compensation_cleared(
        &self,
        instance_key: Key,
        ended: &BTreeMap<Key, BTreeSet<(Key, Key)>>,
    ) -> Option<Event> {
        let instance = self.state.instances.get(&instance_key)?;
        let mut scopes = BTreeSet::new();
        for (container_key, paths) in ended {
            let Some(adhoc) = instance.adhoc_instances.get(container_key) else {
                continue;
            };
            let unfinished = self.adhoc_unfinished_paths(instance, adhoc, *container_key);
            scopes.extend(
                paths
                    .iter()
                    .filter(|(root, _)| !unfinished.contains(root))
                    .flat_map(|(root, inner)| [*root, *inner]),
            );
        }
        Self::compensation_cleared_event(instance, scopes)
    }

    /// Drops the compensation state of the paths a cancelling container cuts
    /// short (#633, Zeebe `deleteSubscriptionsOfSubprocess` on the terminated
    /// inner instances). Finished paths keep theirs.
    fn adhoc_live_path_compensation_cleared(
        &self,
        instance_key: Key,
        container_key: Key,
    ) -> Option<Event> {
        let instance = self.state.instances.get(&instance_key)?;
        let adhoc = instance.adhoc_instances.get(&container_key)?;
        let mut scopes = self.adhoc_unfinished_paths(instance, adhoc, container_key);
        for path in scopes.clone() {
            scopes.extend(self.scope_descendants(instance_key, path));
        }
        Self::compensation_cleared_event(instance, scopes)
    }

    /// Deferred completion of an ad-hoc sub-process container whose `end`
    /// execution-listener chain has drained (ADR 0037). Its output collection
    /// already propagated when the container parked; this emits the parked
    /// `ElementCompleted` + `AdHocCompleted` and takes the outgoing flow. A
    /// nested container hands its result to the parent instead (#4862).
    pub(super) fn finalize_adhoc_container(
        &mut self,
        instance_key: Key,
        container_key: Key,
        cancelled: bool,
    ) -> (Vec<Event>, Vec<Step>) {
        let (element_id, remaining_cancelled) = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        {
            Some(a) => (a.element_id.clone(), a.cancelled),
            None => return (Vec::new(), Vec::new()),
        };
        // A tool activated while the listeners ran keeps the container open; the
        // last tool to finish completes it again (#633, #4779). So does a
        // running event sub-process (#4717). Neither is looked up for a
        // cancelled one, which never waits.
        let tools_outstanding =
            !cancelled && self.adhoc_waits_for_tools(instance_key, container_key);
        let live_event_subprocess = !cancelled
            && !self
                .adhoc_live_event_subprocesses(instance_key, container_key)
                .is_empty();
        if !closes_after_listeners(cancelled, tools_outstanding, live_event_subprocess) {
            return (
                self.adhoc_completion_deferred(instance_key, container_key),
                Vec::new(),
            );
        }
        if let Some((parent_container, inner_key)) =
            self.adhoc_tool_container_of(instance_key, container_key)
        {
            return self.leave_nested_adhoc_container(
                instance_key,
                container_key,
                element_id,
                parent_container,
                inner_key,
                cancelled,
                cancelled || remaining_cancelled,
            );
        }
        let scope = self.scope_of(instance_key, container_key);
        let mut events = self.adhoc_closing_events(instance_key, container_key, cancelled);
        events.extend([
            Event::ElementCompleted {
                instance_key,
                element_instance_key: container_key,
                element_id: element_id.clone(),
                ended_at: 0,
            },
            Event::AdHocCompleted {
                instance_key,
                container_key,
                cancelled: cancelled || remaining_cancelled,
            },
        ]);
        let (more, followups) =
            self.leave_adhoc_container(instance_key, container_key, &element_id, scope);
        events.extend(more);
        (events, followups)
    }

    /// Re-attempts the child-process spawn for a `callActivity` ad-hoc tool
    /// (issue #1159) whose first spawn parked a recoverable incident (bad
    /// `=calledElement` expression, unknown callee, or depth overflow). The tool
    /// child element instance is still ACTIVATED in the container's active set and
    /// its local scope already carries the agent seed + the tool's applied input
    /// mappings from the first pass, so this re-derives the callee id and
    /// `propagateAllParentVariables` from the container catalog and re-runs the
    /// shared spawn. Creating the child on success routes its completion back
    /// through `complete_adhoc_call_activity_tool` exactly as a first-pass spawn
    /// would.
    ///
    /// `preserved_seed` (#1176) is the tool's single-pass input projection
    /// captured on the failed first spawn: the tool child's local scope already
    /// carries the first pass's applied input targets, so re-projecting the
    /// (single-pass, possibly chained) input mappings here would read a mutated
    /// view and silently alter them (`x -> y`, `y -> z`: the retry would resolve
    /// `z` non-null). It seeds the child by Zeebe parity
    /// (`CallActivityProcessor.finalizeActivation`): under
    /// `propagateAllParentVariables=true` the preserved projection is overlaid
    /// onto a FRESHLY re-read all-parent view (Zeebe's
    /// `copyAllVariablesToProcessInstance` re-reads the call activity's current
    /// scope on redrive), so container variables that became visible after the
    /// incident still propagate into the child; with it off, only the preserved
    /// projection crosses (`copyLocalVariablesToProcessInstance`). The activating
    /// `view` is re-read fresh regardless so the `=calledElement` expression
    /// re-evaluates against the operator's fix. `preserved_seed` is `None` only
    /// for a legacy incident predating #1176 (a plain `CallActivitySpawn` redrive
    /// on an ad-hoc tool), which re-projects the input mappings instead.
    pub(super) fn respawn_adhoc_call_activity_tool(
        &mut self,
        instance_key: Key,
        child_eik: Key,
        container_key: Key,
        element_id: String,
        preserved_seed: Option<BTreeMap<String, Value>>,
    ) -> (Vec<Event>, Vec<Step>) {
        let container_element_id = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        {
            Some(a) => a.element_id.clone(),
            None => return (Vec::new(), Vec::new()),
        };
        let (process_id, propagate_all_parent) = match self
            .adhoc_def_of(instance_key, &container_element_id)
            .and_then(|def| {
                def.tools
                    .iter()
                    .find(|t| t.element_id == element_id)
                    .map(|t| t.kind.clone())
            }) {
            Some(crate::model::AdHocToolKind::CallActivity {
                process_id: Some(process_id),
                propagate_all_parent_variables,
                ..
            }) => (process_id, propagate_all_parent_variables),
            // An unbound call-activity tool (`process_id: None`) never spawns (it
            // passes straight through on activation), so no spawn incident can
            // exist to re-drive here — return a no-op rather than re-attempting a
            // spawn with an empty callee.
            _ => return (Vec::new(), Vec::new()),
        };
        // Re-read the activating view fresh so the `=calledElement` expression
        // re-evaluates against the operator's fix. The child *seed* does NOT come
        // from re-projecting inputs against this (already-mutated) view — see
        // `preserved_seed` below.
        let view = (*self.variables_for_element(instance_key, child_eik)).clone();
        // The single-pass input-mapping projection: preserved verbatim from the
        // failed first spawn (#1176) so a chained input mapping is not re-applied
        // against the already-mutated child scope. For a legacy pre-#1176 incident
        // (plain `CallActivitySpawn` redrive on an ad-hoc tool) it is re-projected
        // — idempotent for non-chained inputs; the preservation path is what fixes
        // the chained case.
        let projection = match preserved_seed {
            Some(seed) => seed,
            None => match self.adhoc_tool_input_updates(
                instance_key,
                &container_element_id,
                &element_id,
                &view,
            ) {
                Ok(updates) => updates,
                Err(failure) => {
                    let event = self.io_mapping_incident(
                        instance_key,
                        child_eik,
                        element_id,
                        failure,
                        state::IoMappingRedrive::CallActivitySpawn,
                    );
                    return (vec![event], Vec::new());
                }
            },
        };
        // Zeebe parity (`CallActivityProcessor.finalizeActivation`): when the spawn
        // incident resolves, `copyAllVariablesToProcessInstance` re-reads the call
        // activity's CURRENT scope, so `propagateAllParentVariables=true` seeds the
        // child from a FRESH all-parent view with the preserved input projection
        // layered on top (child-local wins) — picking up container variables that
        // became visible after the incident. With it off, only the preserved input
        // projection crosses (`copyLocalVariablesToProcessInstance`).
        let child_seed = if propagate_all_parent {
            let mut merged = view.clone();
            merged.extend(projection.clone());
            merged
        } else {
            projection.clone()
        };
        self.spawn_call_activity_instance(
            instance_key,
            child_eik,
            &element_id,
            &process_id,
            &view,
            child_seed,
            Some(projection),
        )
    }

    /// Resolves the ad-hoc container (and the tool's inner-instance wrapper) that
    /// owns `element_instance_key` when it is an ad-hoc tool child, or `None`
    /// otherwise (issue #1159). An ad-hoc tool child hangs off an
    /// `AD_HOC_SUB_PROCESS_INNER_INSTANCE` whose own scope is the container that
    /// still lists the tool child in its `active` set — the exact scope-chain
    /// check `complete` uses to route a completing tool child to
    /// `complete_adhoc_tool`. Used by `complete_call_activity` to recognise a
    /// call-activity tool whose spawned child has just finished.
    pub(super) fn adhoc_tool_container_of(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Option<(Key, Key)> {
        self.state
            .instances
            .get(&instance_key)?
            .adhoc_tool_container_of(element_instance_key)
    }

    /// Whether an ad-hoc tool's catalog entry propagates all child variables
    /// (`propagateAllChildVariables`, Zeebe default `true`). `true` for every
    /// non-call-activity tool. The single lookup shared by the call-activity
    /// bridge and the mid-chain hand-off (#2981), so they cannot disagree.
    fn adhoc_tool_propagates_all_child(
        &self,
        instance_key: Key,
        container_element_id: &str,
        tool_element_id: &str,
    ) -> bool {
        self.adhoc_def_ref(instance_key, container_element_id)
            .and_then(|def| {
                def.tools
                    .iter()
                    .find(|t| t.element_id == tool_element_id)
                    .map(|t| match &t.kind {
                        crate::model::AdHocToolKind::CallActivity {
                            propagate_all_child_variables,
                            ..
                        } => *propagate_all_child_variables,
                        _ => true,
                    })
            })
            .unwrap_or(true)
    }

    /// Completes a `callActivity` ad-hoc tool (issue #1159) once its spawned
    /// child process instance finished. Unlike a service-task tool — whose result
    /// variables are written into the tool child's own scope by the agent's job
    /// completion — a call-activity tool's results live in a *separate* child
    /// instance and cross back through the tool's output mapping (and, with
    /// `propagateAllChildVariables`, the whole child scope). This bridges the
    /// gap: it evaluates the tool's `zeebe:output` mappings against what the child
    /// actually produced (`child_variables`) and writes both those projected
    /// results and — when propagation is on — the raw child variables into the
    /// tool child's LOCAL scope, then hands off to the shared
    /// `complete_adhoc_tool` leaf path (via `Step::Complete`). That way the
    /// container's `outputElement` sees the real projected result before it is
    /// collected, and the tool's output mapping projects into the container scope
    /// exactly as for any other tool — no more all-null manufactured answer. The
    /// tool child's local scope is torn down on completion, so the raw child
    /// variables never leak past the intended projections when propagation is
    /// off.
    pub(super) fn complete_adhoc_call_activity_tool(
        &mut self,
        instance_key: Key,
        child_eik: Key,
        element_id: String,
        container_key: Key,
        inner_key: Key,
        child_variables: BTreeMap<String, Value>,
    ) -> (Vec<Event>, Vec<Step>) {
        let container_element_id = match self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
        {
            Some(a) => a.element_id.clone(),
            None => return (Vec::new(), Vec::new()),
        };
        // Honour `propagateAllChildVariables` (Zeebe default `true`) as declared
        // on the tool's catalog entry.
        let propagate_all_child =
            self.adhoc_tool_propagates_all_child(instance_key, &container_element_id, &element_id);
        // Project the tool's output mapping against the child's produced
        // variables (NOT the tool child's scope, which the child never wrote) —
        // the fix for the all-null result. A failing mapping halts the tool with
        // an incident, mirroring `complete_adhoc_tool`; resolution re-drives the
        // completion (the child that produced these variables is already gone, so
        // they are captured on the incident's redrive).
        let outputs = self
            .adhoc_tool_io(instance_key, &container_element_id, &element_id)
            .outputs;
        let output_updates = if outputs.is_empty() {
            BTreeMap::new()
        } else {
            match self.eval_io_mappings_in(
                &self.call_activity_output_context(instance_key, child_eik, &child_variables),
                &outputs,
            ) {
                Ok(updates) => updates,
                Err(failure) => {
                    // Preserve the child's produced variables on the incident's
                    // redrive (issue #1159): the child process instance that
                    // produced them has already completed and is gone by
                    // resolution time, so a generic `Completion` redrive (which
                    // re-drives `Step::Complete` into `complete_adhoc_tool`
                    // against the pre-child tool scope) could never re-project
                    // them. `CallActivityCompletion` re-drives
                    // `Step::CompleteCallActivity`, which re-enters
                    // `complete_call_activity` → this same bridge with the
                    // captured `child_variables`, so the now-fixed output mapping
                    // re-projects the real result.
                    let event = self.io_mapping_incident(
                        instance_key,
                        child_eik,
                        element_id,
                        failure,
                        state::IoMappingRedrive::CallActivityCompletion {
                            child_variables: child_variables.clone(),
                        },
                    );
                    return (vec![event], Vec::new());
                }
            }
        };
        // Seed the tool child's LOCAL scope with the raw child variables AND the
        // projected output. The shared leaf path (`complete_adhoc_tool`) evaluates
        // the container's `outputElement` against this scope, so it must resolve
        // the output target (e.g. `outputElement="=toolCallResult"`) and every
        // field it references (e.g. `status`/`summary`). This scope is torn down
        // when the tool child completes, so the raw child variables never leak
        // past the intended projections regardless of `propagateAllChildVariables`.
        let mut seed = child_variables.clone();
        seed.extend(output_updates.clone());
        let mut events = Vec::new();
        // #2118: mark the retained release as in progress before the seed, so
        // a journal cut past this point fails closed (see
        // `Event::CallReleaseStarted`).
        if self
            .state
            .pending_call_releases
            .get(&child_eik)
            .is_some_and(|r| r.parent_instance_key == instance_key)
        {
            events.push(Event::CallReleaseStarted {
                instance_key,
                call_element_instance_key: child_eik,
            });
        }
        if !seed.is_empty() {
            events.push(Event::ScopedVariablesUpdated {
                instance_key,
                scope_key: child_eik,
                variables: seed,
            });
        }
        // `propagateAllChildVariables` (Zeebe default `true`): when on, merge the
        // child's raw variables into the CONTAINER scope — the tool's parent —
        // mirroring the sequence-flow call-activity path. The leaf projects the
        // tool's output mapping into the container AFTER this, so an explicit
        // output mapping still overrides a propagated value. When off, only the
        // output mapping crosses back.
        if propagate_all_child && !child_variables.is_empty() {
            events.extend(self.propagated_updates(
                instance_key,
                container_key,
                child_variables,
                false,
                &events,
            ));
        }
        // Hand off to the shared ad-hoc tool completion leaf path, passing the
        // output projection computed ABOVE so it is applied verbatim rather than
        // re-evaluated against the seeded scope (avoiding the double-projection of
        // chained mappings — issue #1159). The seed events above are applied
        // before this step runs, so the leaf's `outputElement` evaluation sees the
        // real result.
        let followups = vec![Step::CompleteAdHocCallActivityTool {
            instance_key,
            element_instance_key: child_eik,
            element_id,
            container_key,
            inner_key,
            output_updates,
        }];
        (events, followups)
    }
}

/// The decision an ad-hoc container makes after a tool's output mappings are
/// applied, driven by its `<completionCondition>` (ADR 0023 seam 4). Returned by
/// [`Engine::adhoc_completion_after_tool`] so the leaf path
/// (`complete_adhoc_tool`) and the mid-chain hand-off (`continue_adhoc_inner_flow`)
/// share one canonical completion decision.
pub(super) enum AdHocPostTool {
    /// The completion condition triggered — finish the container now. `cancel`
    /// mirrors `cancelRemainingInstances`: `true` cancels any still-active tools,
    /// `false` completes only because none remain.
    Complete { cancel: bool },
    /// `cancelRemainingInstances=false` with other children still active — latch
    /// the fulfilment (emitting `fulfilled_event` the first time) and park so the
    /// container completes as its children drain, without a new agent turn or any
    /// further activation.
    Defer { fulfilled_event: Option<Box<Event>> },
    /// The completion condition did not trigger — continue normally.
    Continue,
}

/// The capability (#4779) under which every ad-hoc container, not only one
/// that takes part in compensation (#633), waits for its running tools before
/// it completes and cancels the jobs it would leave behind. A replicated
/// partition activates it only through the generic one-way latch (#4237), so
/// every replica switches at the same applied entry. A host no other binary
/// replicates runs it without the latch
/// ([`Engine::set_adhoc_completion_waits`]).
pub const ADHOC_COMPLETION_WAIT_CAPABILITY: &str = "adhoc-completion-wait-v1";

/// The capability (#4853) under which an ad-hoc container that completes by
/// cancelling its remaining instances runs its `end` listeners, as in Zeebe. A
/// replicated partition activates it only through the generic one-way latch
/// (#4237), so every replica switches at the same applied entry. A host no
/// other binary replicates runs it without the latch
/// ([`Engine::set_adhoc_cancelled_end_listeners`]).
pub const ADHOC_CANCELLED_END_LISTENERS_CAPABILITY: &str = "adhoc-cancelled-end-listeners-v1";

/// The records activating an ad-hoc tool: its `#innerInstance` `(key, id)`,
/// the tool beneath it, and `activated`, its [`Event::AdHocToolActivated`].
fn adhoc_tool_activation_events(
    instance_key: Key,
    (inner_key, inner_element_id): (Key, String),
    element_id: &str,
    activated: Event,
) -> Vec<Event> {
    let Event::AdHocToolActivated {
        container_key,
        child_key,
        ..
    } = activated
    else {
        return vec![activated];
    };
    let mut events = Vec::with_capacity(5);
    for (key, id, scope) in [
        (inner_key, inner_element_id, container_key),
        (child_key, element_id.to_string(), inner_key),
    ] {
        events.push(Event::ElementActivating {
            instance_key,
            element_instance_key: key,
            element_id: id.clone(),
            scope,
            race: None,
            started_at: 0,
        });
        events.push(Event::ElementActivated {
            instance_key,
            element_instance_key: key,
            element_id: id,
            scope,
        });
    }
    events.push(activated);
    events
}

#[cfg(test)]
thread_local! {
    /// Path ends read to find unsealed paths (#4798), for the scaling test.
    pub(super) static PATH_END_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The postfix Zeebe appends to an ad-hoc sub-process id to form its
/// `AD_HOC_SUB_PROCESS_INNER_INSTANCE` element id
/// (`ZeebeConstants.AD_HOC_SUB_PROCESS_INNER_INSTANCE_ID_POSTFIX`). Kept as the
/// single source of truth so the engine (which mints inner instances) and the
/// read model (which stamps their element type) agree.
pub const ADHOC_INNER_INSTANCE_ID_POSTFIX: &str = "#innerInstance";

/// The element id of the `AD_HOC_SUB_PROCESS_INNER_INSTANCE` that nests the tools
/// of the ad-hoc container `container_element_id`.
pub fn adhoc_inner_instance_id(container_element_id: &str) -> String {
    format!("{container_element_id}{ADHOC_INNER_INSTANCE_ID_POSTFIX}")
}
