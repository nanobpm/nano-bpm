//! `impl Engine` methods: boundary concern (extracted from the monolithic engine module).

use super::*;
use crate::state::element_index::LiveOwned;

/// A per-teardown element-instance → runtime-resource index (#1767).
///
/// Tearing down N element instances (an MI body's children, a scope's
/// descendants, an ad-hoc container's tools) used to sweep every global
/// resource map — jobs, timers, message / signal / conditional subscriptions,
/// incidents and user tasks — once PER element instance: O(N × |resources|).
/// The index is built in ONE pass per map over the instance's live resources
/// and shared by every per-element cancellation of the teardown, so the whole
/// teardown is O(|resources| + N). Buckets preserve ascending key order (the
/// source maps are key-ordered), so the events derived from a bucket are
/// byte-identical to the per-call scan they replace. Each `*_with` cancellation
/// helper takes `Option<&TeardownIndex>`; the `None` path is the single
/// canonical per-call scan, so selection logic is defined once per resource.
pub(crate) struct TeardownIndex<'a> {
    pub(crate) user_tasks: BTreeMap<Key, Vec<&'a state::UserTask>>,
    pub(crate) jobs: BTreeMap<Key, Vec<&'a state::Job>>,
    pub(crate) timers: BTreeMap<Key, Vec<&'a state::Timer>>,
    pub(crate) message_subscriptions: BTreeMap<Key, Vec<&'a state::MessageSubscription>>,
    pub(crate) signal_subscriptions: BTreeMap<Key, Vec<&'a state::SignalSubscription>>,
    pub(crate) conditional_subscriptions: BTreeMap<Key, Vec<&'a state::ConditionalSubscription>>,
    pub(crate) incidents: BTreeMap<Key, Vec<&'a state::Incident>>,
    /// Call-activity element instance (of this instance) → its live callee
    /// process instance (lowest key wins), from the `children_by_parent` index.
    pub(crate) callee_of: BTreeMap<Key, Key>,
    /// Live resources of every callee in [`Self::callee_of`], keyed by callee
    /// instance key — read from the per-instance indexes (#3010), so tearing
    /// down N call-activity children never scans the global maps (#1767).
    pub(crate) callee_resources: BTreeMap<Key, InstanceResources<'a>>,
}

/// The live (cancellable) resources of one process instance — the single
/// selection [`Engine::discard_instance_events`] turns into cancellations.
#[derive(Default)]
pub(crate) struct InstanceResources<'a> {
    pub(crate) jobs: Vec<&'a state::Job>,
    pub(crate) timers: Vec<&'a state::Timer>,
    pub(crate) message_subscriptions: Vec<&'a state::MessageSubscription>,
    pub(crate) signal_subscriptions: Vec<&'a state::SignalSubscription>,
    pub(crate) conditional_subscriptions: Vec<&'a state::ConditionalSubscription>,
    pub(crate) user_tasks: Vec<&'a state::UserTask>,
}

impl<'a> InstanceResources<'a> {
    /// The live resources of every instance in `wanted`, read from the
    /// per-instance indexes (#3010): `O(log n + the instance's own records)`
    /// per instance, never a scan of a whole resource map. Returns the
    /// gathered resources and the number of index entries examined.
    fn collect(st: &'a state::State, wanted: &BTreeSet<Key>) -> (BTreeMap<Key, Self>, usize) {
        let mut examined = 0usize;
        let mut out = BTreeMap::new();
        for &ik in wanted {
            let r = Self {
                jobs: live(st.jobs_of(ik), job_in_play, &mut examined),
                timers: live(st.timers_of(ik), timer_live, &mut examined),
                message_subscriptions: live(
                    st.message_subscriptions_of(ik),
                    message_sub_open,
                    &mut examined,
                ),
                signal_subscriptions: live(
                    st.signal_subscriptions_of(ik),
                    signal_sub_open,
                    &mut examined,
                ),
                conditional_subscriptions: live(
                    st.conditional_subscriptions_of(ik),
                    conditional_sub_open,
                    &mut examined,
                ),
                user_tasks: live(st.user_tasks_of(ik), user_task_live, &mut examined),
            };
            out.insert(ik, r);
        }
        (out, examined)
    }
}

/// The records of `items` passing `keep`, adding every record read to
/// `examined` (the #3010 entries-examined probe).
fn live<'a, T: 'a>(
    items: impl Iterator<Item = &'a T>,
    keep: fn(&T) -> bool,
    examined: &mut usize,
) -> Vec<&'a T> {
    let mut v = Vec::new();
    for item in items {
        *examined = examined.saturating_add(1);
        if keep(item) {
            v.push(item);
        }
    }
    v
}

impl TeardownIndex<'_> {
    /// The lowest-keyed `Created` user task parked on `eik`, if any.
    pub(crate) fn first_created_user_task(&self, eik: Key) -> Option<Key> {
        self.user_tasks
            .get(&eik)
            .and_then(|b| b.first())
            .map(|t| t.key)
    }
}

fn bucket<'a, T>(index: &BTreeMap<Key, Vec<&'a T>>, eik: Key) -> Vec<&'a T> {
    index.get(&eik).cloned().unwrap_or_default()
}

fn index_by<'a, T: 'a>(
    items: impl Iterator<Item = &'a T>,
    keep: impl Fn(&T) -> Option<Key>,
) -> BTreeMap<Key, Vec<&'a T>> {
    let mut index: BTreeMap<Key, Vec<&'a T>> = BTreeMap::new();
    for item in items {
        if let Some(eik) = keep(item) {
            index.entry(eik).or_default().push(item);
        }
    }
    index
}

/// Live (cancellable) predicates — the single definition shared by the
/// per-call scans and the [`TeardownIndex`] build.
pub(super) fn job_in_play(j: &state::Job) -> bool {
    LiveOwned::is_live(j)
}
pub(super) fn message_sub_open(s: &state::MessageSubscription) -> bool {
    LiveOwned::is_live(s)
}
pub(super) fn timer_live(t: &state::Timer) -> bool {
    LiveOwned::is_live(t)
}
pub(super) fn signal_sub_open(s: &state::SignalSubscription) -> bool {
    LiveOwned::is_live(s)
}
pub(super) fn conditional_sub_open(s: &state::ConditionalSubscription) -> bool {
    LiveOwned::is_live(s)
}
pub(super) fn user_task_live(t: &state::UserTask) -> bool {
    LiveOwned::is_live(t)
}

/// The teardown cancel record of each live resource — the single definition
/// shared by the eager [`Engine::discard_instance_token_events`] and the lazy
/// chunked-cancel descendant teardown (#2663). Message subscriptions use
/// [`Engine::disarm_subscription_event`].
pub(super) fn job_cancel_event(j: &state::Job, instance_key: Key, now: u64) -> Event {
    Event::JobCanceled {
        job_key: j.key,
        instance_key,
        canceled_at: now,
        deadline: None, // stamped centrally in `emit` (#1440)
    }
}
pub(super) fn timer_cancel_event(t: &state::Timer, instance_key: Key) -> Event {
    Event::TimerCanceled {
        timer_key: t.key,
        instance_key,
        element_instance_key: t.element_instance_key,
        element_id: t.element_id.clone(),
    }
}
pub(super) fn signal_cancel_event(s: &state::SignalSubscription, instance_key: Key) -> Event {
    Event::SignalSubscriptionCanceled {
        subscription_key: s.key,
        instance_key,
        element_instance_key: s.element_instance_key,
        element_id: s.element_id.clone(),
    }
}
pub(super) fn conditional_cancel_event(
    s: &state::ConditionalSubscription,
    instance_key: Key,
) -> Event {
    Event::ConditionalSubscriptionCanceled {
        subscription_key: s.key,
        instance_key,
        element_instance_key: s.element_instance_key,
        element_id: s.element_id.clone(),
    }
}
pub(super) fn user_task_cancel_event(t: &state::UserTask, instance_key: Key, now: u64) -> Event {
    Event::UserTaskCanceled {
        user_task_key: t.key,
        instance_key,
        canceled_at: now,
    }
}

impl Engine {
    /// The compensation boundary events attached to the completed activity
    /// `element_id`, as `(boundary id, handler id)` pairs sorted by boundary id
    /// so selection stays deterministic when an activity carries several. The
    /// single model query behind both subscription registration
    /// ([`compensation_handlers_for`]) and the boundary lifecycle a
    /// compensation trigger journals (#1424).
    pub(crate) fn compensation_boundaries_for(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> Vec<(ElementId, ElementId)> {
        self.compensation_boundary_wiring(instance_key, Some(element_id))
            .remove(element_id)
            .unwrap_or_default()
    }

    /// The canonical compensation-boundary wiring query (#1424): every
    /// compensation boundary event of the instance's process, indexed by the
    /// activity it is attached to, as `(boundary id, handler id)` pairs sorted
    /// by boundary id. Subscription registration (via
    /// [`compensation_boundaries_for`]) and trigger resolution
    /// ([`plan_compensation_fanout`], indexed once per throw) both derive from
    /// this single implementation of the wiring rules. `only_activity`
    /// restricts the index to one attached activity *before* allocating, so
    /// ordinary element completion pays no cost for unrelated boundaries.
    pub(crate) fn compensation_boundary_wiring(
        &self,
        instance_key: Key,
        only_activity: Option<&str>,
    ) -> BTreeMap<ElementId, Vec<(ElementId, ElementId)>> {
        let mut wiring: BTreeMap<ElementId, Vec<(ElementId, ElementId)>> = BTreeMap::new();
        if let Some(process) = self.process_of_instance(instance_key) {
            for e in process.elements.values() {
                if let ElementKind::CompensationBoundaryEvent {
                    attached_to,
                    handler,
                } = &e.kind
                {
                    if only_activity.is_some_and(|a| a != attached_to.as_str()) {
                        continue;
                    }
                    wiring
                        .entry(attached_to.clone())
                        .or_default()
                        .push((e.id.clone(), handler.clone()));
                }
            }
        }
        for wired in wiring.values_mut() {
            wired.sort();
        }
        wiring
    }

    /// The compensation handler activity ids wired — via a compensation boundary
    /// event — to the completed activity `element_id`, in boundary-id order.
    pub(crate) fn compensation_handlers_for(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> Vec<ElementId> {
        self.compensation_boundaries_for(instance_key, element_id)
            .into_iter()
            .map(|(_, handler)| handler)
            .collect()
    }

    /// Computes the full fan-out of a whole-scope compensation throw running in
    /// `scope` (#901, Zeebe `triggerCompensation` +
    /// `triggerCompensationFromTopToBottom`): the subscriptions recorded
    /// directly in `scope`, in subscription-creation order (Zeebe iterates its
    /// subscription column family by record key — creation order), recursing
    /// through each **scope subscription** into the subscriptions recorded
    /// inside that sub-process's scope. Appends, in trigger order:
    ///
    /// * `handlers` / `handler_keys` — one entry per handler to activate (its
    ///   element id and the freshly minted element-instance key it will be
    ///   activated with, #897);
    /// * `handler_scopes` — aligned with `handler_keys`: the scope each
    ///   handler's subscription was recorded in (the durable handler -> scope
    ///   relationship bottom-to-top scope completion needs);
    /// * `boundaries` — the compensation boundary event (element id + freshly
    ///   minted element-instance key) each triggered boundary subscription
    ///   fires through, in trigger order (#1424): Zeebe journals its full
    ///   ACTIVATING/ACTIVATED/COMPLETING/COMPLETED lifecycle before the
    ///   handlers activate;
    /// * `scope_sub_parents` — aligned with `scope_subs`: the scope each scope
    ///   subscription was recorded in (its enclosing scope subscription, or the
    ///   throw's own scope);
    /// * `scope_subs` — the compensable element-instance key of each triggered
    ///   scope subscription (the throw rests on these until the nested fan-out
    ///   drains, Zeebe `completeFlowScopeSubscriptionFromBottomToTop`);
    /// * `consumed` — every subscription the trigger removes (boundary and
    ///   scope subscriptions alike).
    ///
    /// With `activity_ref` (a targeted throw, #2709) only the referenced
    /// activity's subscriptions in `scope` are triggered — see
    /// [`select_targets`](super::compensation_target::select_targets).
    ///
    /// A subscription already consumed by an earlier throw is gone from
    /// `compensable`, so it is never re-triggered (Zeebe's
    /// `notTriggeredSubscriptions` filter).
    #[allow(
        clippy::too_many_arguments,
        reason = "fan-out accumulators, all appended in lock-step"
    )]
    pub(crate) fn plan_compensation_fanout(
        &mut self,
        instance_key: Key,
        scope: Key,
        enclosing: Option<Key>,
        activity_ref: Option<&str>,
        handlers: &mut Vec<ElementId>,
        handler_keys: &mut Vec<Key>,
        handler_scopes: &mut Vec<Key>,
        boundaries: &mut Vec<(ElementId, Key)>,
        scope_subs: &mut Vec<Key>,
        scope_sub_parents: &mut Vec<Key>,
        consumed: &mut Vec<Key>,
    ) {
        // The instance's subscriptions in creation order (Zeebe's record-key
        // order). The trigger ORDER is decided by the pure kernel
        // `compensation_order::trigger_order` (#2711) over dense parent
        // indices; this collector only gathers and maps.
        let subs: Vec<crate::state::CompensationSubscription> = self
            .state
            .instances
            .get(&instance_key)
            .map(|instance| instance.compensable.iter().cloned().collect())
            .unwrap_or_default();
        let mut parent = compensation_parents(
            subs.iter()
                .map(|c| (c.scope, c.element_instance_key, c.scope_subscription)),
            scope,
            enclosing,
        );
        // An event sub-process that completed in the enclosing scope is not
        // compensated from another one (#4798): Zeebe records no scope
        // subscription for it (`isFlowScopeWithSubscriptions`).
        if enclosing.is_some() {
            for (p, c) in parent.iter_mut().zip(&subs) {
                if c.scope_subscription
                    && Some(c.scope) == enclosing
                    && self.is_event_subprocess(instance_key, &c.element_id)
                {
                    *p = usize::MAX;
                }
            }
        }
        // #2709: which direct subscriptions of the throw scope this throw
        // triggers. The collector gathers the per-subscription flags; the pure
        // kernel (`compensation_target::select_targets`) decides, and the
        // decision is applied to `parent` before the order kernel runs.
        let n = subs.len();
        let direct: Vec<usize> = (0..n).filter(|&i| parent.get(i) == Some(&n)).collect();
        let matches: Vec<bool> = direct
            .iter()
            .map(|&i| activity_ref.is_some_and(|r| subs[i].element_id == r))
            .collect();
        // A referenced multi-instance activity's BODY subscription is
        // identified from the flag recorded when it completed (falling back
        // to the model's loop characteristics for older records), never from
        // whether completed inner instances exist: an empty input collection
        // completes zero instances, and its body subscription must then be
        // consumed without running a handler (#2720 review) rather than
        // falling back to `Trigger`. The recorded flag is authoritative, so a
        // completed PLAIN activity migrated onto a multi-instance activity
        // keeps running its own handler (#2720 review).
        let process = self.process_of_instance(instance_key);
        let has_instances: Vec<bool> = direct
            .iter()
            .map(|&i| {
                let c = &subs[i];
                !c.scope_subscription
                    && activity_ref.is_some_and(|r| c.element_id == r)
                    && match c.multi_instance_body {
                        Some(body) => body,
                        None => process.as_ref().is_some_and(|p| {
                            p.elements
                                .get(c.element_id.as_str())
                                .is_some_and(|e| e.multi_instance.is_some())
                        }),
                    }
            })
            .collect();
        let selections = super::compensation_target::select_targets(
            activity_ref.is_some(),
            &matches,
            &has_instances,
        );
        // Inner-instance subscriptions indexed by their scope ONCE per throw,
        // so expanding k bodies costs O(subscriptions), not O(k * subscriptions)
        // (#2720 review).
        let mut by_scope: BTreeMap<Key, Vec<usize>> = BTreeMap::new();
        if selections
            .iter()
            .any(|s| matches!(s, super::compensation_target::Selection::ExpandInstances))
        {
            for (j, inner) in subs.iter().enumerate() {
                if !inner.scope_subscription {
                    by_scope.entry(inner.scope).or_default().push(j);
                }
            }
        }
        for (&i, selection) in direct.iter().zip(selections) {
            match selection {
                super::compensation_target::Selection::Trigger => {}
                super::compensation_target::Selection::Skip => parent[i] = usize::MAX,
                super::compensation_target::Selection::ExpandInstances => {
                    // The body's own subscription is consumed (it must never
                    // run again) and every completed inner instance of the
                    // referenced activity is triggered in its place, in the
                    // throw's scope.
                    parent[i] = usize::MAX;
                    let body = &subs[i];
                    consumed.push(body.element_instance_key);
                    for &j in by_scope
                        .get(&body.element_instance_key)
                        .into_iter()
                        .flatten()
                    {
                        if subs
                            .get(j)
                            .is_some_and(|inner| inner.element_id == body.element_id)
                        {
                            if let Some(p) = parent.get_mut(j) {
                                *p = n;
                            }
                        }
                    }
                }
            }
        }
        let is_scope: Vec<bool> = subs.iter().map(|c| c.scope_subscription).collect();
        let order = super::compensation_order::trigger_order(&parent, &is_scope);
        // Index the model's compensation boundary wiring ONCE per throw
        // (`attached_to` -> its `(boundary id, handler)` pairs in boundary-id
        // order, one entry per boundary OCCURRENCE), so resolving each
        // triggered subscription's boundary is a hash lookup instead of a
        // model-wide scan per subscription (the same canonical query
        // registration uses). This model wiring stays REUSABLE:
        // it is never consumed.
        let boundary_wiring = self.compensation_boundary_wiring(instance_key, None);
        // Boundary-occurrence consumption is tracked PER ACTIVITY INSTANCE
        // (`(element id, element instance key)`), not per model element: every
        // execution of an activity registers its OWN subscription, so each must
        // consume its own boundary occurrence — a multi-instance activity's two
        // completed children share the one model wiring of `attached_to`, and
        // consuming that per element id would journal the boundary's lifecycle
        // for the first child only (#1424 review). Within one instance, two
        // boundaries sharing a handler each journal their OWN lifecycle
        // (boundary-id order).
        let mut consumed_wiring: BTreeMap<(ElementId, Key), Vec<(ElementId, ElementId)>> =
            BTreeMap::new();
        let root = subs.len();
        for (index, parent_index) in order {
            let Some(target) = subs.get(index) else {
                continue;
            };
            let current = if parent_index == root {
                enclosing.filter(|e| *e == target.scope).unwrap_or(scope)
            } else {
                match subs.get(parent_index) {
                    Some(p) => p.element_instance_key,
                    None => continue,
                }
            };
            consumed.push(target.element_instance_key);
            if target.scope_subscription {
                // A completed flow scope: no handler of its own — fan the
                // trigger out into the subscriptions nested inside it.
                scope_subs.push(target.element_instance_key);
                scope_sub_parents.push(current);
            } else {
                // Consume this subscription's boundary occurrence from its OWN
                // activity instance's wiring (a per-instance copy of the shared
                // model wiring, populated on first use): the first remaining
                // boundary on the activity wired to this handler (boundary-id
                // order). A subscription whose boundary vanished from the model
                // journals no lifecycle.
                let wiring_key = (target.element_id.clone(), target.element_instance_key);
                let wired = consumed_wiring.entry(wiring_key).or_insert_with(|| {
                    boundary_wiring
                        .get(&target.element_id)
                        .cloned()
                        .unwrap_or_default()
                });
                // A subscription that recorded its boundary (#1635) consumes
                // exactly that one; older records fall back to occurrence order.
                let boundary = if target.boundary_id.is_empty() {
                    wired.iter().position(|(_, h)| h == &target.handler)
                } else {
                    wired.iter().position(|(b, _)| b == &target.boundary_id)
                }
                .map(|i| wired.remove(i).0);
                if let Some(boundary) = boundary {
                    boundaries.push((boundary, self.mint_key()));
                }
                handlers.push(target.handler.clone());
                handler_keys.push(self.mint_key());
                handler_scopes.push(current);
            }
        }
    }

    /// Every `CompensationSubscriptionCreated` a completing element records —
    /// the single canonical registration point for EVERY completion path (leaf
    /// `complete` / `finalize_completion`, the drained sub-process path,
    /// `finalize_subprocess`, and the multi-instance body / child paths):
    ///
    /// - nothing at all when the element completes as, or inside, a compensation
    ///   handler a throw is still waiting on: undo work is not compensable, so a
    ///   later throw must never re-trigger it (review r4478383154 and thread
    ///   PRRT_kwDOS5PLLs60AxHh, #901). Both the completing instance AND its
    ///   enclosing `scope` are checked, because the drained sub-process path has
    ///   already removed the completing instance's own ancestry by the time it
    ///   registers;
    /// - otherwise its explicit compensation-boundary subscriptions when it
    ///   carries any, else its handlerless scope subscription (a sub-process
    ///   holding nested subscriptions) — never both (#901).
    pub(crate) fn completion_compensation_subscriptions(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        scope: Key,
    ) -> Vec<Event> {
        if self.is_within_pending_compensation_handler(instance_key, element_instance_key)
            || self.is_within_pending_compensation_handler(instance_key, scope)
        {
            return Vec::new();
        }
        // Recorded from the instance's own history (#2720 review): a body is
        // still a registered multi-instance at the point its completion
        // records the subscription.
        let multi_instance_body =
            self.is_multi_instance_body_structural(instance_key, element_instance_key);
        let explicit: Vec<Event> = self
            .compensation_boundaries_for(instance_key, element_id)
            .into_iter()
            .map(
                |(boundary_id, handler)| Event::CompensationSubscriptionCreated {
                    instance_key,
                    element_instance_key,
                    element_id: element_id.to_string(),
                    handler,
                    scope,
                    scope_subscription: false,
                    boundary_id,
                    multi_instance_body: Some(multi_instance_body),
                },
            )
            .collect();
        if !explicit.is_empty() {
            return explicit;
        }
        self.scope_subscription_event(instance_key, element_instance_key, element_id, scope)
            .into_iter()
            .collect()
    }

    /// The `CompensationSubscriptionCreated` event a completing **flow scope**
    /// (an embedded sub-process) records when it holds at least one compensable
    /// subscription (#901, Zeebe
    /// `BpmnCompensationSubscriptionBehaviour.isFlowScopeWithSubscriptions`):
    /// the scope's own handlerless *scope subscription*, so a later whole-scope
    /// throw can trigger the nested subscriptions through it. `None` for any
    /// other element, and for a sub-process whose scope holds no subscription
    /// (nothing to compensate inside it).
    ///
    /// `element_instance_key` is the sub-process's own element instance (the
    /// scope the nested subscriptions are recorded in); `scope` is the scope
    /// the sub-process itself completed in.
    pub(crate) fn scope_subscription_event(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        scope: Key,
    ) -> Option<Event> {
        let adhoc = self
            .adhoc_def_ref(instance_key, element_id)
            .is_some_and(|d| d.compensation);
        if !adhoc && !self.is_subprocess(instance_key, element_id) {
            return None;
        }
        // A sub-process with its OWN compensation handler (an explicit
        // compensation boundary event) records that boundary subscription
        // instead: the explicit handler overrides the nested ones, so a
        // whole-scope throw must run only it — never both (BPMN 2.0 §10.6.5,
        // Zeebe `createCompensationSubscription`). Centralised here so every
        // sub-process completion path inherits the rule.
        if !self
            .compensation_handlers_for(instance_key, element_id)
            .is_empty()
        {
            return None;
        }
        let instance = self.state.instances.get(&instance_key)?;
        // O(1) via the derived per-scope index: every completing sub-process
        // and multi-instance child asks this, so a scan would be quadratic.
        // An ad-hoc container's paths record their scope subscriptions in the
        // same batch as its completion (#633), so they may still be pending.
        if instance.compensable.has_scope(element_instance_key)
            || (adhoc
                && !self
                    .adhoc_path_seal_events(instance_key, element_instance_key)
                    .is_empty())
        {
            Some(Event::CompensationSubscriptionCreated {
                instance_key,
                element_instance_key,
                element_id: element_id.to_string(),
                handler: String::new(),
                scope,
                scope_subscription: true,
                boundary_id: String::new(),
                multi_instance_body: Some(
                    self.is_multi_instance_body_structural(instance_key, element_instance_key),
                ),
            })
        } else {
            None
        }
    }

    /// If the completing element instance `element_instance_key` is a
    /// compensation handler a compensation throw event is still waiting on,
    /// returns that throw event's element instance key. The match is on the
    /// handler's element-INSTANCE key (#897): a throw journals the exact handler
    /// instances it activates (`CompensationTriggered::handler_instance_keys`),
    /// so two throws in the same scope waiting on the same handler element id
    /// each retire only on their OWN handler's completion — never on the other's
    /// via an `element_id` + `min()` guess. A compensation handler has no
    /// incoming sequence flow, so it is only ever activated by compensation; its
    /// completion therefore routes back to the throw rather than along
    /// (non-existent) outgoing flows.
    ///
    /// Waits replayed from pre-#897 journals carry no handler keys; for those
    /// the caller falls back to [`pending_compensation_handler_by_id`].
    pub(crate) fn pending_compensation_handler_by_instance(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Option<Key> {
        let instance = self.state.instances.get(&instance_key)?;
        instance
            .compensation_waits
            .iter()
            .find(|(_, wait)| wait.pending_handler_keys.contains(&element_instance_key))
            .map(|(throw_eik, _)| *throw_eik)
    }

    /// Pre-#897 fallback for [`pending_compensation_handler_by_instance`]: a wait
    /// replayed from a journal written before handler-instance tracking carries
    /// no `pending_handler_keys`, so a completing handler can only be matched by
    /// its element id + scope — the historical behaviour, kept so an old journal
    /// still replays to the same state it always did. Only waits WITHOUT the
    /// instance binding are considered (a bound wait is always matched by key).
    pub(crate) fn pending_compensation_handler_by_id(
        &self,
        instance_key: Key,
        element_id: &str,
        scope: Key,
    ) -> Option<Key> {
        let instance = self.state.instances.get(&instance_key)?;
        instance
            .compensation_waits
            .iter()
            .filter(|(_, wait)| {
                wait.pending_handler_keys.is_empty()
                    && wait.scope == scope
                    && wait.pending_handlers.iter().any(|h| h == element_id)
            })
            .map(|(throw_eik, _)| *throw_eik)
            .min()
    }

    /// Whether `element_instance_key` is — or runs inside — a compensation
    /// handler a throw is still waiting on: the instance key itself is bound in
    /// a wait's `pending_handler_keys`, or some ANCESTOR element instance of it
    /// is (a multi-instance handler's body is the bound instance, so anything
    /// completing inside one of its children — the child sub-process scope, or
    /// a leaf task within it — is part of the handler's undo work).
    ///
    /// Compensation routing uses this to suppress subscription registration for
    /// work completing inside a handler: undo work is not compensable, so a
    /// later throw must never re-trigger it (review r4478383154, #901). The
    /// pre-#897 element-id fallback deliberately does NOT extend here: an
    /// unbound wait is matched by the completing element's own id + scope at
    /// its own completion, and the nested registration this guards did not
    /// exist before #901 — so no historical journal depends on it.
    pub(crate) fn is_within_pending_compensation_handler(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> bool {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return false;
        };
        if instance
            .compensation_waits
            .values()
            .any(|wait| wait.pending_handler_keys.contains(&element_instance_key))
        {
            return true;
        }
        self.ancestor_element_instances(instance_key, element_instance_key)
            .iter()
            .any(|ancestor| {
                instance
                    .compensation_waits
                    .values()
                    .any(|wait| wait.pending_handler_keys.contains(ancestor))
            })
    }

    /// Finds the error boundary event attached to `task_element_id` that catches
    /// `error_code`, if any. When several match (a malformed model), the one with
    /// the smallest id is chosen so selection stays deterministic.
    pub(crate) fn find_error_boundary(
        &self,
        instance_key: Key,
        task_element_id: &str,
        error_code: &str,
    ) -> Option<ElementId> {
        let process = self.process_of_instance(instance_key)?;
        process
            .elements
            .values()
            .filter(|e| match &e.kind {
                ElementKind::ErrorBoundaryEvent {
                    attached_to,
                    error_code: ec,
                } => attached_to == task_element_id && ec == error_code,
                _ => false,
            })
            .map(|e| e.id.clone())
            .min()
    }

    /// The element id of an active element instance, if it is still active.
    pub(crate) fn element_id_of_instance(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Option<ElementId> {
        self.state
            .instances
            .get(&instance_key)?
            .active
            .get(&element_instance_key)
            .cloned()
    }

    /// The escalation boundary attached to `activity_id` that catches
    /// `escalation_code` in the **exact** pass (`exact`: its code equals
    /// `escalation_code`) or the **catch-all** pass (its code is empty, only
    /// for a non-empty thrown code — an empty thrown code already matched the
    /// catch-alls exactly). Among equal matches the lexicographically smallest
    /// boundary id wins for determinism. Returns the boundary id and whether it
    /// is interrupting.
    pub(crate) fn find_escalation_boundary(
        &self,
        instance_key: Key,
        activity_id: &str,
        escalation_code: &str,
        exact: bool,
    ) -> Option<(ElementId, bool)> {
        if !exact && escalation_code.is_empty() {
            return None;
        }
        let process = self.process_of_instance(instance_key)?;
        process
            .elements
            .values()
            .filter_map(|e| match &e.kind {
                ElementKind::EscalationBoundaryEvent {
                    attached_to,
                    escalation_code: ec,
                    interrupting,
                } if attached_to == activity_id
                    && if exact {
                        ec == escalation_code
                    } else {
                        ec.is_empty()
                    } =>
                {
                    Some((e.id.clone(), *interrupting))
                }
                _ => None,
            })
            .min_by(|a, b| a.0.cmp(&b.0))
    }

    /// The catch scopes a throw walks, innermost first (Zeebe
    /// `CatchEventAnalyzer`): each `(element_instance_key, element_id)` from
    /// `first` (when given) up through its enclosing element instances. The
    /// process root (scope `0`) is NOT included — callers check it last.
    fn catch_levels(
        &self,
        instance_key: Key,
        first: Option<(Key, ElementId)>,
    ) -> Vec<(Key, ElementId)> {
        let Some((eik, element_id)) = first else {
            return Vec::new();
        };
        let mut levels = vec![(eik, element_id)];
        for anc in self.ancestor_element_instances(instance_key, eik) {
            match self.element_id_of_instance(instance_key, anc) {
                Some(id) => levels.push((anc, id)),
                None => break,
            }
        }
        levels
    }

    /// The event sub-processes `(esp_id, trigger, interrupting)` hosted by the
    /// scope element instance `scope_eik` (element `scope_element`; `0` /
    /// `None` = the process root). A multi-instance **body** hosts none — each
    /// child is the event sub-processes' scope.
    fn hosted_event_subprocesses(
        &self,
        instance_key: Key,
        scope_eik: Key,
        scope_element: Option<&str>,
    ) -> Vec<(ElementId, crate::model::EventSubProcessTrigger, bool)> {
        if scope_eik != 0 && self.is_multi_instance_body(instance_key, scope_eik) {
            return Vec::new();
        }
        // An ad-hoc container opens its scope, and arms its event sub-processes,
        // only once its `start` listeners are done, and disarms them when its
        // `end` listeners start. An error outside that window finds no handler:
        // there is no container state yet, or the container is completing (#4717).
        if scope_element.is_some_and(|id| {
            self.adhoc_def_ref(instance_key, id).is_some()
                && (self.end_listeners_started(instance_key, scope_eik)
                    || !self
                        .state
                        .instances
                        .get(&instance_key)
                        .is_some_and(|i| i.adhoc_instances.contains_key(&scope_eik)))
        }) {
            return Vec::new();
        }
        // An interrupting event sub-process already running in the scope has
        // disabled the scope's other triggers (Zeebe: the flow scope is
        // *interrupted*), so none of the scope's event sub-processes can catch
        // — not even the running handler itself, which would otherwise catch
        // its own throw and restart forever. Boundaries on the scope element
        // and outer scopes still apply.
        if self.scope_interrupted_by_event_subprocess(instance_key, scope_eik) {
            return Vec::new();
        }
        self.process_of_instance(instance_key)
            .map(|p| {
                p.event_subprocesses_in_scope(scope_element)
                    .map(|(esp, _, trigger, interrupting)| {
                        (esp.clone(), trigger.clone(), interrupting)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Whether an **interrupting** event sub-process instance is live directly
    /// in scope `scope_eik` (`0` = the process root) of `instance_key`.
    /// Derived from the live element instances, so it holds across replay.
    /// An ad-hoc container stays interrupted until it closes, also once its
    /// handler has ended (an `end` listener or an incident keeps it open).
    pub(crate) fn scope_interrupted_by_event_subprocess(
        &self,
        instance_key: Key,
        scope_eik: Key,
    ) -> bool {
        if self.adhoc_is_interrupted(instance_key, scope_eik) {
            return true;
        }
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return false;
        };
        instance.active.iter().any(|(eik, element_id)| {
            self.scope_of(instance_key, *eik) == scope_eik
                && matches!(
                    self.element_kind(instance_key, element_id),
                    Some(ElementKind::EventSubProcess {
                        interrupting: true,
                        ..
                    })
                )
        })
    }

    /// The single catch-resolution walk shared by errors and escalations
    /// (Zeebe `CatchEventAnalyzer` parity, #1555). Starting at `first` (the
    /// throwing element instance for an error; the throw's enclosing scope for
    /// an escalation, `None` at the root) and walking outward to the process
    /// root, each scope offers the event sub-processes it hosts and the
    /// boundary events attached to it. Within one scope an **exact** code beats
    /// a **catch-all**, and at equal specificity an event sub-process beats a
    /// boundary event (Zeebe orders event sub-process starts before boundary
    /// events). `esp_code` extracts the trigger's code (`Some(None)` =
    /// catch-all, `None` = not this trigger family); `boundary` finds the
    /// boundary attached to an element for the exact (`true`) or catch-all
    /// (`false`) pass.
    fn resolve_throw_catch(
        &self,
        instance_key: Key,
        first: Option<(Key, ElementId)>,
        code: &str,
        esp_code: impl Fn(&crate::model::EventSubProcessTrigger) -> Option<Option<String>>,
        boundary: impl Fn(&str, bool) -> Option<(ElementId, bool)>,
    ) -> Option<ThrowCatch> {
        let mut levels: Vec<(Key, Option<ElementId>)> = self
            .catch_levels(instance_key, first)
            .into_iter()
            .map(|(eik, id)| (eik, Some(id)))
            .collect();
        levels.push((0, None));
        for (eik, element_id) in levels {
            let esps = self.hosted_event_subprocesses(instance_key, eik, element_id.as_deref());
            for exact in [true, false] {
                let esp = esps.iter().find(|(_, trigger, _)| match esp_code(trigger) {
                    Some(Some(c)) => exact && c == code,
                    // A no-code catch is a catch-all; for an unnamed throw
                    // (empty code) it is also the exact match, consistent with
                    // the boundary lookups, so ESP precedence holds.
                    Some(None) => !exact || code.is_empty(),
                    None => false,
                });
                if let Some((esp_id, _, interrupting)) = esp {
                    return Some(ThrowCatch::EventSubProcess {
                        scope_eik: eik,
                        esp_id: esp_id.clone(),
                        interrupting: *interrupting,
                    });
                }
                // A multi-instance CHILD shares its element id with the loop
                // BODY, but the boundaries belong to the body: offer them at
                // the body level (the next level out), so the child's own
                // event sub-processes are not outranked by a body boundary.
                let is_mi_child = eik != 0
                    && self.is_multi_instance_body(instance_key, self.scope_of(instance_key, eik));
                if let Some(element_id) = element_id.as_ref().filter(|_| !is_mi_child) {
                    if let Some((boundary_id, interrupting)) = boundary(element_id, exact) {
                        return Some(ThrowCatch::Boundary {
                            boundary_id,
                            caught_eik: eik,
                            caught_element_id: element_id.clone(),
                            interrupting,
                        });
                    }
                }
            }
        }
        None
    }

    /// Resolves the catch of an error `error_code` thrown from the activity
    /// `from_element_id` (element instance `from_eik`): the error boundary or
    /// error event sub-process that catches it, walking outward (see
    /// [`Self::resolve_throw_catch`]). An error boundary / event sub-process
    /// without a code is a catch-all. `None` = unhandled (an incident).
    pub(crate) fn find_error_catch(
        &self,
        instance_key: Key,
        from_element_id: &str,
        from_eik: Key,
        error_code: &str,
    ) -> Option<ThrowCatch> {
        self.resolve_throw_catch(
            instance_key,
            Some((from_eik, from_element_id.to_string())),
            error_code,
            |t| match t {
                crate::model::EventSubProcessTrigger::Error { error_code } => {
                    Some(error_code.clone())
                }
                _ => None,
            },
            |activity, exact| {
                if exact {
                    self.find_error_boundary(instance_key, activity, error_code)
                } else if error_code.is_empty() {
                    None
                } else {
                    self.find_error_boundary(instance_key, activity, "")
                }
                .map(|id| (id, true))
            },
        )
    }

    /// Resolves the catch of an escalation `escalation_code` raised in scope
    /// `from_scope_eik` (`0` = the process root): the escalation boundary or
    /// escalation event sub-process that catches it, walking outward (see
    /// [`Self::resolve_throw_catch`]). `None` when uncaught (an uncaught
    /// escalation is ignored, no incident).
    pub(crate) fn find_escalation_catch(
        &self,
        instance_key: Key,
        from_scope_eik: Key,
        escalation_code: &str,
    ) -> Option<ThrowCatch> {
        let first = (from_scope_eik != 0)
            .then(|| self.element_id_of_instance(instance_key, from_scope_eik))
            .flatten()
            .map(|id| (from_scope_eik, id));
        self.resolve_throw_catch(
            instance_key,
            first,
            escalation_code,
            |t| match t {
                crate::model::EventSubProcessTrigger::Escalation { escalation_code } => {
                    Some(escalation_code.clone())
                }
                _ => None,
            },
            |activity, exact| {
                self.find_escalation_boundary(instance_key, activity, escalation_code, exact)
            },
        )
    }

    /// Terminates a sub-process scope: cancels every in-play job, armed timer and
    /// open subscription on each element instance inside `scope_eik` (and nested
    /// scopes) and completes those element instances. The sub-process element
    /// instance itself is left for the caller to complete. Used when an
    /// interrupting error boundary catches an error inside the sub-process.
    pub(crate) fn terminate_subprocess_scope(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        scope_eik: Key,
    ) {
        // Mark the scope torn down for this drain so a sibling activation still
        // queued behind the interrupting boundary cannot recreate a token inside
        // it (mirrors the scoped terminate-end path; see [`torn_down_scopes`]).
        self.torn_down_scopes.insert(scope_eik);
        for event in self.scope_teardown_events(instance_key, scope_eik, None) {
            self.emit(log, event);
        }
    }

    /// The events that tear down a sub-process scope: for each element instance
    /// transitively inside `scope_eik`, the cancellations of **every** runtime
    /// resource it owns — its in-play job, armed timers, open message/signal/
    /// conditional subscriptions, any resting (`Created`) user task, any
    /// parallel-join bookkeeping it accumulates, and any call-activity child
    /// process instance it parks — wrapped in its `ElementTerminating` /
    /// `ElementTerminated` (#1535). The sub-process element instance itself is left for
    /// the caller to complete. Returns the events (does not emit) so it composes
    /// both inside an emit-driven command tail ([`terminate_subprocess_scope`])
    /// and inside a decide-only `process_step` result (a terminate end event's
    /// completion).
    ///
    /// Every descendant-owned resource must be swept here: `ElementCompleted`
    /// removes the token but does **not** cancel a user task, cancel a signal/
    /// conditional subscription, or reset a parallel join, so anything left
    /// behind can later re-drive (or be completed against) a token whose element
    /// is gone. A parked call-activity child is a *separate* process instance —
    /// not visited by [`scope_descendants`] — so it is terminated explicitly here
    /// (its own grandchildren are then reaped by the post-drain
    /// [`cascade_cancel_children`](crate::engine::Engine::cascade_cancel_children)
    /// sweep, which sees the `ProcessInstanceTerminated` this emits).
    pub(crate) fn scope_teardown_events(
        &self,
        instance_key: Key,
        scope_eik: Key,
        teardown_idx: Option<&TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let descendants = self.scope_descendants(instance_key, scope_eik);
        // An event sub-process trigger rests on its host **scope** (#1555) —
        // on `scope_eik` itself, not on a descendant — so the descendant sweep
        // never reaches it, and once the scope token is gone the drain sweep
        // cannot disarm it either. Every teardown of a scope (interrupting
        // boundary, modification terminate, error / terminate-end throw)
        // routes through here, so disarm the scope's own triggers first.
        let mut events =
            self.disarm_event_subprocess_events_with(instance_key, scope_eik, teardown_idx);
        events.extend(self.element_teardown_events(instance_key, &descendants, teardown_idx));
        self.push_scoped_compensation_cleared(&mut events, instance_key, scope_eik, &descendants);
        events
    }

    /// The per-element-instance half of [`Self::scope_teardown_events`]: tears
    /// down each of `members` (cancelling every runtime resource it owns, then
    /// completing it) without touching compensation state. An interrupting
    /// event sub-process uses it directly, so compensable activities completed
    /// in the scope stay compensable from inside the event sub-process.
    ///
    /// `teardown_idx` is the caller's per-teardown element-instance →
    /// `Created` user-task index, when it already built one. When it is `None`
    /// (an interrupting boundary, an interrupting event sub-process, a thrown
    /// error / terminate end), the fallback is built ONCE here and shared across
    /// every member, so tearing down N members with open user tasks is
    /// O(total user tasks + N) rather than rescanning the whole
    /// `state.user_tasks` map once per member (#1528 review). The index buckets
    /// preserve key order, so the emitted events are identical either way.
    pub(crate) fn element_teardown_events(
        &self,
        instance_key: Key,
        members: &[Key],
        teardown_idx: Option<&TeardownIndex<'_>>,
    ) -> Vec<Event> {
        // Zeebe terminates a container depth-first (#1535): the container's
        // TERMINATING, then each child's whole termination, then the
        // container's TERMINATED. `members` is key-ordered and may hold whole
        // subtrees (a scope's transitive descendants), so visit the members
        // whose flow scope is not itself a member as roots, recursing into the
        // members nested under each.
        // A no-op teardown must not pay for (scan + allocate) the user-task
        // index it would never read (#1528 review).
        if members.is_empty() {
            return Vec::new();
        }
        let member_set: BTreeSet<Key> = members.iter().copied().collect();
        let fallback_index;
        let teardown_idx = match teardown_idx {
            Some(index) => Some(index),
            None => {
                fallback_index = self.teardown_index(instance_key);
                Some(&fallback_index)
            }
        };
        // One pass groups the members by flow scope, so a container's children
        // are looked up instead of every member being rescanned for every
        // member (#4058: O(members²) for a scope of sibling containers).
        // Grouping keeps the order of `members`.
        let mut nested: BTreeMap<Key, Vec<Key>> = BTreeMap::new();
        let mut roots: Vec<Key> = Vec::new();
        for &eik in members {
            let scope = self.scope_of(instance_key, eik);
            if member_set.contains(&scope) {
                nested.entry(scope).or_default().push(eik);
            } else {
                roots.push(eik);
            }
        }
        let mut events = Vec::new();
        for eik in roots {
            self.push_member_teardown(&mut events, instance_key, eik, &nested, teardown_idx);
        }
        events
    }

    /// One member of [`Self::element_teardown_events`] and, nested between its
    /// TERMINATING and TERMINATED, the members inside it (`nested`: the
    /// members grouped by the member they are directly inside).
    fn push_member_teardown(
        &self,
        events: &mut Vec<Event>,
        instance_key: Key,
        eik: Key,
        nested: &BTreeMap<Key, Vec<Key>>,
        teardown_idx: Option<&TeardownIndex<'_>>,
    ) {
        {
            let element_id = self
                .element_id_of_instance(instance_key, eik)
                .unwrap_or_default();
            // A parked join (#1244) never activated and owns no resource: its
            // waiting tokens just vanish with the scope, writing no
            // element-instance record (Zeebe has none to terminate).
            if self.is_parked_join(instance_key, eik) {
                events.push(Event::ParallelJoinReset {
                    instance_key,
                    element_id,
                    scope: Some(self.scope_of(instance_key, eik)),
                });
                return;
            }
            if let Some(job_key) = self.active_job_with(eik, teardown_idx) {
                events.push(Event::JobCanceled {
                    job_key,
                    instance_key,
                    canceled_at: self.now,
                    deadline: None, // stamped centrally in `emit` (#1440)
                });
            }
            events.extend(self.cancel_all_timers_with(eik, teardown_idx));
            events.extend(self.cancel_all_subscriptions_with(eik, teardown_idx));
            events.extend(self.cancel_all_signal_subscriptions_with(eik, teardown_idx));
            events.extend(self.cancel_all_conditional_subscriptions_with(eik, teardown_idx));
            events.extend(self.cancel_created_user_tasks_on(eik, teardown_idx));
            // Resolve any incident parked on this element instance. Unlike the
            // whole-instance `ProcessInstanceTerminated` reducer (which closes
            // every open incident on the instance), scope teardown only removes
            // the token via `ElementCompleted`, which touches no incident state —
            // so without this the instance keeps a stale `hasIncident` for a
            // descendant whose element is gone, and a later `IncidentResolved`
            // could enqueue a re-drive against the vanished token.
            events.extend(self.resolve_incidents_with(instance_key, eik, teardown_idx));
            // Drop the runtime record of a multi-instance body / ad-hoc container
            // being torn down. `ElementCompleted` clears the body/container token
            // but not the `multi_instances` / `adhoc_instances` map (those are
            // cleared only by `MultiInstanceCompleted` / `AdHocCompleted`), so
            // without this the terminated scope retains a stale active-child set
            // and output state — and the dead-scope guard would treat that stale
            // map as a live scope, letting a still-queued `ActivateMiChild` /
            // `ActivateAdHocTool` mint a child into the dead body/container.
            if let Some(instance) = self.state.instances.get(&instance_key) {
                if instance.multi_instances.contains_key(&eik) {
                    events.push(Event::MultiInstanceCompleted {
                        instance_key,
                        body_key: eik,
                    });
                }
                if instance.adhoc_instances.contains_key(&eik) {
                    events.push(Event::AdHocCompleted {
                        instance_key,
                        container_key: eik,
                        cancelled: true,
                    });
                }
            }
            // Reset a parallel join accumulating on this element instance so its
            // `join_counts`/`join_flow_arrivals`/`join_instances` bookkeeping (untouched by
            // `ElementCompleted`) cannot fire against a dead token if the scope
            // is ever re-entered.
            let eik_scope = self.scope_of(instance_key, eik);
            if self.join_eik(instance_key, eik_scope, &element_id) == Some(eik) {
                events.push(Event::ParallelJoinReset {
                    instance_key,
                    element_id: element_id.clone(),
                    scope: Some(eik_scope),
                });
            }
            let [terminating, terminated] = termination_events(instance_key, eik, element_id);
            events.push(terminating);
            // Terminate any call-activity child process instance parked on this
            // element instance before the parent token is removed — the child is
            // a separate instance `scope_descendants` cannot see, so completing
            // the call-activity token without this would leave the child (and its
            // jobs/timers) running with no parent. Emitted AFTER this element's
            // own `ElementTerminating` so a parent's TERMINATING always precedes
            // its descendant call-child's termination (Zeebe's parent-before-child
            // order, #1535); its `ElementTerminated` still lands after the child's
            // teardown below.
            if let Some(child) = self.call_activity_child_with(eik, teardown_idx) {
                events.extend(self.discard_instance_events_with(child, teardown_idx));
            }
            for &child in nested.get(&eik).into_iter().flatten() {
                if child != eik {
                    self.push_member_teardown(events, instance_key, child, nested, teardown_idx);
                }
            }
            events.push(terminated);
        }
    }

    /// Appends the [`Event::ScopedCompensationCleared`] for a scope teardown
    /// of `scope_eik` (see [`Self::scope_teardown_events`]). `descendants` is
    /// its [`Self::scope_descendants`], which every caller already knows:
    /// enumerating it here again cost a teardown chunk one pass over the
    /// whole scope tree per member taken (#4058).
    pub(crate) fn push_scoped_compensation_cleared(
        &self,
        events: &mut Vec<Event>,
        instance_key: Key,
        scope_eik: Key,
        descendants: &[Key],
    ) {
        // Scoped compensation cleanup. A completed compensable activity and an
        // in-flight compensation throw both record the `scope` (element instance
        // of the enclosing sub-process, or `0` for the root) they belong to. The
        // whole-instance `ProcessInstanceTerminated` reducer clears both maps, but
        // a *sub-process* terminate only removes the tokens above — leaving the
        // completed-activity subscriptions and pending handler waits scoped to the
        // torn-down sub-process (or a nested scope) attached to the still-live
        // parent until whole-instance eviction. That strands stale compensation
        // state on long-running parents and could run a handler for an activity in
        // a scope that no longer exists. Drop exactly the entries scoped to the
        // terminated scope and its descendants, carrying the scope set on the
        // event so replay reproduces the removal without recomputing the (by then
        // torn-down) scope tree.
        if let Some(instance) = self.state.instances.get(&instance_key) {
            let mut scopes: BTreeSet<Key> = descendants.iter().copied().collect();
            scopes.insert(scope_eik);
            events.extend(Self::compensation_cleared_event(instance, scopes));
        }
    }

    /// The [`Event::ScopedCompensationCleared`] dropping all compensation state
    /// of `scopes`, or `None` when they hold none. The live scope tree does not
    /// reach the scopes nested in `scopes` that already completed (an embedded
    /// sub-process, an ad-hoc container and its execution paths, #633), so the
    /// set is closed over them here, for every teardown.
    pub(super) fn compensation_cleared_event(
        instance: &state::ProcessInstance,
        mut scopes: std::collections::BTreeSet<Key>,
    ) -> Option<Event> {
        // A running container has recorded no subscription for its paths yet.
        let paths: Vec<Key> = scopes
            .iter()
            .filter_map(|s| instance.adhoc_instances.get(s))
            .flat_map(|a| a.path_roots.values().chain(&a.path_ends).copied())
            .collect();
        scopes.extend(paths);
        instance.compensable.close_scopes(&mut scopes);
        let clears_any = scopes.iter().any(|s| instance.compensable.has_scope(*s))
            || instance
                .compensation_waits
                .values()
                .any(|w| scopes.contains(&w.scope));
        clears_any.then(|| Event::ScopedCompensationCleared {
            instance_key: instance.key,
            scopes: scopes.into_iter().collect(),
        })
    }

    /// Root-record teardown events for an activity interrupted at its boundary —
    /// the bookkeeping [`scope_teardown_events`](Self::scope_teardown_events)
    /// never touches for the scope *root* itself (it only sweeps descendants):
    /// the activity's own in-play job, any incident parked on it, and a
    /// multi-instance body's / ad-hoc container's active-child runtime record.
    /// That record is cleared only by `MultiInstanceCompleted` / `AdHocCompleted`
    /// (never the root's `ElementCompleted`), so without this an interrupting
    /// escalation boundary on a multi-instance or ad-hoc sub-process would leave
    /// a stale active-child set — hanging the instance or letting a still-queued
    /// child activation resurrect work after the handler.
    ///
    /// The caller still emits the root's own `ElementCompleting`/`ElementCompleted`
    /// and sweeps its descendants; this only fills the root-record gap. It is the
    /// returns-events sibling of the emit-driven root cleanup inlined in
    /// [`interrupt_activity_via_boundary`](Self::interrupt_activity_via_boundary)
    /// (#1173). A call activity is deliberately not handled: a boundary on a call
    /// activity can never catch a same-instance escalation (the callee is a
    /// separate instance), so `caught_eik` is never a call-activity host here.
    pub(crate) fn boundary_root_teardown_events(
        &self,
        instance_key: Key,
        root_eik: Key,
    ) -> Vec<Event> {
        let mut events = Vec::new();
        if let Some(job_key) = self.active_job_on(root_eik) {
            events.push(Event::JobCanceled {
                job_key,
                instance_key,
                canceled_at: self.now,
                deadline: None, // stamped centrally in `emit` (#1440)
            });
        }
        events.extend(self.resolve_incidents_on(instance_key, root_eik));
        if let Some(instance) = self.state.instances.get(&instance_key) {
            if instance.multi_instances.contains_key(&root_eik) {
                events.push(Event::MultiInstanceCompleted {
                    instance_key,
                    body_key: root_eik,
                });
            }
            if instance.adhoc_instances.contains_key(&root_eik) {
                events.push(Event::AdHocCompleted {
                    instance_key,
                    container_key: root_eik,
                    cancelled: true,
                });
            }
        }
        events
    }
    /// `element_instance_key`, sorted by key. `ElementCompleted` alone leaves a
    /// user task queryable as `Created` (and completable), so scope teardown must
    /// cancel it explicitly — mirroring the whole-instance
    /// [`discard_instance_events`](crate::engine::Engine::discard_instance_events)
    /// sweep, per element instance.
    ///
    /// `teardown_idx` is the per-teardown element-instance → `Created`
    /// user-task index built once by the enclosing teardown (see
    /// [`crate::engine::Engine::teardown_index`]); `None`
    /// (the default for callers outside such a teardown) falls back to scanning
    /// `state.user_tasks`. The index bucket is already key-ordered, so the emitted
    /// events are identical either way.
    pub(crate) fn cancel_created_user_tasks_on(
        &self,
        element_instance_key: Key,
        teardown_idx: Option<&TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let tasks: Vec<&state::UserTask> = match teardown_idx {
            Some(index) => bucket(&index.user_tasks, element_instance_key),
            None => {
                // The `None` fallback scans every retained user task; a caller
                // tearing down N members must not pay it N times — it builds the
                // shared index once (`element_teardown_events`, #1528 review).
                // The probe lets a regression test assert that scan count.
                #[cfg(test)]
                self.user_task_scan_count
                    .set(self.user_task_scan_count.get() + 1);
                self.count_entries_examined(self.state.user_tasks.len());
                let mut scanned: Vec<&state::UserTask> = self
                    .state
                    .user_tasks
                    .values()
                    .filter(|t| {
                        t.element_instance_key == element_instance_key
                            && t.state == state::UserTaskState::Created
                    })
                    .collect();
                scanned.sort_by_key(|t| t.key);
                scanned
            }
        };
        tasks
            .into_iter()
            .map(|t| Event::UserTaskCanceled {
                user_task_key: t.key,
                instance_key: t.instance_key,
                canceled_at: self.now,
            })
            .collect()
    }

    /// The `IncidentResolved` events for every **active** incident parked on
    /// `element_instance_key`, sorted by key. Mirrors — per element instance —
    /// the incident-closing the whole-instance `ProcessInstanceTerminated`
    /// reducer does for a top-level terminate: when scope teardown removes a
    /// descendant token, any incident sitting on it must be resolved too, or the
    /// instance keeps a stale `hasIncident` for a vanished element (and a later
    /// external resolve could re-drive the dead token). `resolved_at` is the
    /// command clock (`now`); a job-incident's parked job key rides along, but
    /// the `IncidentResolved` reducer only returns it to the activatable pool
    /// when the job is still `Failed`. During this teardown the same batch emits
    /// `JobCanceled` first, so the job is already terminal by the time its
    /// incident is resolved and the reducer's `Failed`-only guard intentionally
    /// leaves it cancelled rather than resurrecting it.
    pub(crate) fn resolve_incidents_on(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Vec<Event> {
        self.resolve_incidents_with(instance_key, element_instance_key, None)
    }

    /// [`Self::resolve_incidents_on`] reading the shared [`TeardownIndex`]
    /// when one is supplied (it only indexes `instance_key`'s incidents).
    pub(crate) fn resolve_incidents_with(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        index: Option<&TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let incidents: Vec<&state::Incident> = match index {
            Some(index) => bucket(&index.incidents, element_instance_key),
            None => {
                self.count_resource_scan(self.state.incidents.len());
                let mut v: Vec<&state::Incident> = self
                    .state
                    .incidents
                    .values()
                    .filter(|i| {
                        i.instance_key == instance_key
                            && i.element_instance_key == element_instance_key
                            && i.state == state::IncidentState::Active
                    })
                    .collect();
                v.sort_by_key(|i| i.key);
                v
            }
        };
        incidents
            .into_iter()
            .map(|i| Event::IncidentResolved {
                incident_key: i.key,
                instance_key,
                job_key: i.job_key,
                resolved_at: self.now,
                operation_reference: None,
            })
            .collect()
    }

    /// Cancels every armed (`Created`) timer resting on `element_instance_key`,
    /// regardless of kind, returning the `TimerCanceled` events (sorted by key).
    /// Used to tear down a sub-process scope on interruption.
    pub(crate) fn cancel_all_timers_on(&self, element_instance_key: Key) -> Vec<Event> {
        self.cancel_all_timers_with(element_instance_key, None)
    }

    /// [`Self::cancel_all_timers_on`] reading the shared [`TeardownIndex`].
    pub(crate) fn cancel_all_timers_with(
        &self,
        element_instance_key: Key,
        index: Option<&TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let timers: Vec<&state::Timer> = match index {
            Some(index) => bucket(&index.timers, element_instance_key),
            None => self
                .state
                .timers_on(element_instance_key)
                .filter(|t| timer_live(t))
                .collect(),
        };
        timers
            .into_iter()
            .map(|t| Event::TimerCanceled {
                timer_key: t.key,
                instance_key: t.instance_key,
                element_instance_key: t.element_instance_key,
                element_id: t.element_id.clone(),
            })
            .collect()
    }

    /// Cancels every open subscription resting on `element_instance_key`,
    /// regardless of kind, returning the `MessageSubscriptionCanceled` events
    /// (sorted by key). Used to tear down a sub-process scope on interruption.
    pub(crate) fn cancel_all_subscriptions_on(&self, element_instance_key: Key) -> Vec<Event> {
        self.cancel_all_subscriptions_with(element_instance_key, None)
    }

    /// [`Self::cancel_all_subscriptions_on`] reading the shared [`TeardownIndex`].
    pub(crate) fn cancel_all_subscriptions_with(
        &self,
        element_instance_key: Key,
        index: Option<&TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let subs: Vec<&state::MessageSubscription> = match index {
            Some(index) => bucket(&index.message_subscriptions, element_instance_key),
            None => self
                .state
                .message_subscriptions_on(element_instance_key)
                .filter(|s| message_sub_open(s))
                .collect(),
        };
        subs.into_iter()
            .map(Self::disarm_subscription_event)
            .collect()
    }

    /// The disarm event for a subscription being torn down. A cross-partition
    /// parked placeholder (state `Opening`, its canonical record lives on the
    /// `hash(correlation_key)` partition) emits a routable
    /// `MessageSubscriptionClosing` so the host disarms the canonical record;
    /// any other (local, `Open`) subscription emits a plain
    /// `MessageSubscriptionCanceled`. Single-partition runs only ever hold
    /// `Open` subs, so they always take the latter branch and stay
    /// byte-identical. The routable `Closing` leaves its `delivery_key` `0`
    /// here; [`Engine::emit`](crate::engine::Engine::emit) — the single
    /// `&mut self` event choke point — mints the real source-partition delivery
    /// identity (#1497) as the event goes out, exactly as it stamps job
    /// terminal deadlines (#1440).
    pub(crate) fn disarm_subscription_event(s: &state::MessageSubscription) -> Event {
        if s.state == state::MessageSubscriptionState::Opening {
            Event::MessageSubscriptionClosing {
                subscription_key: s.key,
                instance_key: s.instance_key,
                element_instance_key: s.element_instance_key,
                element_id: s.element_id.clone(),
                message_name: s.message_name.clone(),
                correlation_key: s.correlation_key.clone(),
                delivery_key: 0, // minted centrally in `emit` (#1497)
            }
        } else {
            Event::MessageSubscriptionCanceled {
                subscription_key: s.key,
                instance_key: s.instance_key,
                element_instance_key: s.element_instance_key,
                element_id: s.element_id.clone(),
            }
        }
    }

    /// The key of a still-in-play job parked on `element_instance_key`, if any.
    /// A job is "in play" until it is completed, errored or cancelled; this is
    /// the job an interrupting boundary event cancels. At most one such job
    /// exists per element instance.
    pub(crate) fn active_job_on(&self, element_instance_key: Key) -> Option<Key> {
        self.active_job_with(element_instance_key, None)
    }

    /// [`Self::active_job_on`] reading the shared [`TeardownIndex`].
    pub(crate) fn active_job_with(
        &self,
        element_instance_key: Key,
        index: Option<&TeardownIndex<'_>>,
    ) -> Option<Key> {
        match index {
            Some(index) => index
                .jobs
                .get(&element_instance_key)
                .and_then(|b| b.first())
                .map(|j| j.key),
            None => self
                .state
                .jobs_on(element_instance_key)
                .find(|j| job_in_play(j))
                .map(|j| j.key),
        }
    }

    /// The live resources of `instance_key`, read from the per-instance
    /// resource indexes (#3010; counted by the #1767 / #3010 probes).
    pub(crate) fn instance_resources(&self, instance_key: Key) -> InstanceResources<'_> {
        let (mut out, examined) =
            InstanceResources::collect(&self.state, &BTreeSet::from([instance_key]));
        self.count_resource_scan(examined);
        self.injected_backlog_scan();
        out.remove(&instance_key).unwrap_or_default()
    }

    /// [`Self::call_activity_child_of`] answered from a per-teardown index
    /// when one is available (#1767).
    pub(crate) fn call_activity_child_with(
        &self,
        call_eik: Key,
        teardown_idx: Option<&TeardownIndex<'_>>,
    ) -> Option<Key> {
        match teardown_idx {
            Some(idx) => idx.callee_of.get(&call_eik).copied(),
            None => self.call_activity_child_of(call_eik),
        }
    }

    /// Builds the [`TeardownIndex`] for `instance_key` from the per-instance
    /// resource indexes (#3010), keeping only the instance's live resources
    /// (#1767): its cost is the instance's own records, not the backlog.
    pub(crate) fn teardown_index(&self, instance_key: Key) -> TeardownIndex<'_> {
        #[cfg(test)]
        self.user_task_scan_count
            .set(self.user_task_scan_count.get() + 1);
        let st = &self.state;
        let callee_of = self.live_callees_of_instance(instance_key);
        let mut wanted: BTreeSet<Key> = callee_of.values().copied().collect();
        wanted.insert(instance_key);
        let (mut all, mut examined) = InstanceResources::collect(st, &wanted);
        let own = all.remove(&instance_key).unwrap_or_default();
        let mut incident_list: Vec<&state::Incident> = Vec::new();
        if let Some(instance) = st.instances.get(&instance_key) {
            for key in &instance.incidents {
                examined = examined.saturating_add(1);
                if let Some(i) = st.incidents.get(key) {
                    if i.instance_key == instance_key && i.state == state::IncidentState::Active {
                        incident_list.push(i);
                    }
                }
            }
        }
        incident_list.sort_by_key(|i| i.key);
        incident_list.dedup_by_key(|i| i.key);
        self.count_resource_scan(examined);
        TeardownIndex {
            user_tasks: index_by(own.user_tasks.into_iter(), |t| Some(t.element_instance_key)),
            jobs: index_by(own.jobs.into_iter(), |j| Some(j.element_instance_key)),
            timers: index_by(own.timers.into_iter(), |t| Some(t.element_instance_key)),
            message_subscriptions: index_by(own.message_subscriptions.into_iter(), |s| {
                Some(s.element_instance_key)
            }),
            signal_subscriptions: index_by(own.signal_subscriptions.into_iter(), |s| {
                Some(s.element_instance_key)
            }),
            conditional_subscriptions: index_by(own.conditional_subscriptions.into_iter(), |s| {
                Some(s.element_instance_key)
            }),
            incidents: index_by(incident_list.into_iter(), |i| Some(i.element_instance_key)),
            callee_resources: all,
            callee_of,
        }
    }

    /// Test-only probe hook (#1767, #3010): counts one teardown resource
    /// read (a per-call fallback or an index build) and the `examined`
    /// entries it visited. A whole-map scan passes the map's length, so a
    /// fixed number of `O(backlog)` scans still shows up as growth in
    /// [`Engine::entries_examined`](super::Engine) (#3010).
    #[inline]
    pub(crate) fn count_resource_scan(&self, examined: usize) {
        #[cfg(test)]
        {
            self.resource_scan_count
                .set(self.resource_scan_count.get() + 1);
            self.count_entries_examined(examined);
        }
        #[cfg(not(test))]
        let _ = examined;
    }

    /// Test-only fault injection (#3010): when
    /// [`Engine::inject_backlog_scan`](super::Engine) is set, scans the whole
    /// job map through the probe, standing in for an accidental
    /// `O(backlog)` read on the command path.
    #[inline]
    pub(crate) fn injected_backlog_scan(&self) {
        #[cfg(test)]
        if self.inject_backlog_scan.get() {
            self.count_resource_scan(self.state.jobs.values().count());
        }
    }

    /// Test-only probe hook (#3010): adds `n` entries examined by a read on
    /// the command path. Every scan probe feeds it, so the per-completion
    /// cost ratchet sees the size of each scan, not just the number of scans.
    #[inline]
    pub(crate) fn count_entries_examined(&self, n: usize) {
        #[cfg(test)]
        self.entries_examined
            .set(self.entries_examined.get().saturating_add(n));
        #[cfg(not(test))]
        let _ = n;
    }

    /// The boundary events of `def` attached to `activity_id` that arm a
    /// runtime trigger (timer, message, signal, conditional), cloned in arming
    /// order: grouped by trigger type (timers, messages, signals, conditionals)
    /// and sorted by boundary id within a group, so arming is deterministic.
    /// Error / escalation / compensation boundaries are catch-only and never arm.
    pub(crate) fn armable_boundaries(
        def: &crate::model::ProcessDefinition,
        activity_id: &str,
    ) -> Vec<crate::model::Element> {
        fn rank(kind: &ElementKind) -> Option<(u8, &String)> {
            match kind {
                ElementKind::TimerBoundaryEvent { attached_to, .. } => Some((0u8, attached_to)),
                ElementKind::MessageBoundaryEvent { attached_to, .. } => Some((1, attached_to)),
                ElementKind::SignalBoundaryEvent { attached_to, .. } => Some((2, attached_to)),
                ElementKind::ConditionalBoundaryEvent { attached_to, .. } => Some((3, attached_to)),
                _ => None,
            }
        }
        let mut found: Vec<(u8, &crate::model::Element)> = def
            .elements
            .values()
            .filter_map(|e| match rank(&e.kind) {
                Some((r, attached_to)) if attached_to == activity_id => Some((r, e)),
                _ => None,
            })
            .collect();
        found.sort_by(|a, b| (a.0, &a.1.id).cmp(&(b.0, &b.1.id)));
        found.into_iter().map(|(_, e)| e.clone()).collect()
    }

    /// Arms a timer and/or opens a subscription for every boundary event
    /// attached to `element_id` (a service task or sub-process), returning the
    /// `TimerCreated`/`MessageSubscriptionCreated` events. Firing one later
    /// interrupts the activity (interrupting) or spawns a parallel token beside
    /// it (non-interrupting). A boundary expression (timer, message / signal
    /// name, correlation key) that fails to evaluate is the host's
    /// `EXTRACT_VALUE_ERROR` (Zeebe `BpmnEventSubscriptionBehavior
    /// .subscribeToEvents` fails the host's activation, #1398): the caller
    /// raises it as an incident and arms nothing.
    pub(crate) fn arm_boundary_events(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        scope: Key,
        element_id: &str,
    ) -> Result<Vec<Event>, expression::Failure> {
        // The scoped view the host activity's boundary expressions (timer/message
        // /signal names, correlation keys) evaluate against — its flow scope, so a
        // boundary on an activity nested in a sub-process sees the enclosing
        // scope's locals. Root-scope hosts get the shared root Arc (unchanged).
        match self.arm_boundaries_from(instance_key, element_instance_key, scope, element_id, None)
        {
            (events, None) => Ok(events),
            (_, Some((_, failure))) => Err(failure),
        }
    }

    /// Arms `element_id`'s boundary events in their deterministic arming order
    /// ([`Self::armable_boundaries`]), starting at boundary `from` (inclusive;
    /// `None` = the first). Stops at the first expression failure and returns
    /// the events armed BEFORE it together with the failing boundary's id and
    /// failure (minted keys of the failed arming are rewound). Because the order
    /// is deterministic, a caller that keeps the partial events can later resume
    /// exactly the un-armed suffix by passing the failing id as `from` — the
    /// single arming loop shared by activation and the boundary-timer retry, so
    /// a resolved incident restores ALL of the host's remaining boundaries, not
    /// only the one that failed (#1398 review). An unknown `from` (the boundary
    /// vanished in a migration) arms nothing.
    pub(crate) fn arm_boundaries_from(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        scope: Key,
        element_id: &str,
        from: Option<&str>,
    ) -> (Vec<Event>, Option<(String, expression::Failure)>) {
        let host_vars = self.variables_for_element(instance_key, scope);
        let boundaries = self
            .process_of_instance(instance_key)
            .map(|p| Self::armable_boundaries(p, element_id))
            .unwrap_or_default();
        let start = match from {
            None => 0,
            Some(id) => match boundaries.iter().position(|b| b.id == id) {
                Some(i) => i,
                None => return (Vec::new(), None),
            },
        };
        let mut events = Vec::new();
        for b in &boundaries[start..] {
            let mark = self.next_local;
            match self.arm_boundary(
                instance_key,
                element_instance_key,
                element_id,
                &host_vars,
                b,
            ) {
                Ok(event) => events.extend(event),
                Err(failure) => {
                    self.next_local = mark;
                    return (events, Some((b.id.clone(), failure)));
                }
            }
        }
        (events, None)
    }

    /// Dry-runs the arming of `element_id`'s boundary events against
    /// `host_vars` WITHOUT emitting anything (minted keys are rewound): the
    /// first expression failure, if any. Lets an all-or-nothing command
    /// (process-instance modification) reject up front exactly when arming
    /// would fail — through the single arming implementation, not a parallel
    /// validator (#1398).
    pub(crate) fn check_boundary_arming(
        &mut self,
        instance_key: Key,
        element_id: &str,
        host_vars: &BTreeMap<String, Value>,
    ) -> Result<(), expression::Failure> {
        let boundaries = self
            .process_of_instance(instance_key)
            .map(|p| Self::armable_boundaries(p, element_id))
            .unwrap_or_default();
        let mark = self.next_local;
        let mut result = Ok(());
        for b in &boundaries {
            if let Err(failure) = self.arm_boundary(instance_key, 0, element_id, host_vars, b) {
                result = Err(failure);
                break;
            }
        }
        self.next_local = mark;
        result
    }

    /// Arms ONE boundary event `boundary` attached to the host element instance
    /// `element_instance_key` (element `host_element_id`), evaluating its
    /// expressions against `host_vars`. `None` for a boundary kind that arms no
    /// runtime trigger. The single arming implementation shared by activation
    /// ([`Self::arm_boundary_events`]) and migration (#1374), which arms the
    /// boundaries of the *target* definition before it is pinned. An
    /// expression failure is returned for the caller to raise (#1398).
    pub(crate) fn arm_boundary(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        host_element_id: &str,
        host_vars: &BTreeMap<String, Value>,
        boundary: &crate::model::Element,
    ) -> Result<Option<Event>, expression::Failure> {
        let boundary_kind = |interrupting: bool| {
            let boundary_element_id = boundary.id.clone();
            if interrupting {
                state::MessageSubscriptionKind::InterruptingBoundary {
                    boundary_element_id,
                }
            } else {
                state::MessageSubscriptionKind::NonInterruptingBoundary {
                    boundary_element_id,
                }
            }
        };
        match &boundary.kind {
            ElementKind::TimerBoundaryEvent {
                duration_millis,
                interrupting,
                repeating,
                ..
            } => {
                let resolved = self.resolve_timer(
                    host_vars,
                    boundary.timer.as_ref(),
                    self.now,
                    *duration_millis,
                )?;
                let timer_key = self.mint_key();
                let boundary_element_id = boundary.id.clone();
                let kind = if *interrupting {
                    state::TimerKind::InterruptingBoundary {
                        boundary_element_id,
                    }
                } else {
                    state::TimerKind::NonInterruptingBoundary {
                        boundary_element_id,
                    }
                };
                Ok(Some(Event::TimerCreated {
                    timer_key,
                    instance_key,
                    element_instance_key,
                    element_id: host_element_id.to_string(),
                    due_at: resolved.due_at,
                    // Only a non-interrupting cycle re-arms, so only it carries
                    // a bounded fire count (#1596).
                    repetitions: if !*interrupting && *repeating {
                        resolved.repetitions
                    } else {
                        None
                    },
                    kind,
                }))
            }
            ElementKind::MessageBoundaryEvent {
                message_name,
                correlation_key,
                interrupting,
                ..
            } => {
                // The message name may be a FEEL expression evaluated on activation
                // (when the boundary subscription opens) against the instance
                // variables (Zeebe parity); a failure fails the host (#1398).
                let message_name = self.resolve_event_name(host_vars, message_name)?;
                let correlation_value =
                    self.resolve_correlation_value(host_vars, correlation_key)?;
                let subscription_key = self.mint_key();
                let kind = boundary_kind(*interrupting);
                // Placement matches the intermediate catch: a boundary subscription
                // whose correlation key hashes off-partition is opened on the message
                // partition; locally we keep only an `Opening` record (the host routes
                // the open). Single-partition always opens locally. The cross-partition
                // record carries a source-minted `delivery_key` (#1497) so the message
                // partition dedups a re-driven open after a lost ack.
                Ok(Some(self.message_subscription_open_event(
                    subscription_key,
                    instance_key,
                    element_instance_key,
                    host_element_id.to_string(),
                    message_name,
                    correlation_value,
                    kind,
                )))
            }
            ElementKind::SignalBoundaryEvent {
                signal_name,
                interrupting,
                ..
            } => {
                // The signal name may be a FEEL expression evaluated on activation
                // (when the boundary subscription opens) against the instance
                // variables (Zeebe parity); a failure fails the host (#1398).
                let signal_name = self.resolve_event_name(host_vars, signal_name)?;
                let subscription_key = self.mint_key();
                Ok(Some(Event::SignalSubscriptionCreated {
                    subscription_key,
                    instance_key,
                    element_instance_key,
                    element_id: host_element_id.to_string(),
                    signal_name,
                    kind: boundary_kind(*interrupting),
                }))
            }
            ElementKind::ConditionalBoundaryEvent {
                condition,
                interrupting,
                ..
            } => {
                let subscription_key = self.mint_key();
                // The condition is evaluated on activation and on each change to a
                // referenced variable by the re-evaluation pass in `run`; opening
                // the subscription here is enough (an already-true condition fires
                // on the first pass, right after this activation command drains).
                Ok(Some(Event::ConditionalSubscriptionCreated {
                    subscription_key,
                    instance_key,
                    element_instance_key,
                    element_id: host_element_id.to_string(),
                    condition: condition.clone(),
                    referenced_vars: super::sorted_referenced_vars(condition),
                    kind: boundary_kind(*interrupting),
                }))
            }
            _ => Ok(None),
        }
    }

    /// Arms the trigger of the intermediate catch event `element` on which the
    /// token `element_instance_key` rests: a timer, a message subscription, a
    /// signal subscription, or a conditional subscription. Expressions evaluate
    /// against `vars` (the element's scoped view); a failure (timer, message /
    /// signal name, correlation key) is returned as an `EXTRACT_VALUE_ERROR`
    /// [`expression::Failure`] for the caller to raise (Zeebe
    /// `CatchEventBehavior.subscribeToEvents`, #1398) — never a silently
    /// unmatchable subscription. Empty for any other kind. The single arming
    /// implementation shared by activation and migration (#1374), which
    /// re-subscribes a catch event whose trigger changed.
    pub(crate) fn arm_catch_event(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        vars: &BTreeMap<String, Value>,
        element: &crate::model::Element,
    ) -> Result<Vec<Event>, expression::Failure> {
        let element_id = element.id.clone();
        Ok(match &element.kind {
            ElementKind::TimerIntermediateCatchEvent { duration_millis } => {
                let due_at = self
                    .resolve_timer(vars, element.timer.as_ref(), self.now, *duration_millis)?
                    .due_at;
                let timer_key = self.mint_key();
                vec![Event::TimerCreated {
                    timer_key,
                    instance_key,
                    element_instance_key,
                    element_id,
                    due_at,
                    kind: state::TimerKind::IntermediateCatch,
                    repetitions: None,
                }]
            }
            // A message receive task (#2751) waits exactly like a message
            // catch event: same subscription, same `IntermediateCatch` kind
            // (correlating completes the task itself).
            ElementKind::MessageIntermediateCatchEvent {
                message_name,
                correlation_key,
            }
            | ElementKind::ReceiveTask {
                message_name,
                correlation_key,
            } => {
                let message_name = self.resolve_event_name(vars, message_name)?;
                let correlation_value = self.resolve_correlation_value(vars, correlation_key)?;
                let subscription_key = self.mint_key();
                let kind = state::MessageSubscriptionKind::IntermediateCatch;
                // Zeebe-style placement: the canonical subscription lives on the
                // partition owning `hash(correlation_key)`. When that is this
                // partition (always so single-partition), open it locally; else
                // park the token on an `Opening` record and let the host route an
                // `OpenMessageSubscription` to the message partition. The
                // cross-partition record carries a source-minted `delivery_key`
                // (#1497) so the message partition dedups a re-driven open.
                vec![self.message_subscription_open_event(
                    subscription_key,
                    instance_key,
                    element_instance_key,
                    element_id,
                    message_name,
                    correlation_value,
                    kind,
                )]
            }
            ElementKind::SignalIntermediateCatchEvent { signal_name } => {
                let signal_name = self.resolve_event_name(vars, signal_name)?;
                let subscription_key = self.mint_key();
                vec![Event::SignalSubscriptionCreated {
                    subscription_key,
                    instance_key,
                    element_instance_key,
                    element_id,
                    signal_name,
                    kind: state::MessageSubscriptionKind::IntermediateCatch,
                }]
            }
            ElementKind::ConditionalIntermediateCatchEvent { condition } => {
                let subscription_key = self.mint_key();
                vec![Event::ConditionalSubscriptionCreated {
                    subscription_key,
                    instance_key,
                    element_instance_key,
                    element_id,
                    condition: condition.clone(),
                    referenced_vars: super::sorted_referenced_vars(condition),
                    kind: state::MessageSubscriptionKind::IntermediateCatch,
                }]
            }
            _ => Vec::new(),
        })
    }

    /// Whether `element_id` owns an inner token scope — an embedded sub-process
    /// or an event sub-process (interrupting or terminating it must tear down
    /// its whole inner token scope, not just cancel a job). Delegates to the
    /// canonical [`ElementKind::owns_token_scope`].
    pub(crate) fn is_subprocess(&self, instance_key: Key, element_id: &str) -> bool {
        self.element_kind(instance_key, element_id)
            .as_ref()
            .is_some_and(ElementKind::owns_token_scope)
    }

    /// Whether `element_id` is an event sub-process.
    pub(crate) fn is_event_subprocess(&self, instance_key: Key, element_id: &str) -> bool {
        matches!(
            self.element_kind(instance_key, element_id),
            Some(ElementKind::EventSubProcess { .. })
        )
    }

    /// Whether `element_instance_key` is a live ad-hoc sub-process container —
    /// i.e. it has an `adhoc_instances` runtime record. Unlike [`is_subprocess`]
    /// (which keys off the static `ElementKind`), an ad-hoc container flattens to
    /// a job-backed `ServiceTask` element, so its ad-hoc nature is only visible
    /// in runtime state. Used by [`interrupt_activity_via_boundary`] to route an
    /// interrupting boundary through inner-scope teardown (#1155).
    pub(crate) fn is_adhoc_container(&self, instance_key: Key, element_instance_key: Key) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.adhoc_instances.contains_key(&element_instance_key))
    }

    /// Whether `element_instance_key` is a live multi-instance **body** — i.e. it
    /// has a `multi_instances` runtime record. An interrupting boundary attached
    /// to a multi-instance activity is armed on the body (see
    /// `run_mi_body_activation`), so this is the routing signal
    /// [`interrupt_activity_via_boundary`] uses to tear down the whole loop
    /// (every active child of any kind, plus the body's own runtime record)
    /// rather than falling through to the single-activity branches — which would
    /// leave the children (and their jobs/scopes) running and the body's stale
    /// `active` set alive (#1170).
    pub(crate) fn is_multi_instance_body(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> bool {
        self.state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.multi_instances.contains_key(&element_instance_key))
    }

    /// Whether active element instance `element_instance_key` is a
    /// multi-instance **body**, independent of whether its fan-out has been
    /// registered yet: a body parked on an input-mapping / input-collection
    /// incident is active before `MultiInstanceActivated` records it in
    /// `multi_instances`. A body is an active instance of a multi-instance
    /// element whose parent scope is not itself an instance of that element
    /// (its children's parent scope is the body).
    pub(crate) fn is_multi_instance_body_structural(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> bool {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return false;
        };
        if instance.multi_instances.contains_key(&element_instance_key) {
            return true;
        }
        let Some(element_id) = instance.active.get(&element_instance_key) else {
            return false;
        };
        if self.multi_instance_of(instance_key, element_id).is_none() {
            return false;
        }
        let parent = instance.scopes.get(&element_instance_key).copied();
        !parent
            .and_then(|p| instance.active.get(&p))
            .is_some_and(|pe| pe == element_id)
    }

    /// Takes an interrupting boundary `boundary_element_id` on the activity:
    /// interrupts it, then queues the boundary event's activation in the
    /// activity's scope.
    pub(super) fn take_interrupting_boundary(
        &mut self,
        log: &mut Vec<Event>,
        queue: &mut VecDeque<Step>,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        boundary_element_id: String,
    ) {
        let scope = self.scope_of(instance_key, element_instance_key);
        self.interrupt_activity_via_boundary(log, instance_key, element_instance_key, element_id);
        queue.push_back(Step::Activate {
            instance_key,
            element_id: boundary_element_id,
            scope,
            via: None,
        });
    }

    /// The `canceling` task-listener gate of an interrupting timer boundary
    /// (#3464), mirroring instance cancellation and the early multi-instance
    /// body completion. Every `Created` user task with no other transition
    /// pending that is the interrupted element itself or nested in it (a
    /// sub-process or multi-instance body; not across a call activity), and
    /// whose `canceling` listeners apply, starts that chain with the
    /// boundary recorded on its pending transition; the element's other
    /// boundaries, and every boundary nested under it, are disarmed. The LAST chain's drain cancels its task and
    /// queues [`Step::InterruptViaBoundary`]. `None` when no chain must run,
    /// or the `boundary-canceling-listeners-v1` capability is neither latched
    /// nor enabled by the replicated envelope: the boundary interrupts
    /// synchronously, byte-identical to before.
    pub(super) fn defer_boundary_for_canceling_listeners(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        boundary_element_id: &str,
    ) -> Option<Vec<Event>> {
        // Neither latched nor enabled: the gate is synchronous whatever the
        // chain count, so skip the collectors entirely (#3464 review).
        if !self.state.boundary_canceling_listeners_latched
            && !self.boundary_canceling_listeners_envelope
        {
            return None;
        }
        // Collector: the resting tasks under the element and their first
        // `canceling` listener, walked from the instance-scoped live index so
        // the cost follows the instance's live work, not partition history.
        let resting: Vec<(Key, Key, String)> = self
            .state
            .live_user_tasks_of(instance_key)
            .filter(|t| t.pending.is_none())
            .map(|t| (t.key, t.element_instance_key, t.element_id.clone()))
            .collect();
        let mut starts = Vec::new();
        for (user_task_key, task_eik, task_element_id) in resting {
            if task_eik != element_instance_key
                && !self.is_ancestor_element_instance(instance_key, element_instance_key, task_eik)
            {
                continue;
            }
            let Some(first) = self
                .task_listeners_of(
                    instance_key,
                    &task_element_id,
                    crate::model::TaskListenerEventType::Canceling,
                )
                .first()
                .cloned()
            else {
                continue;
            };
            starts.push((user_task_key, task_eik, task_element_id, first));
        }
        // Chains already canceling a task nested in the element (an inner
        // boundary deferred first, or an early multi-instance body
        // completion): the element's interruption must wait for them too, so
        // they are ADOPTED into this deferral without restarting them — the
        // outer interruption tears the inner element down anyway.
        let adopted: Vec<(Key, state::PendingUserTaskTransition)> = self
            .state
            .canceling_user_tasks_of(instance_key)
            .filter_map(|t| {
                let p = t.pending.as_ref()?;
                (p.event_type == crate::model::TaskListenerEventType::Canceling
                    && (t.element_instance_key == element_instance_key
                        || self.is_ancestor_element_instance(
                            instance_key,
                            element_instance_key,
                            t.element_instance_key,
                        )))
                .then(|| (t.key, p.clone()))
            })
            .collect();
        let record_latch = match boundary_canceling_gate::boundary_gate_decision(
            self.state.boundary_canceling_listeners_latched,
            self.boundary_canceling_listeners_envelope,
            starts.len().saturating_add(adopted.len()),
        ) {
            boundary_canceling_gate::BoundaryGateDecision::Synchronous => return None,
            boundary_canceling_gate::BoundaryGateDecision::Defer { record_latch } => record_latch,
        };
        let mut events = Vec::new();
        if record_latch {
            events.push(Event::BoundaryCancelingListenersActivated {
                partition: self.partition_id,
            });
        }
        // Disarm the element's boundaries AND every boundary nested under it
        // (a sub-process / multi-instance body): a descendant trigger firing
        // while a canceling listener runs would interrupt a deferred task
        // synchronously and lose the outer boundary's resumption.
        // Event sub-process triggers on the element (when it is a scope) and
        // its nested scopes are disarmed for the same reason: an interrupting
        // one would cancel the running chains and drop the saved deferral.
        events.extend(self.disarm_boundaries_on(element_instance_key));
        events.extend(self.disarm_event_subprocess_events(instance_key, element_instance_key));
        for descendant in self.scope_descendants(instance_key, element_instance_key) {
            events.extend(self.disarm_boundaries_on(descendant));
            events.extend(self.disarm_event_subprocess_events(instance_key, descendant));
        }
        let deferral = state::BoundaryInterruptDeferral {
            boundary_element_id: boundary_element_id.to_string(),
            element_instance_key,
            element_id: element_id.to_string(),
        };
        for (user_task_key, mut pending) in adopted {
            pending.interrupting_boundary = Some(deferral.clone());
            events.push(Event::UserTaskTransitionDeferred {
                user_task_key,
                instance_key,
                pending,
            });
        }
        for (user_task_key, task_eik, task_element_id, first) in starts {
            let pending = state::PendingUserTaskTransition {
                event_type: crate::model::TaskListenerEventType::Canceling,
                assignee: None,
                update: None,
                variables: BTreeMap::new(),
                corrections: crate::model::UserTaskCorrections::default(),
                chain: Vec::new(),
                interrupting_boundary: Some(deferral.clone()),
            };
            events.extend(self.start_task_listener_chain(
                user_task_key,
                instance_key,
                task_eik,
                &task_element_id,
                crate::model::TaskListenerEventType::Canceling,
                pending,
                &first,
                None,
            ));
        }
        Some(events)
    }

    /// Whether `job` is ordinary work frozen by a deferred interrupting
    /// boundary (#3464): it sits in the boundary's frozen scope and is not a
    /// `canceling` task-listener job (the only work that may advance there).
    /// The single eligibility rule shared by job selection
    /// (`select_activatable_job_keys`) and the replicated activation apply,
    /// so a worker never leases interrupted work whose completion would be
    /// rejected.
    pub(crate) fn job_frozen_by_deferred_boundary(&self, job: &crate::state::Job) -> bool {
        !matches!(
            job.kind,
            crate::state::JobKind::TaskListener {
                event_type: crate::model::TaskListenerEventType::Canceling,
                ..
            }
        ) && self.in_deferred_boundary_scope(job.instance_key, job.element_instance_key)
    }

    /// Rejects an externally-driven command that would advance ordinary work
    /// inside a deferred interrupting boundary's scope (#3464). The boundary
    /// already fired, so only its `canceling` task-listener chains may settle;
    /// a job outcome (completion or a thrown error caught by a nested boundary)
    /// or an ad-hoc activation turn (`cancelRemainingInstances`) there runs in
    /// the command handler, before any step guard, and could tear a chain down
    /// and discard the boundary's saved continuation. `None` until the latch is
    /// recorded, so a cluster that never deferred pays nothing.
    pub(crate) fn deferred_boundary_rejection(
        &self,
        command: &crate::Command,
    ) -> Option<EngineError> {
        use crate::Command as C;
        if !self.state.boundary_canceling_listeners_latched {
            return None;
        }
        match command {
            C::CompleteJob { job_key, .. } | C::ThrowJobError { job_key, .. } => {
                let job = self.state.jobs.get(job_key)?;
                // An already-settled job (e.g. a listener that completed
                // before the boundary deferred) falls through to the
                // handler's idempotent-replay / conflict / not-found checks,
                // so a retried settlement keeps its answer (#3464 review).
                if !job.state.is_live() {
                    return None;
                }
                // Only a `canceling` listener's *completion* advances its
                // chain; a thrown error from it could tear down a nested
                // error-boundary scope without advancing the chain.
                let canceling_listener = matches!(command, C::CompleteJob { .. })
                    && matches!(
                        job.kind,
                        crate::state::JobKind::TaskListener {
                            event_type: crate::model::TaskListenerEventType::Canceling,
                            ..
                        }
                    );
                (!canceling_listener
                    && self.in_deferred_boundary_scope(job.instance_key, job.element_instance_key))
                .then_some(EngineError::JobNotActive { job_key: *job_key })
            }
            // A user-task completion / assignment / update inside the frozen
            // scope would record interrupted work as completed (and propagate
            // its variables) or mutate a task the boundary already interrupted.
            // A task with its own `canceling` chain is already rejected by its
            // pending transition; a sibling without one is rejected here.
            C::CompleteUserTask { user_task_key, .. }
            | C::AssignUserTask { user_task_key, .. }
            | C::UnassignUserTask { user_task_key }
            | C::UpdateUserTask { user_task_key, .. } => {
                let task = self.state.user_tasks.get(user_task_key)?;
                self.in_deferred_boundary_scope(task.instance_key, task.element_instance_key)
                    .then_some(EngineError::UserTaskNotActive {
                        user_task_key: *user_task_key,
                    })
            }
            C::ActivateAdHocActivities {
                ad_hoc_instance_key,
                ..
            } => self
                .state
                .instances
                .iter()
                .find(|(_, inst)| inst.adhoc_instances.contains_key(ad_hoc_instance_key))
                .filter(|(ik, _)| self.in_deferred_boundary_scope(**ik, *ad_hoc_instance_key))
                .map(|_| EngineError::AdHocSubProcessNotFound {
                    ad_hoc_instance_key: *ad_hoc_instance_key,
                }),
            _ => None,
        }
    }

    /// Whether a message/signal subscription held by `element_instance_key`
    /// must take nothing because it sits in a deferred boundary's frozen scope
    /// (#3464). The single gate every correlation path (local, buffered,
    /// routed message delivery and signal broadcast) consults *before* any
    /// payload merge, so a frozen catch can neither advance nor rewrite
    /// process variables while `canceling` listeners run.
    pub(crate) fn subscription_frozen(&self, instance_key: Key, element_instance_key: Key) -> bool {
        self.in_deferred_boundary_scope(instance_key, element_instance_key)
    }

    /// Whether `scope` (an element instance of `instance_key`) is the element
    /// of a deferred interrupting boundary (#3464), or nested in one. Such a
    /// scope is frozen: the boundary already fired, so nothing but its
    /// `canceling` listener chains may advance until the last one drains.
    /// `false` until the `boundary-canceling-listeners-v1` latch is recorded,
    /// so the check costs nothing on a cluster that never deferred.
    pub(crate) fn in_deferred_boundary_scope(&self, instance_key: Key, scope: Key) -> bool {
        if !self.state.boundary_canceling_listeners_latched || scope == 0 {
            return false;
        }
        // A deferral always runs its task's `canceling` chain, so walk only
        // the instance's indexed canceling tasks, never every retained task
        // (#3464 review).
        self.state.canceling_user_tasks_of(instance_key).any(|t| {
            t.pending
                .as_ref()
                .and_then(|p| p.interrupting_boundary.as_ref())
                .is_some_and(|d| {
                    d.element_instance_key == scope
                        || self.is_ancestor_element_instance(
                            instance_key,
                            d.element_instance_key,
                            scope,
                        )
                })
        })
    }

    /// Interrupts the activity `element_instance_key`/`element_id` because an
    /// interrupting timer or message boundary fired on it: tears down the work it
    /// owns, terminates its element instance, and disarms any sibling boundaries.
    /// A service task's job is cancelled; a sub-process's whole inner token scope
    /// is terminated; a call activity's spawned child instance is cancelled. The
    /// caller then routes the boundary's outgoing flow.
    pub(crate) fn interrupt_activity_via_boundary(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
    ) {
        // Zeebe writes the interrupted activity's TERMINATING before tearing
        // down anything it owns (its job, inner scope, called child), and its
        // TERMINATED after (#1535).
        let [terminating, terminated] =
            termination_events(instance_key, element_instance_key, element_id.to_string());
        self.emit(log, terminating);
        if self.is_multi_instance_body(instance_key, element_instance_key) {
            // An interrupting boundary attached to a multi-instance activity is
            // armed on its BODY (`run_mi_body_activation`), so `element_instance_key`
            // here is the multi-instance body — not one child. Interrupting it must
            // tear down the WHOLE loop: every still-active child of every kind (its
            // job, sub-process scope, ad-hoc inner scope, or call-activity child)
            // and the body's own runtime record. `terminate_subprocess_scope`
            // sweeps each descendant child generically — that is precisely the
            // per-descendant-kind teardown `scope_teardown_events` was built for —
            // so the sub-process / ad-hoc / call-activity / service-task branches
            // do not need re-implementing per child. It clears each child token via
            // `ElementCompleted`, but `MultiInstanceState.active` is only ever
            // cleared by `MultiInstanceChildCompleted` / `MultiInstanceCompleted`
            // (never `ElementCompleted`, `state.rs`), so we must drop the body's
            // runtime record explicitly — otherwise the terminated loop keeps a
            // stale active-child set and the MI body holds the process open after
            // the boundary flow finishes (#1170). `scope_teardown_events` emits
            // `MultiInstanceCompleted` only for a *nested* MI body it finds among
            // the descendants, never for the scope root itself, so this is the
            // body's own clear.
            //
            // Cancel the body's OWN execution-listener job first, if one is live.
            // The boundary is armed before the body's `start`-listener gate
            // (`run_mi_body_activation`), and the body parks on a start/end
            // listener job while its chain runs, so firing during a listener would
            // otherwise leave that job live on a removed body — mirrors the ad-hoc
            // container branch below.
            if let Some(job_key) = self.active_job_on(element_instance_key) {
                self.emit(
                    log,
                    Event::JobCanceled {
                        job_key,
                        instance_key,
                        canceled_at: self.now,
                        deadline: None, // stamped centrally in `emit` (#1440)
                    },
                );
            }
            // An incident sitting on the body ROOT itself is resolved by the
            // common tail below (one canonical site for every branch, #1508).
            self.terminate_subprocess_scope(log, instance_key, element_instance_key);
            self.emit(
                log,
                Event::MultiInstanceCompleted {
                    instance_key,
                    body_key: element_instance_key,
                },
            );
        } else if self.is_subprocess(instance_key, element_id) {
            // Cancel every job/timer/subscription inside the sub-process and
            // complete its inner element instances first.
            self.terminate_subprocess_scope(log, instance_key, element_instance_key);
        } else if self.is_adhoc_container(instance_key, element_instance_key) {
            // An ad-hoc sub-process (#1155) is a job-backed activity whose
            // activated tools live in its own inner scope (each tool hangs off a
            // dedicated `#innerInstance` parented to the container). An
            // interrupting boundary must tear down that scope — the tool, its
            // `#innerInstance`, and any open user task — exactly like a plain
            // sub-process, otherwise the container leaves the flow via the
            // boundary while its inner tokens survive and the instance hangs
            // `Active` forever. Cancel the container's own agent job (if one is
            // still in play), sweep the inner scope, then drop the container's
            // ad-hoc runtime record so a still-queued `ActivateAdHocTool` cannot
            // mint a tool into the dead container (mirrors the dead-scope guard
            // in `scope_teardown_events`).
            if let Some(job_key) = self.active_job_on(element_instance_key) {
                self.emit(
                    log,
                    Event::JobCanceled {
                        job_key,
                        instance_key,
                        canceled_at: self.now,
                        deadline: None, // stamped centrally in `emit` (#1440)
                    },
                );
            }
            self.terminate_subprocess_scope(log, instance_key, element_instance_key);
            self.emit(
                log,
                Event::AdHocCompleted {
                    instance_key,
                    container_key: element_instance_key,
                    cancelled: true,
                },
            );
        } else if let Some(child) = self.call_activity_child_of(element_instance_key) {
            // A call activity parks its token on a distinct child process
            // instance (Zeebe parity). Interrupting the call activity via a
            // boundary event must cancel that child too — the parent token is
            // about to leave via the boundary flow, so a surviving child would
            // be orphaned (running with nothing left to complete it). The
            // command tail's `cascade_cancel_children` reaps any transitive
            // grandchildren off the `ProcessInstanceTerminated` emitted here.
            self.discard_and_terminate_instance(log, child);
        } else if let Some(job_key) = self.active_job_on(element_instance_key) {
            self.emit(
                log,
                Event::JobCanceled {
                    job_key,
                    instance_key,
                    canceled_at: self.now,
                    deadline: None, // stamped centrally in `emit` (#1440)
                },
            );
        }
        // Withdraw the interrupted element's OWN message subscription — a
        // message receive task (#2751) waits on one, keyed to itself — so a
        // later message cannot correlate to the terminated task. An element
        // that holds none yields nothing.
        for ev in self.cancel_own_message_subscriptions_on(element_instance_key) {
            self.emit(log, ev);
        }
        // Cancel a resting user task on the interrupted element (#1535, Zeebe
        // parity: `USER_TASK CANCELED` precedes the task's TERMINATED). The
        // token removal alone leaves the task `Created` — still listed,
        // claimable and completable against a vanished element. A non-user-task
        // element yields nothing.
        for ev in self.cancel_created_user_tasks_on(element_instance_key, None) {
            self.emit(log, ev);
        }
        // Resolve every ACTIVE incident parked on the interrupted element
        // instance itself — once, unconditionally, for every branch above
        // (#1508, Zeebe parity: terminating an element resolves its incidents).
        // `terminate_subprocess_scope` resolves only *descendant* incidents
        // (`scope_teardown_events` -> `resolve_incidents_on`), never the scope
        // root's, and `ElementCompleted` touches no incident state — so without
        // this the completed element kept a stale ACTIVE incident whose job is
        // already `CANCELED` (unresolvable: `UpdateJobRetries` 409s on a
        // non-active job) and a stale `hasIncident` on the instance. Emitted
        // here — after the branch-specific teardown and its `JobCanceled`, so
        // the `IncidentResolved` reducer's `Failed`-only job-resurrection guard
        // leaves the just-cancelled job terminal, and before the element's own
        // `ElementCompleting`/`ElementCompleted`. An element carrying no
        // incident yields nothing, so the common case is byte-identical.
        for ev in self.resolve_incidents_on(instance_key, element_instance_key) {
            self.emit(log, ev);
        }
        self.emit(log, terminated);
        // Disarm any sibling boundary timers and message subscriptions on it.
        for event in self.cancel_boundary_timers_on(element_instance_key) {
            self.emit(log, event);
        }
        for event in self.cancel_boundary_message_subscriptions_on(element_instance_key) {
            self.emit(log, event);
        }
        for event in self.cancel_boundary_signal_subscriptions_on(element_instance_key) {
            self.emit(log, event);
        }
        for event in self.cancel_boundary_conditional_subscriptions_on(element_instance_key) {
            self.emit(log, event);
        }
    }

    /// Disarms every boundary event armed on `element_instance_key` — timers,
    /// message, signal and conditional subscriptions — for an activity leaving
    /// the flow normally. The one place that enumerates the four boundary
    /// trigger kinds for a normal completion.
    pub(crate) fn disarm_boundaries_on(&self, element_instance_key: Key) -> Vec<Event> {
        let mut events = self.cancel_boundary_timers_on(element_instance_key);
        events.extend(self.cancel_boundary_message_subscriptions_on(element_instance_key));
        events.extend(self.cancel_boundary_signal_subscriptions_on(element_instance_key));
        events.extend(self.cancel_boundary_conditional_subscriptions_on(element_instance_key));
        events
    }

    /// Cancels every armed (`Created`) boundary timer resting on
    /// `element_instance_key` (interrupting or non-interrupting), returning the
    /// `TimerCanceled` events. Called when the guarded activity leaves the flow
    /// another way (it completed normally or a different boundary interrupted
    /// it), so a stale timer never fires later.
    pub(crate) fn cancel_boundary_timers_on(&self, element_instance_key: Key) -> Vec<Event> {
        let timers: Vec<&state::Timer> = self
            .state
            .timers_on(element_instance_key)
            .filter(|t| {
                t.state == state::TimerState::Created
                    && matches!(
                        t.kind,
                        state::TimerKind::InterruptingBoundary { .. }
                            | state::TimerKind::NonInterruptingBoundary { .. }
                    )
            })
            .collect();
        timers
            .into_iter()
            .map(|t| Event::TimerCanceled {
                timer_key: t.key,
                instance_key: t.instance_key,
                element_instance_key: t.element_instance_key,
                element_id: t.element_id.clone(),
            })
            .collect()
    }

    /// Cancels every open boundary message subscription resting on
    /// `element_instance_key` (interrupting or non-interrupting), returning the
    /// `MessageSubscriptionCanceled` events. Called when the guarded activity
    /// leaves the flow another way (it completed normally or a different boundary
    /// interrupted it), so a stale subscription never correlates later.
    pub(crate) fn cancel_boundary_message_subscriptions_on(
        &self,
        element_instance_key: Key,
    ) -> Vec<Event> {
        let subs: Vec<&state::MessageSubscription> = self
            .state
            .message_subscriptions_on(element_instance_key)
            .filter(|s| {
                matches!(
                    s.state,
                    state::MessageSubscriptionState::Open
                        | state::MessageSubscriptionState::Opening
                ) && matches!(
                    s.kind,
                    state::MessageSubscriptionKind::InterruptingBoundary { .. }
                        | state::MessageSubscriptionKind::NonInterruptingBoundary { .. }
                )
            })
            .collect();
        subs.into_iter()
            .map(Self::disarm_subscription_event)
            .collect()
    }

    /// Cancels the open `IntermediateCatch` message subscription(s) owned by
    /// `element_instance_key` itself (a message receive task's wait, #2751),
    /// returning the disarm events. The boundary subscriptions on the same
    /// key are left to [`Self::cancel_boundary_message_subscriptions_on`].
    pub(crate) fn cancel_own_message_subscriptions_on(
        &self,
        element_instance_key: Key,
    ) -> Vec<Event> {
        let subs: Vec<&state::MessageSubscription> = self
            .state
            .message_subscriptions_on(element_instance_key)
            .filter(|s| {
                matches!(
                    s.state,
                    state::MessageSubscriptionState::Open
                        | state::MessageSubscriptionState::Opening
                ) && s.kind == state::MessageSubscriptionKind::IntermediateCatch
            })
            .collect();
        subs.into_iter()
            .map(Self::disarm_subscription_event)
            .collect()
    }

    /// Cancels every open boundary signal subscription resting on
    /// `element_instance_key`, returning the `SignalSubscriptionCanceled` events.
    /// Mirrors [`Self::cancel_boundary_message_subscriptions_on`].
    pub(crate) fn cancel_boundary_signal_subscriptions_on(
        &self,
        element_instance_key: Key,
    ) -> Vec<Event> {
        let subs: Vec<&state::SignalSubscription> = self
            .state
            .signal_subscriptions_on(element_instance_key)
            .filter(|s| {
                s.state == state::MessageSubscriptionState::Open
                    && matches!(
                        s.kind,
                        state::MessageSubscriptionKind::InterruptingBoundary { .. }
                            | state::MessageSubscriptionKind::NonInterruptingBoundary { .. }
                    )
            })
            .collect();
        subs.into_iter()
            .map(|s| Event::SignalSubscriptionCanceled {
                subscription_key: s.key,
                instance_key: s.instance_key,
                element_instance_key: s.element_instance_key,
                element_id: s.element_id.clone(),
            })
            .collect()
    }

    /// Cancels every open boundary conditional subscription resting on
    /// `element_instance_key`, returning the `ConditionalSubscriptionCanceled`
    /// events. Mirrors [`Self::cancel_boundary_signal_subscriptions_on`].
    pub(crate) fn cancel_boundary_conditional_subscriptions_on(
        &self,
        element_instance_key: Key,
    ) -> Vec<Event> {
        let subs: Vec<&state::ConditionalSubscription> = self
            .state
            .conditional_subscriptions_on(element_instance_key)
            .filter(|s| {
                s.state == state::MessageSubscriptionState::Open
                    && matches!(
                        s.kind,
                        state::MessageSubscriptionKind::InterruptingBoundary { .. }
                            | state::MessageSubscriptionKind::NonInterruptingBoundary { .. }
                    )
            })
            .collect();
        subs.into_iter()
            .map(|s| Event::ConditionalSubscriptionCanceled {
                subscription_key: s.key,
                instance_key: s.instance_key,
                element_instance_key: s.element_instance_key,
                element_id: s.element_id.clone(),
            })
            .collect()
    }

    /// Cancels every open signal subscription resting on `element_instance_key`
    /// (any kind: boundary or intermediate catch), returning the
    /// `SignalSubscriptionCanceled` events sorted by key.
    pub(crate) fn cancel_all_signal_subscriptions_on(
        &self,
        element_instance_key: Key,
    ) -> Vec<Event> {
        self.cancel_all_signal_subscriptions_with(element_instance_key, None)
    }

    /// [`Self::cancel_all_signal_subscriptions_on`] reading the shared [`TeardownIndex`].
    pub(crate) fn cancel_all_signal_subscriptions_with(
        &self,
        element_instance_key: Key,
        index: Option<&TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let subs: Vec<&state::SignalSubscription> = match index {
            Some(index) => bucket(&index.signal_subscriptions, element_instance_key),
            None => self
                .state
                .signal_subscriptions_on(element_instance_key)
                .filter(|s| signal_sub_open(s))
                .collect(),
        };
        subs.into_iter()
            .map(|s| Event::SignalSubscriptionCanceled {
                subscription_key: s.key,
                instance_key: s.instance_key,
                element_instance_key: s.element_instance_key,
                element_id: s.element_id.clone(),
            })
            .collect()
    }

    /// Cancels every open conditional subscription resting on
    /// `element_instance_key` (any kind), returning the
    /// `ConditionalSubscriptionCanceled` events sorted by key.
    pub(crate) fn cancel_all_conditional_subscriptions_on(
        &self,
        element_instance_key: Key,
    ) -> Vec<Event> {
        self.cancel_all_conditional_subscriptions_with(element_instance_key, None)
    }

    /// [`Self::cancel_all_conditional_subscriptions_on`] reading the shared [`TeardownIndex`].
    pub(crate) fn cancel_all_conditional_subscriptions_with(
        &self,
        element_instance_key: Key,
        index: Option<&TeardownIndex<'_>>,
    ) -> Vec<Event> {
        let subs: Vec<&state::ConditionalSubscription> = match index {
            Some(index) => bucket(&index.conditional_subscriptions, element_instance_key),
            None => self
                .state
                .conditional_subscriptions_on(element_instance_key)
                .filter(|s| conditional_sub_open(s))
                .collect(),
        };
        subs.into_iter()
            .map(|s| Event::ConditionalSubscriptionCanceled {
                subscription_key: s.key,
                instance_key: s.instance_key,
                element_instance_key: s.element_instance_key,
                element_id: s.element_id.clone(),
            })
            .collect()
    }

    /// Terminates a single active element instance as part of a
    /// [`Command::ModifyInstance`] terminate instruction. Tears down whatever
    /// work the element instance owns — a service task's job, a resting user
    /// task, a sub-process's whole inner token scope, armed timers, and open
    /// message/signal/conditional subscriptions (its own catch-event
    /// subscriptions and any attached boundary events) — then terminates its
    /// element instance. Unlike [`Self::interrupt_activity_via_boundary`] this
    /// also cancels a resting user task and works for any active element
    /// instance, not only activities that carry boundary events. User-task
    /// `canceling` listeners are not run: `modify` is an operational action.
    pub(crate) fn terminate_element_instance(
        &mut self,
        log: &mut Vec<Event>,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
    ) {
        // A parked join (#1244) never activated: drop its waiting tokens
        // without an element-instance record.
        if self.is_parked_join(instance_key, element_instance_key) {
            let scope = Some(self.scope_of(instance_key, element_instance_key));
            self.emit(
                log,
                Event::ParallelJoinReset {
                    instance_key,
                    element_id: element_id.to_string(),
                    scope,
                },
            );
            return;
        }
        // TERMINATING before the owned work is torn down, TERMINATED after
        // (#1535, Zeebe parity).
        let [terminating, terminated] =
            termination_events(instance_key, element_instance_key, element_id.to_string());
        self.emit(log, terminating);
        // Any element instance that owns an inner scope — a sub-process, a
        // multi-instance body (its children), an ad-hoc container (its tools) —
        // has that whole scope torn down; a call activity's child process
        // instance is terminated with it. The root's own runtime record (its
        // job, parked incidents, MI / ad-hoc bookkeeping) is then cleared by
        // `boundary_root_teardown_events`.
        if self.is_subprocess(instance_key, element_id)
            || self.is_multi_instance_body(instance_key, element_instance_key)
            || self.is_adhoc_container(instance_key, element_instance_key)
        {
            self.terminate_subprocess_scope(log, instance_key, element_instance_key);
        }
        for event in self.adhoc_inner_scope_teardown(instance_key, element_instance_key) {
            self.emit(log, event);
        }
        if let Some(child) = self.call_activity_child_of(element_instance_key) {
            for event in self.discard_instance_events(child) {
                self.emit(log, event);
            }
        }
        for event in self.boundary_root_teardown_events(instance_key, element_instance_key) {
            self.emit(log, event);
        }

        let mut user_task_keys: Vec<Key> = self
            .state
            .user_tasks
            .values()
            .filter(|t| {
                t.instance_key == instance_key
                    && t.element_instance_key == element_instance_key
                    && t.state == state::UserTaskState::Created
            })
            .map(|t| t.key)
            .collect();
        user_task_keys.sort_unstable();
        for user_task_key in user_task_keys {
            self.emit(
                log,
                Event::UserTaskCanceled {
                    user_task_key,
                    instance_key,
                    canceled_at: self.now,
                },
            );
        }

        for event in self.cancel_all_timers_on(element_instance_key) {
            self.emit(log, event);
        }
        for event in self.cancel_all_subscriptions_on(element_instance_key) {
            self.emit(log, event);
        }
        for event in self.cancel_all_signal_subscriptions_on(element_instance_key) {
            self.emit(log, event);
        }
        for event in self.cancel_all_conditional_subscriptions_on(element_instance_key) {
            self.emit(log, event);
        }
        // A terminated waiting join must not keep its arrivals: reset its
        // `join_counts`/`join_flow_arrivals`/`join_instances` bookkeeping exactly
        // as descendant-scope teardown does, so a later arrival cannot fire it
        // against the cancelled branch's token.
        let eik_scope = self.scope_of(instance_key, element_instance_key);
        if self.join_eik(instance_key, eik_scope, element_id) == Some(element_instance_key) {
            self.emit(
                log,
                Event::ParallelJoinReset {
                    instance_key,
                    element_id: element_id.to_string(),
                    scope: Some(eik_scope),
                },
            );
        }

        self.emit(log, terminated);
    }
}

/// The lifecycle records of an element instance torn down WITHOUT completing
/// (#1535): an activity interrupted by an interrupting boundary event or event
/// sub-process, a descendant swept by a scope teardown, or an element
/// terminated by a modification. Zeebe writes `ELEMENT_TERMINATING` /
/// `ELEMENT_TERMINATED` for these — never `ELEMENT_COMPLETING`/`COMPLETED`,
/// which drive different listeners, metrics and compensation eligibility. The
/// single canonical constructor for every teardown site.
pub(crate) fn termination_events(
    instance_key: Key,
    element_instance_key: Key,
    element_id: ElementId,
) -> [Event; 2] {
    [
        Event::ElementTerminating {
            instance_key,
            element_instance_key,
            element_id: element_id.clone(),
        },
        Event::ElementTerminated {
            instance_key,
            element_instance_key,
            element_id,
            ended_at: 0,
        },
    ]
}

/// Where a thrown error / escalation is caught (see
/// [`Engine::resolve_throw_catch`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ThrowCatch {
    /// A boundary event `boundary_id` attached to the activity
    /// `caught_element_id` (element instance `caught_eik`).
    Boundary {
        boundary_id: ElementId,
        caught_eik: Key,
        caught_element_id: ElementId,
        interrupting: bool,
    },
    /// The event sub-process `esp_id` hosted by scope `scope_eik` (`0` = the
    /// process root).
    EventSubProcess {
        scope_eik: Key,
        esp_id: ElementId,
        interrupting: bool,
    },
}

/// The collector half of the whole-scope compensation order (#2711): maps each
/// subscription `(scope key, element instance key, is scope subscription)`, in
/// creation order, to the dense parent index
/// `compensation_order::trigger_order` takes — `n` (the subscription count)
/// when it was recorded in the throw scope `root` or in `enclosing`, the scope
/// around a throw's event sub-process (#4798), `j` when it was recorded
/// inside the scope subscription `j` (the first one with that element instance
/// key), and `usize::MAX` for a scope the throw does not reach.
pub(crate) fn compensation_parents(
    subs: impl ExactSizeIterator<Item = (Key, Key, bool)> + Clone,
    root: Key,
    enclosing: Option<Key>,
) -> Vec<usize> {
    let n = subs.len();
    let mut scope_index: BTreeMap<Key, usize> = BTreeMap::new();
    for (j, (_, element_instance_key, is_scope)) in subs.clone().enumerate() {
        if is_scope {
            scope_index.entry(element_instance_key).or_insert(j);
        }
    }
    subs.map(|(scope, _, _)| {
        if scope == root || Some(scope) == enclosing {
            n
        } else {
            scope_index.get(&scope).copied().unwrap_or(usize::MAX)
        }
    })
    .collect()
}
