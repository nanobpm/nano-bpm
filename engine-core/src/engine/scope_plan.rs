//! The cached plan of a pending staged scope teardown (#4799).
//!
//! A teardown whose output exceeds the fan-out byte budget runs as a chain of
//! `ContinueFanout` chunks. Each chunk needs the scope's innermost members,
//! newest first, and its containers still to announce, shallowest first.
//! Deriving them reads the whole remaining scope, so a teardown of `S`
//! members in `C` chunks cost `O(S x C)`.
//!
//! [`ScopePlan`] holds both lists for one pending
//! [`state::FanoutContinuation::ScopeTeardown`]. It is derived on the first
//! chunk that needs it and then kept in step by [`Engine::scope_plans_before`]
//! / [`Engine::scope_plans_after`], which run around every `state::apply` of a
//! command, so a chunk pays only for what it emits.
//!
//! The plan is an accelerator, never a second source of truth: it is neither
//! journaled nor snapshotted, and it always equals [`ScopePlan::derive`] over
//! the current state, so a replica that has to derive it afresh emits the
//! same events. Any change the observer cannot attribute to one element
//! instance leaving the scope drops the plan. A path that changes state
//! without an event drops the plans it concerns: those of the instances it
//! moves ([`Engine::forget_scope_plans_on`]), or all of them. Tests compare
//! each plan with a fresh derivation after every command.

use std::collections::{BTreeMap, BTreeSet};

use super::boundary::{
    conditional_sub_open, job_in_play, message_sub_open, signal_sub_open, timer_live,
    user_task_live, TeardownIndex,
};
use super::drain_watch::scope_entry_key;
use super::fanout::memoized_depth;
use super::Engine;
use crate::event::Event;
use crate::model::ElementId;
use crate::state::{self, FanoutContinuation, Key, ProcessInstance};

/// The scope an interrupting signal recipient's trigger tears down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ScopeTarget {
    pub(super) instance_key: Key,
    /// The attached activity of an interrupting boundary, or the host scope
    /// of an interrupting event sub-process (`0`: the process root).
    pub(super) scope_eik: Key,
    /// Whether the trigger terminates `scope_eik` too (a boundary), which
    /// also drops the compensation state scoped to what it tears down.
    pub(super) includes_scope: bool,
}

/// What the chunks of one scope teardown still have to do.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ScopePlan {
    pub(super) target: ScopeTarget,
    /// Every member with its enclosing scope (`0`: the process root).
    parents: BTreeMap<Key, Key>,
    /// How many members rest directly inside each member that has any.
    nested: BTreeMap<Key, usize>,
    /// The depth inside the scope of every member that held others when the
    /// plan was derived. A member never moves, so it stays true.
    depths: BTreeMap<Key, usize>,
    /// How many live called instances each member parks. Like `user_tasks`
    /// and `incidents`, it leaves out the rest of the instance: one plan is
    /// kept per pending teardown, so sibling scopes would each copy it.
    calling: BTreeMap<Key, usize>,
    /// The members with nothing nested inside them and no called instance.
    leaves: BTreeSet<Key>,
    /// The members holding others whose `ElementTerminating` no pending
    /// continuation records, by depth inside the scope, then key.
    outstanding: BTreeSet<(usize, Key)>,
    /// User tasks and incidents by member. A superset of the live ones: a
    /// reader still checks each record's state.
    user_tasks: BTreeMap<Key, BTreeSet<Key>>,
    incidents: BTreeMap<Key, BTreeSet<Key>>,
}

impl ScopePlan {
    /// The plan of tearing down `members` (sorted) of `target`, from state.
    pub(super) fn derive(engine: &Engine, target: ScopeTarget, members: &[Key]) -> Self {
        let instance_key = target.instance_key;
        let parents: BTreeMap<Key, Key> = members
            .iter()
            .map(|m| (*m, engine.scope_of(instance_key, *m)))
            .collect();
        let mut nested: BTreeMap<Key, usize> = BTreeMap::new();
        for parent in parents.values().filter(|p| parents.contains_key(p)) {
            let count = nested.entry(*parent).or_insert(0);
            *count = count.saturating_add(1);
        }
        let mut calling: BTreeMap<Key, usize> = BTreeMap::new();
        for child in engine
            .state
            .children_by_parent
            .get(&instance_key)
            .into_iter()
            .flatten()
        {
            if let Some((_, call)) = engine
                .live_call_of(*child)
                .filter(|(_, call)| parents.contains_key(call))
            {
                let count = calling.entry(call).or_insert(0);
                *count = count.saturating_add(1);
            }
        }
        let leaves = members
            .iter()
            .copied()
            .filter(|m| !nested.contains_key(m) && !calling.contains_key(m))
            .collect();
        let mut user_tasks: BTreeMap<Key, BTreeSet<Key>> = BTreeMap::new();
        for task in engine.state.user_tasks_of(instance_key) {
            if user_task_live(task) && parents.contains_key(&task.element_instance_key) {
                user_tasks
                    .entry(task.element_instance_key)
                    .or_default()
                    .insert(task.key);
            }
        }
        let mut incidents: BTreeMap<Key, BTreeSet<Key>> = BTreeMap::new();
        if let Some(instance) = engine.state.instances.get(&instance_key) {
            for incident in instance
                .incidents
                .iter()
                .filter_map(|k| engine.state.incidents.get(k))
                .filter(|i| parents.contains_key(&i.element_instance_key))
            {
                incidents
                    .entry(incident.element_instance_key)
                    .or_default()
                    .insert(incident.key);
            }
        }
        let mut plan = Self {
            target,
            parents,
            nested,
            depths: BTreeMap::new(),
            calling,
            leaves,
            outstanding: BTreeSet::new(),
            user_tasks,
            incidents,
        };
        let mut walked = BTreeMap::new();
        plan.depths = plan
            .nested
            .keys()
            .map(|m| (*m, plan.walk_depth(*m, &mut walked)))
            .collect();
        plan.outstanding = plan
            .containers(|m| !engine.state.scope_teardown_has_announced(instance_key, m))
            .into_iter()
            .collect();
        plan
    }

    /// The members holding others that pass `keep`, each with its depth
    /// inside the scope (the members between it and the scope), shallowest
    /// first.
    pub(super) fn containers(&self, keep: impl Fn(Key) -> bool) -> Vec<(usize, Key)> {
        let mut out: Vec<(usize, Key)> = self
            .nested
            .keys()
            .filter(|m| keep(**m))
            .map(|m| (self.depth_of(*m), *m))
            .collect();
        out.sort_unstable();
        out
    }

    fn depth_of(&self, member: Key) -> usize {
        self.depths.get(&member).copied().unwrap_or(0)
    }

    /// Shared ancestors are walked once (#4058).
    fn walk_depth(&self, member: Key, depths: &mut BTreeMap<Key, usize>) -> usize {
        memoized_depth(member, self.parents.len(), depths, |k| {
            self.parents
                .get(&k)
                .copied()
                .filter(|p| self.parents.contains_key(p))
        })
    }

    /// Records that `member` left the scope. `false` when something is still
    /// nested inside it: what that leaves in the scope takes a derivation.
    fn remove(&mut self, member: Key) -> bool {
        if self.nested.contains_key(&member) {
            return false;
        }
        let Some(parent) = self.parents.remove(&member) else {
            return true;
        };
        self.leaves.remove(&member);
        self.user_tasks.remove(&member);
        self.incidents.remove(&member);
        self.calling.remove(&member);
        let emptied = match self.nested.get_mut(&parent) {
            Some(count) => {
                *count = count.saturating_sub(1);
                *count == 0
            }
            None => false,
        };
        if emptied {
            // A container nothing is left in is torn down like any leaf.
            let depth = self.depth_of(parent);
            self.outstanding.remove(&(depth, parent));
            self.nested.remove(&parent);
            self.refresh_leaf(parent);
        }
        true
    }

    fn refresh_leaf(&mut self, member: Key) {
        if self.parents.contains_key(&member)
            && !self.nested.contains_key(&member)
            && !self.calling.contains_key(&member)
        {
            self.leaves.insert(member);
        } else {
            self.leaves.remove(&member);
        }
    }

    /// Records whether a pending continuation announces `member`.
    fn set_announced(&mut self, member: Key, announced: bool) {
        if !self.nested.contains_key(&member) {
            return;
        }
        let entry = (self.depth_of(member), member);
        if announced {
            self.outstanding.remove(&entry);
        } else {
            self.outstanding.insert(entry);
        }
    }

    /// Records that a called instance of `call` started or stopped living.
    /// Ignored when `call` is not a member.
    fn set_call(&mut self, call: Key, live: bool) {
        if !self.parents.contains_key(&call) {
            return;
        }
        let count = self.calling.entry(call).or_insert(0);
        *count = if live {
            count.saturating_add(1)
        } else {
            count.saturating_sub(1)
        };
        if *count == 0 {
            self.calling.remove(&call);
        }
        self.refresh_leaf(call);
    }

    /// The enclosing scope `key` has as a member of `instance`'s scope, if
    /// it is one. The process root holds every live element instance.
    fn parent_in(&self, instance: &ProcessInstance, key: Key) -> Option<Key> {
        let scope = instance.scopes.get(&key).copied();
        if self.target.scope_eik == 0 {
            let live = scope.is_some()
                || instance.active.contains_key(&key)
                || instance.parked_joins.contains(&key);
            return live.then(|| scope.unwrap_or(0));
        }
        scope.filter(|s| *s == self.target.scope_eik || self.parents.contains_key(s))
    }

    /// The element instances the plan keeps user tasks, incidents and called
    /// instances of.
    #[cfg(test)]
    pub(super) fn resource_holders(&self) -> [(&'static str, BTreeSet<Key>); 3] {
        [
            ("user tasks", self.user_tasks.keys().copied().collect()),
            ("incidents", self.incidents.keys().copied().collect()),
            ("calls", self.calling.keys().copied().collect()),
        ]
    }
}

#[cfg(test)]
thread_local! {
    /// The cached plans, and kept child counts of the drain sweep, that
    /// commands visited to maintain them (#4799).
    pub(crate) static CACHE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn count_cache_visit() {
    CACHE_VISITS.with(|c| c.set(c.get().saturating_add(1)));
}

/// The cached plans, by subscription key, with an index by the instance each
/// tears down in: an event only visits the plans of the instances it
/// concerns, however many teardowns are pending elsewhere.
#[derive(Debug, Default)]
pub(super) struct ScopePlans {
    plans: BTreeMap<Key, ScopePlan>,
    /// `(instance, subscription)` of every entry of `plans`.
    by_instance: BTreeSet<(Key, Key)>,
}

impl ScopePlans {
    pub(super) fn is_empty(&self) -> bool {
        self.plans.is_empty()
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.plans.len()
    }

    pub(super) fn get(&self, subscription_key: &Key) -> Option<&ScopePlan> {
        self.plans.get(subscription_key)
    }

    fn insert(&mut self, subscription_key: Key, plan: ScopePlan) {
        self.remove(&subscription_key);
        self.by_instance
            .insert((plan.target.instance_key, subscription_key));
        self.plans.insert(subscription_key, plan);
    }

    fn remove(&mut self, subscription_key: &Key) {
        if let Some(plan) = self.plans.remove(subscription_key) {
            self.by_instance
                .remove(&(plan.target.instance_key, *subscription_key));
        }
    }

    fn clear(&mut self) {
        self.plans.clear();
        self.by_instance.clear();
    }

    /// Updates every plan of `instance_key`, dropping those `keep` refuses.
    fn update_in(&mut self, instance_key: Key, mut keep: impl FnMut(&mut ScopePlan) -> bool) {
        let subscriptions: Vec<Key> = self
            .by_instance
            .range((instance_key, Key::MIN)..=(instance_key, Key::MAX))
            .map(|(_, subscription_key)| *subscription_key)
            .collect();
        for subscription_key in subscriptions {
            #[cfg(test)]
            count_cache_visit();
            if !self.plans.get_mut(&subscription_key).is_some_and(&mut keep) {
                self.remove(&subscription_key);
            }
        }
    }
}

/// How many element instances an instance registers, by map.
type Registered = [usize; 3];

fn registered(instance: &ProcessInstance) -> Registered {
    [
        instance.active.len(),
        instance.scopes.len(),
        instance.parked_joins.len(),
    ]
}

/// How much of [`Registered`] is `key`'s own.
fn registered_by(instance: &ProcessInstance, key: Key) -> Registered {
    [
        usize::from(instance.active.contains_key(&key)),
        usize::from(instance.scopes.contains_key(&key)),
        usize::from(instance.parked_joins.contains(&key)),
    ]
}

/// What the pending plans depend on, read before an event is applied.
pub(super) struct PlanObservation {
    instance_key: Option<Key>,
    /// The one element instance the event may add to or drop from its
    /// instance, and that instance's sizes without it.
    element: Option<Key>,
    others: Option<Registered>,
    /// The live call the event's instance answers.
    call: Option<(Key, Key)>,
    /// The scope teardown record the event replaces or clears.
    replaced: Option<(Key, Vec<Key>)>,
}

impl Engine {
    /// The call activity `(instance, element instance)` whose live called
    /// instance `instance_key` is.
    fn live_call_of(&self, instance_key: Key) -> Option<(Key, Key)> {
        let child = self.state.instances.get(&instance_key)?;
        if !Self::is_live_child(child) {
            return None;
        }
        Some((
            child.parent_process_instance_key?,
            child.parent_element_instance_key?,
        ))
    }

    /// The sizes of `instance_key`'s maps, not counting `element`.
    fn registered_besides(&self, instance_key: Key, element: Option<Key>) -> Option<Registered> {
        let instance = self.state.instances.get(&instance_key)?;
        let own = element.map_or([0; 3], |e| registered_by(instance, e));
        let [a, s, p] = registered(instance);
        let [oa, os, op] = own;
        Some([
            a.saturating_sub(oa),
            s.saturating_sub(os),
            p.saturating_sub(op),
        ])
    }

    /// The scope teardown record pending at `key`: its instance and what it
    /// announces.
    fn announced_at(&self, key: Key) -> Option<(Key, Vec<Key>)> {
        match self.state.pending_fanouts.get(&key) {
            Some(FanoutContinuation::ScopeTeardown {
                instance_key,
                announced,
                ..
            }) => Some((*instance_key, announced.clone())),
            _ => None,
        }
    }

    /// Reads what `event` may change of the pending plans, before
    /// `state::apply`. `None` while there is no plan to keep.
    pub(super) fn scope_plans_before(&self, event: &Event) -> Option<PlanObservation> {
        if self.scope_plans.is_empty() {
            return None;
        }
        let instance_key = event.instance_key();
        let element = match event {
            Event::ParallelJoinReset {
                instance_key,
                element_id,
                scope: Some(scope),
            } => self.join_eik(*instance_key, *scope, element_id),
            _ => scope_entry_key(event).map(|(_, element)| element),
        };
        Some(PlanObservation {
            instance_key,
            element,
            others: instance_key.and_then(|k| self.registered_besides(k, element)),
            call: instance_key.and_then(|k| self.live_call_of(k)),
            replaced: match event {
                Event::FanoutContinuationRecorded { key, .. }
                | Event::FanoutContinuationCleared { key, .. } => self.announced_at(*key),
                _ => None,
            },
        })
    }

    /// Brings the pending plans in step with `event`, after `state::apply`.
    pub(super) fn scope_plans_after(&mut self, before: PlanObservation, event: &Event) {
        let mut plans = std::mem::take(&mut self.scope_plans);
        if let Event::FanoutContinuationCleared { key, .. } = event {
            plans.remove(key);
        }
        if let Some(instance_key) = before.instance_key {
            let others = self.registered_besides(instance_key, before.element);
            // A change to more than the one element instance the event names,
            // or one that rewrites the instance in place, is not attributed.
            let attributed = others.is_some()
                && others == before.others
                && !matches!(
                    event,
                    Event::ProcessInstanceMigrated { .. } | Event::ProcessInstanceModified { .. }
                );
            plans.update_in(instance_key, |plan| {
                attributed && self.observe_member(plan, before.element, event)
            });
            let call = self.live_call_of(instance_key);
            if call != before.call {
                for (link, live) in [(before.call, false), (call, true)] {
                    let Some((parent, element)) = link else {
                        continue;
                    };
                    plans.update_in(parent, |plan| {
                        plan.set_call(element, live);
                        true
                    });
                }
            }
        }
        let recorded = match event {
            Event::FanoutContinuationRecorded { key, .. } => self.announced_at(*key),
            _ => None,
        };
        for (instance_key, announced) in before.replaced.into_iter().chain(recorded) {
            plans.update_in(instance_key, |plan| {
                for member in &announced {
                    plan.set_announced(
                        *member,
                        self.state
                            .scope_teardown_has_announced(instance_key, *member),
                    );
                }
                true
            });
        }
        self.scope_plans = plans;
    }

    /// Brings one plan of `event`'s instance in step with the element
    /// instance and resource it names. `false` drops the plan.
    fn observe_member(&self, plan: &mut ScopePlan, element: Option<Key>, event: &Event) -> bool {
        if let Some(element) = element {
            let Some(instance) = self.state.instances.get(&plan.target.instance_key) else {
                return false;
            };
            if element == plan.target.scope_eik && !instance.active.contains_key(&element) {
                return false;
            }
            let known = plan.parents.get(&element).copied();
            let now = plan.parent_in(instance, element);
            match (known, now) {
                (Some(_), None) => return plan.remove(element),
                // The scope is halted, so nothing should join it.
                (known, now) if known != now => return false,
                _ => {}
            }
        }
        match event {
            Event::UserTaskCreated {
                user_task_key,
                element_instance_key,
                ..
            } if plan.parents.contains_key(element_instance_key) => {
                plan.user_tasks
                    .entry(*element_instance_key)
                    .or_default()
                    .insert(*user_task_key);
            }
            Event::IncidentRaised {
                incident_key,
                element_instance_key,
                ..
            } if plan.parents.contains_key(element_instance_key) => {
                plan.incidents
                    .entry(*element_instance_key)
                    .or_default()
                    .insert(*incident_key);
            }
            _ => {}
        }
        true
    }

    /// Drops every plan: any of the state may have changed without an event
    /// to observe.
    pub(super) fn forget_scope_plans(&mut self) {
        self.scope_plans.clear();
    }

    /// Drops the plans that depend on `instance_key`, which enters or leaves
    /// hot state without an event: its own, and those of the instance whose
    /// call activity it answers while it lives. Call it while the instance is
    /// resident. The plans of every other teardown stay, so an eviction
    /// between two chunks does not make the next one read its scope again.
    pub(super) fn forget_scope_plans_on(&mut self, instance_key: Key) {
        if self.scope_plans.is_empty() {
            return;
        }
        let caller = self.live_call_of(instance_key).map(|(caller, _)| caller);
        for concerned in std::iter::once(instance_key).chain(caller) {
            self.scope_plans.update_in(concerned, |_| false);
        }
    }

    /// Makes sure the scope teardown pending for `subscription_key` has a
    /// plan. `false` when none is pending or nothing is left in its scope.
    pub(super) fn ensure_scope_plan(&mut self, subscription_key: Key) -> bool {
        let pending = matches!(
            self.state.pending_fanouts.get(&subscription_key),
            Some(FanoutContinuation::ScopeTeardown { .. })
        );
        let target = self
            .signal_recipient_target(subscription_key)
            .filter(|_| pending);
        let Some(target) = target else {
            self.scope_plans.remove(&subscription_key);
            return false;
        };
        #[cfg(test)]
        if self.scope_plans_disabled {
            self.scope_plans.remove(&subscription_key);
        }
        let current = self
            .scope_plans
            .get(&subscription_key)
            .is_some_and(|p| p.target == target);
        if !current {
            let members = self.scope_target_members(target);
            let plan = ScopePlan::derive(self, target, &members);
            self.scope_plans.insert(subscription_key, plan);
        }
        self.scope_plans
            .get(&subscription_key)
            .is_some_and(|p| !p.parents.is_empty())
    }

    /// The members a scope-teardown chunk may terminate on their own (#3559):
    /// the innermost ones (no other member nested inside them) that do not
    /// park a live called instance (that one is torn down by its own
    /// chunked cancel first), newest first. Lazy, so a chunk reads only the
    /// ones it takes (#4799).
    pub(super) fn plan_chunkable<'a>(
        &'a self,
        plan: &'a ScopePlan,
    ) -> impl Iterator<Item = Key> + 'a {
        let instance_key = plan.target.instance_key;
        // The trigger tears down at least one member itself: emptying the
        // scope ahead of it would let the scope (the process root under an
        // event sub-process) complete instead of being interrupted.
        // Members of the same join in the same flow scope as the reserved
        // one are reserved with it (#3559 review): tearing one down emits a
        // `ParallelJoinReset`, which drops every parked key of that join and
        // scope (migration can merge several), the reserved one included.
        let reserved = (plan.leaves.len() == plan.parents.len())
            .then(|| plan.leaves.first().copied())
            .flatten();
        let group = move |m: Key| -> (Option<ElementId>, Key) {
            (
                self.element_id_of_instance(instance_key, m),
                plan.parents.get(&m).copied().unwrap_or(0),
            )
        };
        let join = reserved
            .filter(|r| self.is_parked_join(instance_key, *r))
            .map(group);
        plan.leaves.iter().rev().copied().filter(move |m| {
            #[cfg(test)]
            super::flow_scope::count_scope_entries(1);
            if Some(*m) == reserved {
                return false;
            }
            let Some((id, scope)) = &join else {
                return true;
            };
            let resets = self.is_parked_join(instance_key, *m)
                || id
                    .as_deref()
                    .is_some_and(|id| self.join_eik(instance_key, *scope, id) == Some(*m));
            !(resets && group(*m) == (id.clone(), *scope))
        })
    }

    /// The containers of `plan` whose `ElementTerminating` is not journaled
    /// yet (#3698), parent first: the scope itself when the trigger
    /// terminates it, then the members holding others, shallowest first.
    pub(super) fn plan_outstanding<'a>(
        &'a self,
        plan: &'a ScopePlan,
    ) -> impl Iterator<Item = Key> + 'a {
        let ScopeTarget {
            instance_key,
            scope_eik,
            includes_scope,
        } = plan.target;
        includes_scope
            .then_some(scope_eik)
            .into_iter()
            .chain(plan.outstanding.iter().map(|(_, m)| *m))
            .filter(move |m| !self.terminating_announced(instance_key, *m))
    }

    /// The [`TeardownIndex`] of one innermost member of `plan` that parks no
    /// called instance: only its own live resources are read (#4799).
    pub(super) fn plan_member_index(&self, plan: &ScopePlan, member: Key) -> TeardownIndex<'_> {
        fn on<'a, T: 'a>(
            member: Key,
            items: impl Iterator<Item = &'a T>,
            keep: fn(&T) -> bool,
        ) -> BTreeMap<Key, Vec<&'a T>> {
            let live: Vec<&T> = items.filter(|i| keep(i)).collect();
            if live.is_empty() {
                BTreeMap::new()
            } else {
                BTreeMap::from([(member, live)])
            }
        }
        let st = &self.state;
        let keys = |by: &BTreeMap<Key, BTreeSet<Key>>| -> Vec<Key> {
            by.get(&member).into_iter().flatten().copied().collect()
        };
        let index = TeardownIndex {
            user_tasks: on(
                member,
                keys(&plan.user_tasks)
                    .iter()
                    .filter_map(|k| st.user_tasks.get(k)),
                user_task_live,
            ),
            jobs: on(member, st.jobs_on(member), job_in_play),
            timers: on(member, st.timers_on(member), timer_live),
            message_subscriptions: on(
                member,
                st.message_subscriptions_on(member),
                message_sub_open,
            ),
            signal_subscriptions: on(member, st.signal_subscriptions_on(member), signal_sub_open),
            conditional_subscriptions: on(
                member,
                st.conditional_subscriptions_on(member),
                conditional_sub_open,
            ),
            incidents: on(
                member,
                keys(&plan.incidents)
                    .iter()
                    .filter_map(|k| st.incidents.get(k)),
                |i| i.state == state::IncidentState::Active,
            ),
            callee_of: BTreeMap::new(),
            callee_resources: BTreeMap::new(),
        };
        self.count_resource_scan(
            [
                index.user_tasks.values().map(Vec::len).sum::<usize>(),
                index.jobs.values().map(Vec::len).sum(),
                index.timers.values().map(Vec::len).sum(),
                index.message_subscriptions.values().map(Vec::len).sum(),
                index.signal_subscriptions.values().map(Vec::len).sum(),
                index.conditional_subscriptions.values().map(Vec::len).sum(),
                index.incidents.values().map(Vec::len).sum(),
            ]
            .into_iter()
            .fold(0, usize::saturating_add),
        );
        index
    }

    /// Every plan equals a fresh derivation. Run after each command of
    /// every engine test, like the state's own index checks.
    #[cfg(test)]
    pub(super) fn assert_scope_plans_consistent(&self) {
        // Reading the scope here must not count against the command's reads.
        let reads = super::flow_scope::SCOPE_ENTRIES_READ.with(std::cell::Cell::get);
        let indexed: BTreeSet<(Key, Key)> = self
            .scope_plans
            .plans
            .iter()
            .map(|(subscription_key, plan)| (plan.target.instance_key, *subscription_key))
            .collect();
        assert_eq!(self.scope_plans.by_instance, indexed);
        self.drain_watch
            .assert_no_count_leaks(|i| self.state.scope_teardowns_in(i).next().is_some());
        for (subscription_key, plan) in &self.scope_plans.plans {
            // Only a `FanoutContinuationCleared` ends a teardown, and it
            // drops the plan, so no sweep over the plans is needed.
            assert!(
                self.state.pending_fanouts.contains_key(subscription_key),
                "scope plan of {subscription_key} outlived its teardown"
            );
            for (what, holders) in plan.resource_holders() {
                assert!(
                    holders.iter().all(|h| plan.parents.contains_key(h)),
                    "scope plan of {subscription_key} holds {what} outside its scope"
                );
            }
            let Some(target) = self.signal_recipient_target(*subscription_key) else {
                continue;
            };
            if target != plan.target {
                continue;
            }
            let members = self.scope_target_members(target);
            let fresh = ScopePlan::derive(self, target, &members);
            for (kept, live) in [
                (&plan.user_tasks, &fresh.user_tasks),
                (&plan.incidents, &fresh.incidents),
            ] {
                for (element, keys) in live {
                    assert!(
                        !plan.parents.contains_key(element)
                            || kept.get(element).is_some_and(|k| k.is_superset(keys)),
                        "scope plan of {subscription_key} misses a resource of {element}"
                    );
                }
            }
            let comparable = |p: &ScopePlan| {
                (
                    p.parents.clone(),
                    p.nested.clone(),
                    p.calling.clone(),
                    p.leaves.clone(),
                    p.outstanding.clone(),
                )
            };
            assert_eq!(
                comparable(plan),
                comparable(&fresh),
                "scope plan of {subscription_key} drifted from the state"
            );
        }
        super::flow_scope::SCOPE_ENTRIES_READ.with(|c| c.set(reads));
    }
}
