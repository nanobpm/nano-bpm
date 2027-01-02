//! Flow-scope tree helpers (#1374): the single canonical implementation of
//! "which scope does this element / element instance live in" shared by the
//! engine, process-instance modification and migration.
//!
//! Two trees are involved:
//!
//! * the **model** flow-scope chain — an element's enclosing sub-processes, read
//!   off [`crate::model::ProcessDefinition::flow_scope_of`]
//!   ([`element_flow_scope_chain`]);
//! * the **runtime** element-instance tree — `ProcessInstance::scopes` maps each
//!   element instance living in a non-root scope to its enclosing scope element
//!   instance; `0` is the process-level (root) scope.
//!
//! Do not hand-roll a walk over either tree elsewhere; extend this module.

use super::*;

/// The model flow-scope chain of `element_id`: the ids of its enclosing
/// sub-processes, **innermost first** (empty for a process-level element, or an
/// unknown id). A nested ad-hoc container is part of the chain although it is
/// not in the element graph. Each scope is listed once, so a malformed cyclic `parent`
/// chain cannot loop forever.
pub(crate) fn element_flow_scope_chain(
    def: &crate::model::ProcessDefinition,
    element_id: &str,
) -> Vec<ElementId> {
    let mut chain = Vec::new();
    let mut current = def.flow_scope_of(element_id);
    while let Some(parent) = current {
        if chain.iter().any(|s| s == parent) {
            break;
        }
        chain.push(parent.to_string());
        current = def.flow_scope_of(parent);
    }
    chain
}

/// Where an element would be activated: an existing flow-scope instance to
/// reuse plus the flow scopes that must be created beneath it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FlowScopeResolution {
    /// The existing element instance to activate under (`0` = process root).
    pub existing: Key,
    /// Flow-scope element ids to create beneath `existing`, **outermost
    /// first**, before the element itself is activated. Empty when the element's
    /// direct flow scope already exists.
    pub to_create: Vec<ElementId>,
}

impl Engine {
    /// The element instance of the scope that encloses `element_instance_key`
    /// (an embedded sub-process, MI body, ad-hoc inner instance, …), or `0` if
    /// it lives in the process-level scope.
    pub(crate) fn scope_of(&self, instance_key: Key, element_instance_key: Key) -> Key {
        #[cfg(test)]
        count_scope_entries(1);
        self.state
            .instances
            .get(&instance_key)
            .and_then(|i| i.scopes.get(&element_instance_key).copied())
            .unwrap_or(0)
    }

    /// The scope a task's completion variables (job result / user-task
    /// completion) start propagating from. Normally the task's enclosing flow
    /// scope; but a multi-instance inner instance owns a real variable scope
    /// (its `inputElement` / `loopCounter` / seeded `outputElement` locals), so
    /// for an MI child propagation starts at the child itself — matching Zeebe,
    /// which merges completion variables from the element instance's own scope
    /// upward. Without this a direct MI task's result bypasses the child-local
    /// `outputElement` seed (#1518).
    pub(crate) fn completion_scope(&self, instance_key: Key, element_instance_key: Key) -> Key {
        let flow_scope = self.scope_of(instance_key, element_instance_key);
        let is_mi_child = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.multi_instances.get(&flow_scope))
            .is_some_and(|mi| mi.child_indices.contains_key(&element_instance_key));
        if is_mi_child {
            element_instance_key
        } else {
            flow_scope
        }
    }

    /// The variable-write events that merge an element's **local** variables
    /// into its own element-instance scope (Zeebe `mergeLocalDocument`).
    ///
    /// An element without a registered variable scope (no input mappings, no
    /// listener scope yet) gets one registered first — idempotently: a scope
    /// that already exists emits nothing — so the local write is readable by the
    /// rest of the element's lifecycle (its output mappings, later listeners)
    /// through the scope chain.
    pub(crate) fn local_element_variable_events(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        variables: BTreeMap<String, Value>,
        pending: &[Event],
    ) -> Vec<Event> {
        let parent_scope = self.scope_of(instance_key, element_instance_key);
        self.local_element_variable_events_under(
            instance_key,
            element_instance_key,
            Some(parent_scope),
            variables,
            pending,
        )
    }

    /// [`Self::local_element_variable_events`] for an element whose activation
    /// may still be pending in the current batch: the caller supplies the
    /// enclosing scope to register under, or `None` when an earlier planned
    /// event already registers the element's scope.
    pub(crate) fn local_element_variable_events_under(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        register_under: Option<Key>,
        variables: BTreeMap<String, Value>,
        pending: &[Event],
    ) -> Vec<Event> {
        // `mergeLocalDocument` skips an equal-value write just like the
        // propagating merge does (#1537).
        let variables = self.drop_unchanged(instance_key, element_instance_key, variables, pending);
        if variables.is_empty() {
            return Vec::new();
        }
        let Some(parent_scope) = register_under else {
            return vec![Event::ScopedVariablesUpdated {
                instance_key,
                scope_key: element_instance_key,
                variables,
            }];
        };
        let scope_registered = self
            .state
            .instances
            .get(&instance_key)
            .is_some_and(|i| i.scope_parents.contains_key(&element_instance_key));
        let mut events = Vec::with_capacity(2);
        if !scope_registered {
            events.push(Event::VariableScopeCreated {
                instance_key,
                scope_key: element_instance_key,
                parent_scope_key: parent_scope,
            });
        }
        events.push(Event::ScopedVariablesUpdated {
            instance_key,
            scope_key: element_instance_key,
            variables,
        });
        events
    }

    /// The variable-write events for a task's **completion variables** (job
    /// result / user-task completion), with Zeebe's
    /// `JobCompleteProcessor` / `UserTaskCompleteProcessor` semantics (#1533):
    ///
    /// - the element declares **output mappings** → the variables are merged
    ///   LOCAL to the task's element instance (`mergeLocalDocument`); only the
    ///   output mappings then write to the flow scope, so the raw completion
    ///   variables never reach the process scope;
    /// - otherwise → they propagate from [`Self::completion_scope`] upward
    ///   (`mergeDocument`).
    ///
    /// This is the single canonical routing for every task-completion path, so
    /// the job, user-task and deferred (completing-listener) user-task paths
    /// cannot drift apart.
    pub(crate) fn completion_variable_events(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
        variables: BTreeMap<String, Value>,
        pending: &[Event],
    ) -> Vec<Event> {
        if variables.is_empty() {
            return Vec::new();
        }
        if !self.element_has_output_mappings(instance_key, element_instance_key, element_id) {
            // An ad-hoc tool child owns the variable scope that stands in for
            // its `AD_HOC_SUB_PROCESS_INNER_INSTANCE` (the agent's / hand-off's
            // path seed, e.g. `toolCallResult`): Zeebe merges a tool's
            // completion variables from the inner instance upward, so a SEEDED
            // name lands there and reaches `outputElement` / the hand-off
            // (#2906). Every other name — notably a task-local input mapping's
            // target — is not part of the inner instance: it propagates from
            // the flow scope exactly as before #2906, so an input-only binding
            // never swallows the result. Gated on `adhoc_script_tools`.
            if let Some(seeded) = self.adhoc_tool_seeded_names(instance_key, element_instance_key) {
                let mut variables = variables;
                let mut inner_events = Vec::new();
                if let Some((container_key, inner_key)) =
                    self.adhoc_tool_container_of(instance_key, element_instance_key)
                {
                    let container_element_id = self
                        .state
                        .instances
                        .get(&instance_key)
                        .and_then(|i| i.adhoc_instances.get(&container_key))
                        .map(|a| a.element_id.clone());
                    if let Some(cid) = container_element_id {
                        let tool_view = self
                            .state
                            .instances
                            .get(&instance_key)
                            .and_then(|i| i.scope_variables.get(&element_instance_key))
                            .cloned()
                            .unwrap_or_default();
                        let inner = self.adhoc_inner_seed_captures(
                            instance_key,
                            (container_key, inner_key),
                            (&cid, element_id),
                            &tool_view,
                            None,
                            &mut variables,
                        );
                        if !inner.is_empty() {
                            // The `#innerInstance` seed captured an unchanged
                            // input-mapped value (#2911 operator review).
                            inner_events.push(Event::ScopedVariablesUpdated {
                                instance_key,
                                scope_key: inner_key,
                                variables: inner,
                            });
                        }
                    }
                }
                if variables.is_empty() {
                    return inner_events;
                }
                let (captured, rest): (BTreeMap<_, _>, BTreeMap<_, _>) = variables
                    .into_iter()
                    .partition(|(name, _)| seeded.contains(name));
                let mut events = inner_events;
                events.extend(if captured.is_empty() {
                    Vec::new()
                } else {
                    self.propagated_updates(
                        instance_key,
                        element_instance_key,
                        captured,
                        false,
                        pending,
                    )
                });
                if !rest.is_empty() {
                    let flow_scope = self.scope_of(instance_key, element_instance_key);
                    let mut batch = pending.to_vec();
                    batch.extend(events.iter().cloned());
                    events.extend(self.propagated_updates(
                        instance_key,
                        flow_scope,
                        rest,
                        false,
                        &batch,
                    ));
                }
                return events;
            }
            let flow_scope = self.completion_scope(instance_key, element_instance_key);
            self.propagated_updates(instance_key, flow_scope, variables, false, pending)
        } else {
            self.local_element_variable_events(
                instance_key,
                element_instance_key,
                variables,
                pending,
            )
        }
    }

    /// Whether the element instance declares output mappings, resolving them
    /// from wherever they live: an ad-hoc tool is pruned from the flat graph and
    /// keeps its `zeebe:ioMapping` only in the container's catalog, so the flat
    /// [`Self::io_outputs`] lookup alone would miss it and leak raw completion
    /// variables past the mapping (#1533 review).
    fn element_has_output_mappings(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: &str,
    ) -> bool {
        if !self.io_outputs(instance_key, element_id).is_empty() {
            return true;
        }
        let Some((container_key, _)) =
            self.adhoc_tool_container_of(instance_key, element_instance_key)
        else {
            return false;
        };
        let Some(container_element_id) = self
            .state
            .instances
            .get(&instance_key)
            .and_then(|i| i.adhoc_instances.get(&container_key))
            .map(|a| a.element_id.clone())
        else {
            return false;
        };
        !self
            .adhoc_tool_io(instance_key, &container_element_id, element_id)
            .outputs
            .is_empty()
    }

    /// Every ancestor scope element instance of `element_instance_key`,
    /// **innermost first**, excluding the process root (`0`). Cycle-safe.
    pub(crate) fn ancestor_element_instances(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Vec<Key> {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return Vec::new();
        };
        let mut ancestors = Vec::new();
        let mut current = element_instance_key;
        while let Some(&parent) = instance.scopes.get(&current) {
            if parent == 0 || ancestors.contains(&parent) {
                break;
            }
            ancestors.push(parent);
            current = parent;
        }
        ancestors
    }

    /// Whether `ancestor` is an ancestor scope instance of `element_instance_key`.
    /// The process root (`0`) is an ancestor of every element instance of an
    /// existing process instance; an instance is not its own ancestor.
    pub(crate) fn is_ancestor_element_instance(
        &self,
        instance_key: Key,
        ancestor: Key,
        element_instance_key: Key,
    ) -> bool {
        if !self.state.instances.contains_key(&instance_key) {
            return false;
        }
        ancestor == 0
            || self
                .ancestor_element_instances(instance_key, element_instance_key)
                .contains(&ancestor)
    }

    /// Every element instance nested (transitively) inside `scope_eik`, sorted.
    pub(crate) fn scope_descendants(&self, instance_key: Key, scope_eik: Key) -> Vec<Key> {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return Vec::new();
        };
        #[cfg(test)]
        count_scope_entries(instance.scopes.len());
        scope_tree_descendants(&instance.scopes, scope_eik)
    }

    /// The active element instances of flow-scope element `flow_scope_id`
    /// (sorted), or `[0]` (the process root) for `None`.
    pub(crate) fn flow_scope_instances(
        &self,
        instance_key: Key,
        flow_scope_id: Option<&str>,
    ) -> Vec<Key> {
        let Some(id) = flow_scope_id else {
            return vec![0];
        };
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return Vec::new();
        };
        let mut keys: Vec<Key> = instance
            .active
            .iter()
            // A multi-instance body shares its element id with its children
            // but is not a flow-scope instance of the inner elements: only the
            // children are (Zeebe models the body as a separate element).
            .filter(|(k, e)| {
                e.as_str() == id && !self.is_multi_instance_body_structural(instance_key, **k)
            })
            .map(|(k, _)| *k)
            .collect();
        keys.sort_unstable();
        keys
    }

    /// Find-or-create resolution of the flow scope `element_id` is activated
    /// in (Zeebe `ProcessInstanceModificationModifyProcessor` semantics).
    ///
    /// * `ancestor = None`: walk the element's model flow-scope chain innermost
    ///   first; the first scope with exactly one active instance is reused and
    ///   the scopes inside it are to be created. More than one active instance
    ///   is [`EngineError::AmbiguousFlowScope`]. No active instance anywhere =
    ///   activate under the root, creating the whole chain.
    /// * `ancestor = Some(k)`: `k` (or the process instance key itself, meaning
    ///   the root) must be an active element instance
    ///   ([`EngineError::AncestorScopeNotFound`]) whose element is one of the
    ///   element's flow scopes ([`EngineError::AncestorNotAnAncestor`]).
    ///
    /// This only *resolves*; activating the `to_create` scopes is the caller's
    /// job.
    pub(crate) fn resolve_flow_scope(
        &self,
        instance_key: Key,
        element_id: &str,
        ancestor: Option<Key>,
    ) -> Result<FlowScopeResolution, EngineError> {
        let instance = self
            .state
            .instances
            .get(&instance_key)
            .ok_or(EngineError::InstanceNotFound { instance_key })?;
        let process_id = instance.process_id.clone();
        let def = self
            .process_of_instance(instance_key)
            .ok_or(EngineError::InstanceNotFound { instance_key })?;
        if def.element(element_id).is_none() {
            return Err(EngineError::ElementNotFound {
                instance_key,
                element_id: element_id.to_string(),
            });
        }
        let chain = element_flow_scope_chain(def, element_id);
        let plan = |depth: usize, existing: Key| FlowScopeResolution {
            existing,
            to_create: chain[..depth].iter().rev().cloned().collect(),
        };

        if let Some(ancestor_key) = ancestor {
            if ancestor_key == instance_key {
                return Ok(plan(chain.len(), 0));
            }
            let ancestor_element = instance.active.get(&ancestor_key).ok_or_else(|| {
                EngineError::AncestorScopeNotFound {
                    instance_key,
                    process_id: process_id.clone(),
                    ancestor_element_instance_key: ancestor_key,
                }
            })?;
            let depth = chain
                .iter()
                .position(|s| s == ancestor_element)
                .ok_or_else(|| EngineError::AncestorNotAnAncestor {
                    instance_key,
                    process_id: process_id.clone(),
                    element_id: element_id.to_string(),
                    ancestor_element_instance_key: ancestor_key,
                })?;
            return Ok(plan(depth, ancestor_key));
        }

        for (depth, scope_id) in chain.iter().enumerate() {
            match self
                .flow_scope_instances(instance_key, Some(scope_id))
                .as_slice()
            {
                [] => continue,
                [only] => return Ok(plan(depth, *only)),
                _ => {
                    return Err(EngineError::AmbiguousFlowScope {
                        instance_key,
                        process_id,
                        element_id: element_id.to_string(),
                    })
                }
            }
        }
        Ok(plan(chain.len(), 0))
    }
}

#[cfg(test)]
thread_local! {
    /// Scope entries read by [`Engine::scope_of`] (one each),
    /// [`Engine::scope_descendants`] (the whole map) and the process-root
    /// case of [`Engine::event_subprocess_scope_members`] (every key it
    /// collects, before duplicates are dropped), so a test can bound how
    /// often one command walks a wide scope (#4058).
    pub(crate) static SCOPE_ENTRIES_READ: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn count_scope_entries(n: usize) {
    SCOPE_ENTRIES_READ.with(|c| c.set(c.get().saturating_add(n)));
}

/// Every key nested (transitively) under `root` in the child → parent map
/// `scopes`, sorted. One pass inverts the map into a parent-sorted child list
/// and the walk then range-scans only each visited parent's children, so the
/// cost is O(S log S) in the map size, not O(S) per visited member (#3612
/// review: an interrupting boundary's teardown chunks re-enumerate a scope
/// per chunk).
fn scope_tree_descendants(scopes: &BTreeMap<Key, Key>, root: Key) -> Vec<Key> {
    let mut by_parent: Vec<(Key, Key)> = scopes.iter().map(|(c, p)| (*p, *c)).collect();
    by_parent.sort_unstable();
    let mut result = Vec::new();
    let mut stack = vec![root];
    while let Some(parent) = stack.pop() {
        let start = by_parent.partition_point(|(p, _)| *p < parent);
        for (p, child) in by_parent.get(start..).unwrap_or_default() {
            if *p != parent {
                break;
            }
            result.push(*child);
            stack.push(*child);
        }
    }
    result.sort_unstable();
    result
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test module; the production deny-unwrap gate (#1357) applies to library code"
)]
mod tests {
    use super::*;
    use crate::model::ProcessBuilder;

    /// #3612 review: the indexed walk equals the naive per-parent scan it
    /// replaced, on every forest of up to 6 nodes (each node's parent is a
    /// lower key or the root `0`) and every root.
    #[test]
    fn scope_tree_descendants_matches_the_naive_scan() {
        fn naive(scopes: &BTreeMap<Key, Key>, root: Key) -> Vec<Key> {
            let mut result = Vec::new();
            let mut stack = vec![root];
            while let Some(parent) = stack.pop() {
                for (child, p) in scopes {
                    if *p == parent {
                        result.push(*child);
                        stack.push(*child);
                    }
                }
            }
            result.sort_unstable();
            result
        }
        const N: u64 = 6;
        // Node k (1..=N) picks a parent in 0..k: N! forests.
        let total: u64 = (1..=N).product();
        for mut code in 0..total {
            let mut scopes = BTreeMap::new();
            for k in 1..=N {
                let parent = code % k;
                code /= k;
                scopes.insert(k as Key, parent as Key);
            }
            for root in 0..=N as Key {
                assert_eq!(
                    scope_tree_descendants(&scopes, root),
                    naive(&scopes, root),
                    "{scopes:?} from {root}"
                );
            }
        }
    }

    /// `outer` sub-process containing `inner` sub-process containing task `t`;
    /// plus a root-level task `r`.
    fn nested() -> crate::model::ProcessDefinition {
        ProcessBuilder::new("nested")
            .start_event("s")
            .sub_process("outer", "os")
            .start_event("os")
            .contained_in("os", "outer")
            .sub_process("inner", "is")
            .contained_in("inner", "outer")
            .start_event("is")
            .contained_in("is", "inner")
            .service_task("t", "work")
            .contained_in("t", "inner")
            .end_event("ie")
            .contained_in("ie", "inner")
            .end_event("oe")
            .contained_in("oe", "outer")
            .service_task("r", "root-work")
            .end_event("e")
            .connect("s", "outer")
            .connect("os", "inner")
            .connect("is", "t")
            .connect("t", "ie")
            .connect("inner", "oe")
            .connect("outer", "e")
            .build()
            .expect("nested process")
    }

    fn started() -> (Engine, Key) {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(nested()))
            .unwrap();
        let inst = engine
            .apply_command(Command::create_instance("nested"))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        (engine, inst)
    }

    fn eik(engine: &Engine, inst: Key, id: &str) -> Key {
        let keys = engine.flow_scope_instances(inst, Some(id));
        assert_eq!(keys.len(), 1, "exactly one active {id}");
        keys[0]
    }

    #[test]
    fn element_flow_scope_chain_is_innermost_first() {
        let def = nested();
        assert_eq!(element_flow_scope_chain(&def, "t"), vec!["inner", "outer"]);
        assert_eq!(element_flow_scope_chain(&def, "inner"), vec!["outer"]);
        assert!(element_flow_scope_chain(&def, "r").is_empty());
        assert!(element_flow_scope_chain(&def, "missing").is_empty());
    }

    #[test]
    fn scope_of_and_ancestors_walk_the_instance_tree() {
        let (engine, inst) = started();
        let (outer, inner, t) = (
            eik(&engine, inst, "outer"),
            eik(&engine, inst, "inner"),
            eik(&engine, inst, "t"),
        );
        assert_eq!(engine.scope_of(inst, t), inner);
        assert_eq!(engine.scope_of(inst, outer), 0);
        assert_eq!(
            engine.ancestor_element_instances(inst, t),
            vec![inner, outer]
        );
        assert!(engine.ancestor_element_instances(inst, outer).is_empty());
        assert!(engine.ancestor_element_instances(999, t).is_empty());
        assert_eq!(engine.scope_descendants(inst, outer).len(), 2);
    }

    #[test]
    fn ancestors_stop_at_the_root_and_on_a_cyclic_chain() {
        let (mut engine, inst) = started();
        let (outer, inner, t) = (
            eik(&engine, inst, "outer"),
            eik(&engine, inst, "inner"),
            eik(&engine, inst, "t"),
        );
        let set_scope = |engine: &mut Engine, key, scope| {
            let instance = engine.state.instances.get_mut(&inst).expect("instance");
            instance.scopes.insert(key, scope);
        };
        // An explicit root entry means the same as none.
        set_scope(&mut engine, outer, 0);
        assert_eq!(
            engine.ancestor_element_instances(inst, t),
            vec![inner, outer]
        );
        // A corrupt record must not hang the walk.
        set_scope(&mut engine, outer, inner);
        assert_eq!(
            engine.ancestor_element_instances(inst, t),
            vec![inner, outer]
        );
    }

    #[test]
    fn is_ancestor_element_instance_checks_the_chain() {
        let (engine, inst) = started();
        let (outer, inner, t) = (
            eik(&engine, inst, "outer"),
            eik(&engine, inst, "inner"),
            eik(&engine, inst, "t"),
        );
        assert!(engine.is_ancestor_element_instance(inst, outer, t));
        assert!(engine.is_ancestor_element_instance(inst, inner, t));
        assert!(engine.is_ancestor_element_instance(inst, 0, t));
        assert!(!engine.is_ancestor_element_instance(inst, t, t));
        assert!(!engine.is_ancestor_element_instance(inst, t, outer));
        assert!(!engine.is_ancestor_element_instance(999, 0, t));
    }

    #[test]
    fn flow_scope_instances_lists_active_scope_instances() {
        let (engine, inst) = started();
        assert_eq!(engine.flow_scope_instances(inst, None), vec![0]);
        assert_eq!(engine.flow_scope_instances(inst, Some("outer")).len(), 1);
        assert!(engine.flow_scope_instances(inst, Some("r")).is_empty());
    }

    #[test]
    fn resolve_flow_scope_reuses_existing_or_plans_creation() {
        let (engine, inst) = started();
        let (outer, inner) = (eik(&engine, inst, "outer"), eik(&engine, inst, "inner"));
        // Existing direct flow scope is reused.
        assert_eq!(
            engine.resolve_flow_scope(inst, "t", None).unwrap(),
            FlowScopeResolution {
                existing: inner,
                to_create: vec![]
            }
        );
        // Root-level element activates under the root.
        assert_eq!(
            engine.resolve_flow_scope(inst, "r", None).unwrap(),
            FlowScopeResolution {
                existing: 0,
                to_create: vec![]
            }
        );
        // Explicit ancestor `outer` → `inner` must be created beneath it.
        assert_eq!(
            engine.resolve_flow_scope(inst, "t", Some(outer)).unwrap(),
            FlowScopeResolution {
                existing: outer,
                to_create: vec!["inner".to_string()]
            }
        );
        // The process instance key as ancestor = the root; whole chain created.
        assert_eq!(
            engine.resolve_flow_scope(inst, "t", Some(inst)).unwrap(),
            FlowScopeResolution {
                existing: 0,
                to_create: vec!["outer".to_string(), "inner".to_string()]
            }
        );
    }

    #[test]
    fn resolve_flow_scope_creates_the_chain_when_no_scope_is_active() {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(nested()))
            .unwrap();
        let inst = engine
            .apply_command(Command::create_instance("nested"))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let outer = eik(&engine, inst, "outer");
        engine
            .apply_command(Command::modify_instance(
                inst,
                vec![crate::command::ActivateElementInstruction::new("r")],
                vec![outer],
            ))
            .unwrap();
        assert_eq!(
            engine.resolve_flow_scope(inst, "t", None).unwrap(),
            FlowScopeResolution {
                existing: 0,
                to_create: vec!["outer".to_string(), "inner".to_string()]
            }
        );
    }

    #[test]
    fn resolve_flow_scope_rejections() {
        let (mut engine, inst) = started();
        let t = eik(&engine, inst, "t");
        assert!(matches!(
            engine.resolve_flow_scope(inst, "t", Some(t)),
            Err(EngineError::AncestorNotAnAncestor { ancestor_element_instance_key, .. })
                if ancestor_element_instance_key == t
        ));
        assert!(matches!(
            engine.resolve_flow_scope(inst, "t", Some(424_242)),
            Err(EngineError::AncestorScopeNotFound { .. })
        ));
        assert!(matches!(
            engine.resolve_flow_scope(inst, "nope", None),
            Err(EngineError::ElementNotFound { .. })
        ));
        assert!(matches!(
            engine.resolve_flow_scope(999_999, "t", None),
            Err(EngineError::InstanceNotFound { .. })
        ));
        // A second `outer` (and with it a second `inner`) makes the flow scope
        // of `t` ambiguous.
        engine
            .apply_command(Command::modify_instance(
                inst,
                vec![crate::command::ActivateElementInstruction::new("outer")],
                vec![],
            ))
            .unwrap();
        assert_eq!(engine.flow_scope_instances(inst, Some("outer")).len(), 2);
        assert_eq!(engine.flow_scope_instances(inst, Some("inner")).len(), 2);
        assert!(matches!(
            engine.resolve_flow_scope(inst, "t", None),
            Err(EngineError::AmbiguousFlowScope { .. })
        ));
    }
}
