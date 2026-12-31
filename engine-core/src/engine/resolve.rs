//! `impl Engine` methods: resolve concern (extracted from the monolithic engine module).

use super::*;

/// The priority of a user task that declares none. A job's is
/// [`Engine::default_job_priority`].
pub(crate) const DEFAULT_PRIORITY: i32 = 50;

/// A user task's evaluated assignment / scheduling / priority properties
/// ([`Engine::resolve_user_task_props`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedUserTask {
    pub(crate) assignee: Option<String>,
    pub(crate) candidate_groups: Vec<String>,
    pub(crate) candidate_users: Vec<String>,
    pub(crate) due_date: Option<String>,
    pub(crate) follow_up_date: Option<String>,
    pub(crate) priority: i32,
}

/// A job's evaluated creation properties ([`Engine::resolve_job_props`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct JobProps {
    pub(crate) job_type: String,
    pub(crate) retries: i32,
    pub(crate) priority: i32,
}

/// The outcome of resolving a user task's form linkage
/// ([`Engine::resolve_user_task_form_linkage`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum FormLinkage {
    /// The task carries an external form reference (surfaced verbatim; no
    /// deployed form version is resolved) or no form at all.
    Unbound {
        external_form_reference: Option<String>,
    },
    /// The `formId` resolved to a concrete deployed form version.
    Resolved { form_key: Key },
    /// A `deployment`/`versionTag` binding found no matching form version:
    /// the task is not created and the element parks on a resolvable
    /// incident carrying this reason (Zeebe `BpmnUserTaskBehavior` parity).
    Miss { reason: String },
}

impl Engine {
    /// Whether this command resolves job priorities as Camunda does (#4663):
    /// the host allows it, or the partition's one-way activation latch says
    /// every member supports it.
    fn camunda_job_priority_active(&self) -> bool {
        self.camunda_job_priority
            || self.capability_activated(crate::model_capability::JOB_PRIORITY_CAPABILITY)
    }

    /// The priority of a job that declares none: 0 (Camunda), or the previous
    /// release's 50 until every member resolves it as 0 (#4663).
    pub(crate) fn default_job_priority(&self) -> i32 {
        if self.camunda_job_priority_active() {
            0
        } else {
            crate::state::types::default_job_priority()
        }
    }

    /// Resolves the correlation value a subscription captures at open time by
    /// evaluating the stored `correlation_key` FEEL expression against `vars`
    /// (a bare name like `orderId` is just a variable reference; `order.id`
    /// reads a context member). Zeebe `evaluateMessageCorrelationKeyExpression`:
    /// the result must be a `STRING` or a `NUMBER`; anything else (a missing
    /// variable, `null`, a type error) is an `EXTRACT_VALUE_ERROR`
    /// [`expression::Failure`] the caller raises as an incident — never a
    /// silently unmatchable empty key (#1398). An absent declaration (empty or
    /// whitespace-only) resolves to `Ok("")`, matching the REST default
    /// `correlationKey` of `""`.
    pub(crate) fn resolve_correlation_value(
        &self,
        vars: &BTreeMap<String, Value>,
        correlation_key: &str,
    ) -> Result<String, expression::Failure> {
        if correlation_key.trim().is_empty() {
            return Ok(String::new());
        }
        expression::evaluate_correlation_key(correlation_key, vars)
    }

    /// Resolves a message or signal event `name` at subscription-open time
    /// (Zeebe `evaluateStringExpression` on the message/signal name). A static
    /// value (`"order canceled"`) is returned verbatim; a FEEL expression (a
    /// leading `=`, e.g. `="order " + awaitingAction`) must evaluate to a
    /// `STRING` against `vars` (the scoped view the subscribing element sees),
    /// else an `EXTRACT_VALUE_ERROR` [`expression::Failure`] the caller raises
    /// as an incident (or, for a start event, a deploy rejection) — never a
    /// subscription named after the expression text (#1398).
    pub(crate) fn resolve_event_name(
        &self,
        vars: &BTreeMap<String, Value>,
        raw: &str,
    ) -> Result<String, expression::Failure> {
        expression::evaluate_string(raw, vars)
    }

    /// The raw `retries` expression declared on `element_id` (if any).
    pub(crate) fn retries_of(&self, instance_key: Key, element_id: &str) -> Option<String> {
        self.process_of_instance(instance_key)
            .and_then(|p| p.element(element_id))
            .and_then(|e| e.retries.clone())
    }

    /// The execution listeners declared on `element_id` for a given transition
    /// (start = activation, end = completion), in declaration order (ADR 0037).
    /// Empty for listener-free elements — the common case — so callers can gate
    /// the listener machinery on a cheap `is_empty` check.
    pub(crate) fn listeners_of(
        &self,
        instance_key: Key,
        element_id: &str,
        event_type: crate::model::ListenerEventType,
    ) -> Vec<crate::model::ExecutionListener> {
        let Some(process) = self.process_of_instance(instance_key) else {
            return Vec::new();
        };
        match (process.element(element_id), event_type) {
            (Some(e), crate::model::ListenerEventType::Start) => e.start_listeners.clone(),
            (Some(e), crate::model::ListenerEventType::End) => e.end_listeners.clone(),
            // A nested ad-hoc container lives in the catalog only (#4862).
            (None, crate::model::ListenerEventType::End) => self
                .adhoc_def_ref(instance_key, element_id)
                .map(|d| d.end_listeners.clone())
                .unwrap_or_default(),
            (None, crate::model::ListenerEventType::Start) => Vec::new(),
        }
    }

    /// Whether `element_id` declares ANY execution listener (start or end) in
    /// the given instance's process. An element that does is a variable scope
    /// (#1437, Zeebe parity): its listener jobs' completion variables are
    /// written element-local, so the scope chain must exist for the chain (and
    /// the element's own views) to read them through.
    pub(crate) fn has_execution_listeners(&self, instance_key: Key, element_id: &str) -> bool {
        self.process_of_instance(instance_key)
            .and_then(|p| p.element(element_id))
            .map(|e| !e.start_listeners.is_empty() || !e.end_listeners.is_empty())
            .unwrap_or(false)
    }

    /// The task-listener chain of `event_type` for the user-task `element_id`
    /// in the given instance's process: the global task listeners (#3277)
    /// merged with the listeners declared on the task, in Zeebe order (the
    /// pure kernel [`super::listener_order::order_chain`]). Empty for
    /// non-user-task elements and user tasks with no listener of that event
    /// type, so the listener-free path is untouched.
    pub(crate) fn task_listeners_of(
        &self,
        instance_key: Key,
        element_id: &str,
        event_type: crate::model::TaskListenerEventType,
    ) -> Vec<crate::model::TaskListener> {
        // Global listeners fire on user tasks only (Zeebe parity), ad-hoc
        // user-task tools included (#3383). The same lookup classifies a
        // task's cancel slot (#3583).
        let Some(model_listeners) = self
            .state
            .user_task_model_listeners(instance_key, element_id)
        else {
            return Vec::new();
        };
        let model: Vec<&crate::model::TaskListener> = model_listeners
            .iter()
            .filter(|l| l.event_type == event_type)
            .collect();
        let globals: Vec<&crate::global_listeners::GlobalTaskListener> = self
            .state
            .global_task_listeners
            .iter()
            .filter(|g| g.fires_on(event_type))
            .collect();
        if globals.is_empty() {
            return model.into_iter().cloned().collect();
        }
        let priorities: Vec<i32> = globals.iter().map(|g| g.priority).collect();
        let after: Vec<bool> = globals.iter().map(|g| g.after_non_global).collect();
        super::listener_order::order_chain(model.len(), &priorities, &after)
            .into_iter()
            .filter_map(|slot| match slot {
                super::listener_order::Slot::Global(i) => {
                    globals.get(i).map(|g| g.to_task_listener(event_type))
                }
                super::listener_order::Slot::Model(i) => model.get(i).map(|l| (*l).clone()),
            })
            .collect()
    }

    /// Whether any global task listener fires on `event_type` (#3277): the
    /// chain then depends on mutable configuration and is pinned on the
    /// pending transition when it starts.
    pub(crate) fn has_global_task_listeners_for(
        &self,
        event_type: crate::model::TaskListenerEventType,
    ) -> bool {
        self.state
            .global_task_listeners
            .iter()
            .any(|g| g.fires_on(event_type))
    }

    /// The listener chain of the in-flight `event_type` transition of
    /// `user_task_key` (#3277): the chain pinned on its pending record when
    /// it started, or — when nothing was pinned (a model-only chain, or a
    /// record written before #3277) — the live chain.
    pub(crate) fn in_flight_task_listeners(
        &self,
        user_task_key: Key,
        event_type: crate::model::TaskListenerEventType,
    ) -> Vec<crate::model::TaskListener> {
        let Some(task) = self.state.user_tasks.get(&user_task_key) else {
            return Vec::new();
        };
        if let Some(pending) = task.pending.as_ref() {
            if pending.event_type == event_type && !pending.chain.is_empty() {
                return pending.chain.clone();
            }
        }
        // Unpinned means no global listener fired when the chain started (or
        // the record predates #3277): the chain was the model's listeners
        // alone. Never re-read live globals here — a global created mid-chain
        // would shift every pending index (#3363 review).
        self.model_task_listeners_of(task.instance_key, &task.element_id, event_type)
    }

    /// The deployed model's own `event_type` listeners on `element_id`
    /// (user tasks only), without any global listener.
    pub(crate) fn model_task_listeners_of(
        &self,
        instance_key: Key,
        element_id: &str,
        event_type: crate::model::TaskListenerEventType,
    ) -> Vec<crate::model::TaskListener> {
        let Some(element) = self
            .process_of_instance(instance_key)
            .and_then(|p| p.element(element_id))
        else {
            return Vec::new();
        };
        if !matches!(element.kind, crate::model::ElementKind::UserTask(_)) {
            return Vec::new();
        }
        element
            .task_listeners
            .iter()
            .filter(|l| l.event_type == event_type)
            .cloned()
            .collect()
    }

    /// The trusted secret-reference roots for an evaluation against `vars`
    /// from `view_scope` (#1640): the `SECRET_REFERENCE`-kind cluster
    /// variables that no binding ON `view_scope`'s visible chain shadows and
    /// whose visible value equals the cluster value. Fail-closed on any doubt.
    fn trusted_secret_roots(
        &self,
        instance_key: Key,
        view_scope: Key,
        vars: &BTreeMap<String, Value>,
    ) -> Vec<String> {
        // The SAME replicated state `vars` was overlaid from (#1640, #1657):
        // cluster variables are engine state changed only by their own
        // commands, so values and kinds are one consistent view for the whole
        // command, and every replica attributes trust identically.
        let cluster_roots = self
            .state
            .cluster_variables
            .trusted_secret_roots_for(crate::cluster_vars::DEFAULT_TENANT);
        let instance = self.state.instances.get(&instance_key);
        // Only bindings on `view_scope`'s OWN chain shadow what the mapping
        // reads: the root scope plus every enclosing scope from the view scope
        // upward — exactly the set `visible_variables` merges. A binding in a
        // scope off that chain (a sibling branch) is invisible here.
        let shadowed_on_chain = |name: &str| {
            instance.is_some_and(|i| {
                if i.variables.contains_key(name) {
                    return true;
                }
                let mut cur = self.variable_scope_of(i, view_scope);
                let mut steps = 0usize;
                loop {
                    if cur == i.key || steps > i.scope_parents.len() {
                        return false;
                    }
                    if i.scope_variables
                        .get(&cur)
                        .is_some_and(|m| m.contains_key(name))
                    {
                        return true;
                    }
                    match i.scope_parents.get(&cur) {
                        Some(&parent) if parent != cur => cur = parent,
                        _ => return false,
                    }
                    steps += 1;
                }
            })
        };
        cluster_roots
            .into_iter()
            .filter(|(name, value)| !shadowed_on_chain(name) && vars.get(name) == Some(value))
            .map(|(name, _)| name)
            .collect()
    }

    /// Evaluates input `mappings` against `vars` AND captures their
    /// secret-reference provenance in the SAME pass (#1640 round-5 review).
    ///
    /// Value and provenance must come from ONE evaluation per mapping:
    /// evaluating the value first and re-evaluating for provenance afterwards
    /// lets a nondeterministic source (`random number()`, `now()`, `uuid()`)
    /// take a different branch on the second pass, so the journaled value and
    /// its recorded trust can describe different evaluations — an untrusted
    /// field the first evaluation kept could be resolved to plaintext at
    /// activation because the second evaluation dropped it. Here each
    /// `=`-FEEL source is evaluated exactly once by
    /// [`crate::feel::eval_with_provenance`], which returns the value and the
    /// trusted secret names of THAT evaluation together; the value is
    /// assigned to the mapping's target and the provenance recorded under the
    /// same overwrite rule (a later mapping drops the provenance of the path,
    /// its ancestors and its descendants, re-recording only its own
    /// attributable writes).
    ///
    /// The failure contract is [`eval_io_mappings_in`](Self::eval_io_mappings_in)'s,
    /// unchanged: a source that fails to evaluate is a hard `Err` (the caller
    /// raises an `IO_MAPPING_ERROR` incident); a static (non-`=`) source is a
    /// literal that carries no provenance.
    pub(crate) fn eval_input_mappings_with_provenance(
        &self,
        instance_key: Key,
        view_scope: Key,
        vars: &BTreeMap<String, Value>,
        mappings: &[crate::model::Mapping],
    ) -> Result<(BTreeMap<String, Value>, Vec<crate::state::SecretProvenance>), IoMappingFailure>
    {
        let trusted = self.trusted_secret_roots(instance_key, view_scope, vars);
        let mut result: BTreeMap<String, Value> = BTreeMap::new();
        let mut provenance: Vec<crate::state::SecretProvenance> = Vec::new();
        for m in mappings {
            // The SAME segmentation `assign_io_target` writes with, so an
            // aliased spelling (`payload..auth`) overwrites the provenance of
            // the field it actually overwrites.
            let path = io_target_segments(&m.target).join(".");
            provenance.retain(|p| !paths_overlap(&p.path, &path));
            if m.source.trim_start().starts_with('=') {
                match crate::feel::eval_with_provenance(&m.source, vars, trusted.iter().cloned()) {
                    Ok(evaluated) => {
                        Self::assign_io_target(&mut result, vars, &m.target, evaluated.value)?;
                        if !path.is_empty() && !evaluated.referenced_secrets.is_empty() {
                            provenance.push(crate::state::SecretProvenance {
                                path,
                                secrets: evaluated.referenced_secrets,
                            });
                        }
                    }
                    Err(err) => {
                        return Err(IoMappingFailure {
                            reason: format!(
                                "failed to evaluate io mapping source '{}' for target '{}': {}",
                                m.source.trim(),
                                m.target,
                                err.0
                            ),
                        });
                    }
                }
            } else {
                // A static literal is passed through verbatim and carries no
                // provenance (it is never a resolved reference).
                Self::assign_io_target(
                    &mut result,
                    vars,
                    &m.target,
                    Value::Str(m.source.to_string()),
                )?;
            }
        }
        Ok((result, provenance))
    }

    /// Evaluates the given io mappings against an explicit variable context
    /// `vars` (rather than the instance's persisted variables), returning the
    /// merged projection. Used when an as-yet-unapplied result (e.g. a script
    /// task's `resultVariable`) must be visible to output mappings within the
    /// same step.
    ///
    /// A source expression that fails to evaluate (a FEEL parse error, a type
    /// error, or an operation on a missing value like `"x" + missingVar`) is a
    /// hard failure returned as `Err` — it is **not** silently dropped. Callers
    /// raise an `IO_MAPPING_ERROR` incident and halt the element instead of
    /// proceeding with the target variable unset (Zeebe parity, #939). A bare
    /// reference to a missing variable (`=missingVar`) still evaluates to FEEL
    /// `null` (an `Ok`), so it is assigned as `null` and does not fail here.
    pub(crate) fn eval_io_mappings_in(
        &self,
        vars: &BTreeMap<String, Value>,
        mappings: &[crate::model::Mapping],
    ) -> Result<BTreeMap<String, Value>, IoMappingFailure> {
        let mut result: BTreeMap<String, Value> = BTreeMap::new();
        for m in mappings {
            match Self::eval_io_mapping_source(&m.source, vars) {
                Ok(value) => Self::assign_io_target(&mut result, vars, &m.target, value)?,
                Err(err) => {
                    return Err(IoMappingFailure {
                        reason: format!(
                            "failed to evaluate io mapping source '{}' for target '{}': {}",
                            m.source.trim(),
                            m.target,
                            err.0
                        ),
                    });
                }
            }
        }
        Ok(result)
    }

    /// Evaluates a single `zeebe:input`/`zeebe:output` mapping `source`,
    /// applying Zeebe's static-vs-FEEL rule: a `source` is a FEEL expression
    /// **only** when its (trimmed) text begins with the `=` marker; any other
    /// value is a **static literal string** passed through unevaluated (#1160).
    ///
    /// This matches Zeebe, which treats an ioMapping `source` the same as every
    /// other extension attribute (`zeebe:taskDefinition type`, `retries`, event
    /// names): `in-process` is the literal string `"in-process"`, not the FEEL
    /// subtraction `in - process`, and `{{secrets.FOO}}` is a literal the
    /// connector runtime resolves, not a malformed context expression. Only a
    /// leading `=` (e.g. `=1 + 1`) selects FEEL evaluation, where the marker is
    /// stripped by [`crate::feel::eval`].
    fn eval_io_mapping_source(
        source: &str,
        vars: &BTreeMap<String, Value>,
    ) -> Result<Value, crate::feel::FeelError> {
        if source.trim_start().starts_with('=') {
            crate::feel::eval(source, vars)
        } else {
            // A static literal is passed through verbatim — matching the other
            // `resolve_*` helpers (`resolve_event_name` / `resolve_job_type`),
            // which return the raw text for the non-`=` branch. Trimming here
            // would silently drop significant leading/trailing whitespace.
            Ok(Value::Str(source.to_string()))
        }
    }

    /// Like [`Self::eval_io_mappings_in`], but *skips* a mapping whose source
    /// reads a name in `tolerated` that is absent from `vars` — that mapping
    /// is not evaluated at all. Used at the multi-instance
    /// **body** level, where the activity's own mappings legitimately reference
    /// per-child bindings (`loopCounter` / the configured `inputElement`) that do
    /// not exist until a child is instantiated: those are authoritatively applied
    /// (and their failures raised) per child. Any other mapping that fails is a *genuine* failure and is returned as
    /// `Err`, so the body raises an `IO_MAPPING_ERROR` incident rather than
    /// silently projecting an empty result (#946).
    pub(crate) fn eval_io_mappings_tolerating(
        &self,
        vars: &BTreeMap<String, Value>,
        mappings: &[crate::model::Mapping],
        tolerated: &std::collections::BTreeSet<String>,
    ) -> Result<BTreeMap<String, Value>, IoMappingFailure> {
        let mut result: BTreeMap<String, Value> = BTreeMap::new();
        for m in mappings {
            // A mapping that READS a per-child binding absent at the body level
            // is skipped up front; the per-child pass applies it
            // authoritatively. Decided from the source's FREE variable
            // references, not from an evaluation failure: an ill-typed FEEL
            // operation on the absent (null) binding is a suppressed failure
            // yielding `null`, not an error (#1392), so a failure-based check
            // would project that `null` into the parent. Two corollaries:
            //
            // * Only an `=`-prefixed source is a FEEL expression at all
            //   (#1160): a static source such as `loopCounter` is a literal
            //   string passed through verbatim, never a variable reference, so
            //   it is never skipped.
            // * Only a FREE use of the name reads the per-child binding: a
            //   self-contained mapping like `=for item in [1,2] return item`
            //   whose local binding happens to share the `inputElement` name
            //   must still run at the body level — skipping it would silently
            //   drop the mapping (and, when its target supplies the input
            //   collection, fan out zero children).
            if m.source.trim_start().starts_with('=') {
                let refs = crate::feel::free_variables(&m.source);
                if refs
                    .iter()
                    .any(|r| tolerated.contains(r) && !vars.contains_key(r))
                {
                    continue;
                }
            }
            match Self::eval_io_mapping_source(&m.source, vars) {
                Ok(value) => Self::assign_io_target(&mut result, vars, &m.target, value)?,
                Err(err) => {
                    return Err(IoMappingFailure {
                        reason: format!(
                            "failed to evaluate io mapping source '{}' for target '{}': {}",
                            m.source.trim(),
                            m.target,
                            err.0
                        ),
                    });
                }
            }
        }
        Ok(result)
    }

    /// `element_id`'s outgoing flows as `(declaration index, flow)`, in the
    /// order the engine takes and evaluates them
    /// ([`crate::model::Element::outgoing_in_execution_order`]).
    pub(crate) fn outgoing_in_execution_order(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> Vec<(usize, SequenceFlow)> {
        self.process_of_instance(instance_key)
            .and_then(|p| p.element(element_id))
            .map(|e| {
                e.outgoing_in_execution_order()
                    .map(|(index, flow)| (index, flow.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(crate) fn incoming_count(&self, instance_key: Key, element_id: &str) -> usize {
        self.process_of_instance(instance_key)
            .map(|p| p.incoming_count(element_id))
            .unwrap_or(0)
    }

    /// The ROOT (process-instance) scope only — test-only by design (#1335).
    /// Production code must read through [`Engine::variables_for_element`], the
    /// scope-aware view: evaluating a condition (gateway, conditional event,
    /// completion condition) against the root alone hides sub-process and
    /// multi-instance locals. Gating this accessor to `cfg(test)` makes that
    /// whole defect class a compile error rather than a review catch.
    #[cfg(test)]
    pub(crate) fn variables(&self, instance_key: Key) -> Arc<BTreeMap<String, Value>> {
        let base = self
            .state
            .instances
            .get(&instance_key)
            .map(|i| Arc::clone(&i.variables))
            .unwrap_or_default();
        self.overlay_cluster_variables(base)
    }

    /// The variables visible to a specific element instance: its scope's local
    /// variables layered over its ancestors up to the root. For an element in the
    /// root scope with no sub-scopes this returns the shared instance-variables
    /// `Arc` directly (a cheap refcount bump); only an element that lives in (or
    /// under) a sub-scope — a sub-process, a multi-instance body or child — pays
    /// the clone-and-merge cost.
    pub(crate) fn variables_for_element(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Arc<BTreeMap<String, Value>> {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return Arc::default();
        };
        // The hierarchical scoped view visible to this element (root scope
        // fast-path returns the shared `variables` Arc unchanged). Multi-instance
        // child bindings (`inputElement`/`loopCounter`) and sub-process locals all
        // live in the child/sub-process scope, resolved by this walk.
        let scope = self.variable_scope_of(instance, element_instance_key);
        self.visible_variables(instance, scope)
    }

    /// The variable scope that directly owns `key`'s variables: `key` itself when
    /// it is a registered scope-owner (sub-process / multi-instance body or
    /// child), otherwise the nearest enclosing scope recorded when the element
    /// activated, defaulting to the root (process-instance) scope. Root-only
    /// instances always resolve to the instance key.
    pub(crate) fn variable_scope_of(
        &self,
        instance: &crate::state::ProcessInstance,
        key: Key,
    ) -> Key {
        if key == 0 || key == instance.key {
            return instance.key;
        }
        if instance.scope_parents.contains_key(&key) {
            return key;
        }
        // `scopes` maps an active element instance to its enclosing sub-process
        // scope-owner; walk to a registered scope, else fall back to root.
        // An enclosing element that is itself not a scope-owner (e.g. an ad-hoc
        // tool's `#innerInstance` wrapper, #632) is walked through to ITS
        // enclosing scope, so its children still see the nearest registered
        // scope's locals rather than silently falling back to root. Bounded by
        // the number of active element instances (a cycle cannot loop).
        if !self.adhoc_tool_boundaries {
            // Pre-#632 semantics (below `CLUSTER_VERSION` 8), verbatim.
            return match instance.scopes.get(&key) {
                Some(&enclosing) if instance.scope_parents.contains_key(&enclosing) => enclosing,
                _ => instance.key,
            };
        }
        let mut cur = key;
        let mut steps = 0usize;
        while let Some(&enclosing) = instance.scopes.get(&cur) {
            if enclosing == 0 || enclosing == instance.key {
                break;
            }
            if instance.scope_parents.contains_key(&enclosing) {
                return enclosing;
            }
            steps = steps.saturating_add(1);
            if enclosing == cur || steps > instance.scopes.len() {
                break;
            }
            cur = enclosing;
        }
        instance.key
    }

    /// The scope that `name` resolves to when read from `element_instance_key`:
    /// the innermost scope on its chain holding a local `name`, else the root
    /// (instance key). `None` when the instance is unknown. This is the
    /// visibility/shadowing rule of [`Self::visible_variables`], for one name.
    pub(crate) fn resolving_scope(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        name: &str,
    ) -> Option<Key> {
        let instance = self.state.instances.get(&instance_key)?;
        let mut cur = self.variable_scope_of(instance, element_instance_key);
        let mut steps = 0usize;
        while cur != instance.key && steps <= instance.scope_parents.len() {
            if instance
                .scope_variables
                .get(&cur)
                .is_some_and(|l| l.contains_key(name))
            {
                return Some(cur);
            }
            match instance.scope_parents.get(&cur) {
                Some(&parent) if parent != cur => cur = parent,
                _ => break,
            }
            steps += 1;
        }
        Some(instance.key)
    }

    /// The variables visible in `scope_key`, resolving each name from the scope
    /// upward to the root (a local binding shadows an ancestor's). The root scope
    /// with no child scopes is the hot path: it returns the shared `variables`
    /// `Arc` directly (a refcount bump, no clone), preserving the flat engine's
    /// job-activation cost. Only instances that actually opened a sub-scope pay
    /// the merge.
    pub(crate) fn visible_variables(
        &self,
        instance: &crate::state::ProcessInstance,
        scope_key: Key,
    ) -> Arc<BTreeMap<String, Value>> {
        let is_root = scope_key == 0 || scope_key == instance.key;
        if is_root || instance.scope_variables.is_empty() {
            return self.overlay_cluster_variables(Arc::clone(&instance.variables));
        }
        // Merge root-first so nearer scopes overwrite (shadow) farther ones.
        let chain = Self::scope_chain(instance, scope_key);
        let mut merged = (*instance.variables).clone();
        for scope in chain.iter().rev() {
            if let Some(local) = instance.scope_variables.get(scope) {
                #[cfg(test)]
                note_view_list_clones(local);
                for (k, v) in local {
                    merged.insert(k.clone(), v.clone());
                }
            }
        }
        self.overlay_cluster_variables(Arc::new(merged))
    }

    /// The scope whose binding of `name` the element instance `key` sees:
    /// the nearest scope on its chain holding `name` locally, else the
    /// instance (root) scope. Compares *where* a name resolves, not its
    /// current value (an equal-valued local still shadows, #3611).
    pub(crate) fn resolving_scope_of(&self, instance_key: Key, key: Key, name: &str) -> Key {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return instance_key;
        };
        let scope = self.variable_scope_of(instance, key);
        if scope == 0 || scope == instance.key {
            return instance.key;
        }
        for s in Self::scope_chain(instance, scope) {
            if instance
                .scope_variables
                .get(&s)
                .is_some_and(|local| local.contains_key(name))
            {
                return s;
            }
        }
        instance.key
    }

    /// The scope chain of `scope_key`, leaf -> ... -> root: the shadowing
    /// order shared by [`Self::visible_variables`] and
    /// [`Self::visible_variables_named`].
    fn scope_chain(instance: &crate::state::ProcessInstance, scope_key: Key) -> Vec<Key> {
        let mut chain: Vec<Key> = Vec::new();
        let mut cur = scope_key;
        loop {
            chain.push(cur);
            match instance.scope_parents.get(&cur) {
                Some(&parent) if parent != cur => cur = parent,
                _ => break,
            }
        }
        chain
    }

    /// [`Self::variables_for_element`] restricted to `names`: exactly the
    /// entries of the full view whose key is in `names`, without merging (and
    /// deep-cloning) every visible variable (#3562). An expression evaluated
    /// against it reads the same values as against the full view as long as
    /// `names` covers every variable it references
    /// ([`crate::feel::referenced_variables`]), so a large scope variable the
    /// expression never names (an ad-hoc container's growing
    /// `outputCollection`) is never copied.
    pub(crate) fn variables_for_element_named(
        &self,
        instance_key: Key,
        element_instance_key: Key,
        names: &std::collections::BTreeSet<String>,
    ) -> BTreeMap<String, Value> {
        let mut out = BTreeMap::new();
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return out;
        };
        let scope_key = self.variable_scope_of(instance, element_instance_key);
        let is_root = scope_key == 0 || scope_key == instance.key;
        let chain = if is_root || instance.scope_variables.is_empty() {
            Vec::new()
        } else {
            Self::scope_chain(instance, scope_key)
        };
        let cluster = &self.state.cluster_variables;
        for name in names {
            let local = chain
                .iter()
                .find_map(|scope| instance.scope_variables.get(scope)?.get(name));
            let value = match local.or_else(|| instance.variables.get(name)) {
                Some(v) => Some(v.clone()),
                None if cluster.is_empty() => None,
                // Keyed lookups in `resolved_for`'s shadowing order: the
                // tenant binding wins over a same-named global.
                None => cluster
                    .get(Some(crate::cluster_vars::DEFAULT_TENANT), name)
                    .or_else(|| cluster.get(None, name))
                    .map(|v| v.value.clone()),
            };
            if let Some(v) = value {
                out.insert(name.clone(), v);
            }
        }
        out
    }

    /// Layers the replicated [cluster variables](crate::cluster_vars) *beneath*
    /// an instance's own visible variables, so a FEEL expression evaluated against
    /// the result reads a cluster variable whenever the instance does not define a
    /// same-named local (instance/scope variables always shadow cluster ones).
    ///
    /// The common case — no cluster variables configured — returns `base`
    /// unchanged (a refcount bump, no clone), preserving the zero-copy variable
    /// resolution fast path. Only when the snapshot is non-empty does it pay a
    /// clone-and-merge. The engine is single-tenant, so the global scope plus the
    /// [`DEFAULT_TENANT`](crate::cluster_vars::DEFAULT_TENANT) tenant scope are
    /// overlaid; a variable scoped to any other tenant is not visible here.
    pub(crate) fn overlay_cluster_variables(
        &self,
        base: Arc<BTreeMap<String, Value>>,
    ) -> Arc<BTreeMap<String, Value>> {
        let guard = &self.state.cluster_variables;
        if guard.is_empty() {
            return base;
        }
        let mut merged: BTreeMap<String, Value> = BTreeMap::new();
        for (k, v) in guard.resolved_for(crate::cluster_vars::DEFAULT_TENANT) {
            merged.insert(k.clone(), v.clone());
        }
        for (k, v) in base.iter() {
            merged.insert(k.clone(), v.clone());
        }
        Arc::new(merged)
    }

    /// Builds the variable-write **events** for merging `variables` into `scope`
    /// with Zeebe propagation semantics (see [`Self::propagate_variables`]).
    ///
    /// A write that resolves to the root (process-instance) scope is emitted as
    /// the legacy flat [`crate::Event::VariablesUpdated`] so the log, read model
    /// and conditional-event re-evaluation stay byte-identical to the pre-scoping
    /// engine; a write that lands in any other scope is emitted as
    /// [`crate::Event::ScopedVariablesUpdated`]. The result is sorted by scope key
    /// for deterministic replay.
    pub(crate) fn propagated_updates(
        &self,
        instance_key: Key,
        scope: Key,
        variables: BTreeMap<String, Value>,
        local: bool,
        pending: &[crate::Event],
    ) -> Vec<crate::Event> {
        let mut writes = self.propagate_variables(instance_key, scope, variables, local, pending);
        writes.sort_by_key(|(dest, _)| *dest);
        writes
            .into_iter()
            .filter(|(_, vars)| !vars.is_empty())
            .map(|(dest, vars)| {
                if dest == 0 || dest == instance_key {
                    crate::Event::VariablesUpdated {
                        instance_key,
                        variables: vars,
                    }
                } else {
                    crate::Event::ScopedVariablesUpdated {
                        instance_key,
                        scope_key: dest,
                        variables: vars,
                    }
                }
            })
            .collect()
    }

    /// Resolves Zeebe variable **propagation** for a merge of `variables` into
    /// `target_scope`, returning the per-scope writes to emit (as
    /// [`crate::Event::ScopedVariablesUpdated`]). With `local` true every value
    /// lands in `target_scope`. Otherwise each name is written to the nearest
    /// ancestor scope (from the target upward) that already defines it; a name
    /// defined nowhere is created in the root scope. Root-only instances collapse
    /// to a single root write, matching the flat engine.
    ///
    /// The walk mirrors Zeebe `VariableBehavior.mergeDocument` exactly: at each
    /// scope, from the target up to (and including) the root, a name the scope
    /// holds with a DIFFERENT value is written there (UPDATED) and stops; a name
    /// the scope holds with an EQUAL value is NOT consumed — no record, and the
    /// name keeps propagating to the parent (#1711: a null completion value
    /// equal to an MI child's null-valued local still updates the process-scope
    /// `result` above it). A name no ancestor holds is CREATED at the root.
    pub(crate) fn propagate_variables(
        &self,
        instance_key: Key,
        target_scope: Key,
        variables: BTreeMap<String, Value>,
        local: bool,
        pending: &[crate::Event],
    ) -> Vec<(Key, BTreeMap<String, Value>)> {
        if variables.is_empty() {
            return Vec::new();
        }
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return vec![(instance_key, variables)];
        };
        let root = instance.key;
        let target = self.variable_scope_of(instance, target_scope);
        // Zeebe `VariableBehavior` skips a write whose value equals the one the
        // destination scope already holds: no VARIABLE record at all (#1537).
        // Applied here — the single resolver every propagated merge goes
        // through — so no caller can emit an unchanged write.
        // The comparison is against the value the scope will hold once the
        // earlier `pending` writes of the same batch apply, not only committed
        // state: a restoring write must not be dropped because the committed
        // value matches while a planned write changes it.
        let suppress = self.may_suppress_equal_writes(instance_key);
        let unchanged = |dest: Key, name: &str, value: &Value| {
            suppress && Self::value_in_scope(instance, pending, dest, name) == Ok(Some(value))
        };
        // Fast path: local write, or a root-only instance — one scope, no walk.
        if local || (instance.scope_variables.is_empty() && instance.scope_parents.is_empty()) {
            let dest = if local { target } else { root };
            let changed: BTreeMap<String, Value> = variables
                .into_iter()
                .filter(|(name, value)| !unchanged(dest, name, value))
                .collect();
            return vec![(dest, changed)];
        }
        let mut by_scope: BTreeMap<Key, BTreeMap<String, Value>> = BTreeMap::new();
        for (name, value) in variables {
            // Walk from the target scope upward. A scope holding the name with
            // an equal value does NOT capture the write (Zeebe consumes an
            // entry only when its value differs, #1711); the name keeps
            // propagating until a scope holds it with a different value, or
            // the root creates it. With suppression disabled (a job of the
            // instance still holds secret provenance, #1640) an equal value
            // DOES capture — the write is kept so revocation stays a
            // replayable effect.
            let mut dest = None;
            let mut cur = target;
            loop {
                let holds = if cur == root {
                    instance.variables.contains_key(&name)
                } else {
                    instance
                        .scope_variables
                        .get(&cur)
                        .is_some_and(|m| m.contains_key(&name))
                };
                let equal = suppress
                    && Self::value_in_scope(instance, pending, cur, &name) == Ok(Some(&value));
                if super::equal_write::scope_captures(holds, equal, suppress) {
                    dest = Some(cur);
                    break;
                }
                if cur == root {
                    break;
                }
                match instance.scope_parents.get(&cur) {
                    Some(&parent) if parent != cur => cur = parent,
                    _ => break,
                }
            }
            // No scope captured the write. Either the name is new everywhere —
            // the root creates it — or the walk ended at the ROOT holding an
            // equal value (suppression on), in which case nothing is emitted
            // (Zeebe `setLocalVariable` writes no record for an equal value,
            // #1537). With suppression disabled an equal value captures at its
            // scope, so a `None` there can only mean "new everywhere".
            let dest = match dest {
                Some(scope) => Some(scope),
                None if suppress && unchanged(root, &name, &value) => None,
                None => Some(root),
            };
            if let Some(dest) = dest {
                by_scope.entry(dest).or_default().insert(name, value);
            }
        }
        by_scope.into_iter().collect()
    }

    /// `variables` minus every name whose value `scope` already holds
    /// (directly, not via an ancestor). Zeebe's `VariableBehavior` writes no
    /// record for an equal-value write (#1537); every engine merge path that
    /// writes into a known scope filters through here.
    pub(crate) fn drop_unchanged(
        &self,
        instance_key: Key,
        scope: Key,
        variables: BTreeMap<String, Value>,
        pending: &[crate::Event],
    ) -> BTreeMap<String, Value> {
        let Some(instance) = self.state.instances.get(&instance_key) else {
            return variables;
        };
        // The exact scope written — NOT `variable_scope_of`, which would map a
        // not-yet-registered element scope up to its parent and compare against
        // a value the write does not replace.
        let scope = if scope == 0 { instance.key } else { scope };
        if !self.may_suppress_equal_writes(instance_key) {
            return variables;
        }
        variables
            .into_iter()
            .filter(|(name, value)| {
                Self::value_in_scope(instance, pending, scope, name) != Ok(Some(value))
            })
            .collect()
    }

    /// Whether an equal-value write of `instance_key` may be suppressed. A
    /// variable write is also a security effect: applying it revokes the
    /// mapping-time secret provenance (#1640) of every job that can see it,
    /// even when the value text is equal (an untrusted writer may restate a
    /// trusted reference). While any job of the instance still holds
    /// provenance, every write is kept so that revocation stays a replayable
    /// effect — fail closed.
    pub(crate) fn may_suppress_equal_writes(&self, instance_key: Key) -> bool {
        self.state.provenance_jobs_of(instance_key).next().is_none()
    }

    /// The value `name` holds directly in `scope` (the root scope reads the
    /// instance's root variables), without walking ancestors — as seen after
    /// the not-yet-applied `pending` events of the current batch (the latest
    /// pending write to `scope` wins over committed state).
    ///
    /// Fails closed: `Err(())` when a pending event mutates `scope`'s variables
    /// through any path other than a plain variable write (an ad-hoc tool's
    /// `outputCollection` append, a scope being opened/re-seeded/torn down,
    /// the instance's payload being cleared). The value after the batch is
    /// then not known here, so the caller must keep the write rather than
    /// risk dropping a restoring one.
    pub(super) fn value_in_scope<'a>(
        instance: &'a crate::state::ProcessInstance,
        pending: &'a [crate::Event],
        scope: Key,
        name: &str,
    ) -> Result<Option<&'a Value>, ()> {
        use crate::Event as E;
        let root = instance.key;
        let norm = |k: Key| if k == 0 { root } else { k };
        for event in pending.iter().rev() {
            let written = match event {
                E::VariablesUpdated {
                    instance_key,
                    variables,
                } if *instance_key == root && scope == root => variables.get(name),
                E::ScopedVariablesUpdated {
                    instance_key,
                    scope_key,
                    variables,
                } if *instance_key == root && norm(*scope_key) == scope => variables.get(name),
                E::AdHocToolCompleted {
                    instance_key,
                    container_key: k,
                    ..
                }
                | E::AdHocToolActivated {
                    instance_key,
                    child_key: k,
                    ..
                }
                | E::MultiInstanceChildActivated {
                    instance_key,
                    child_key: k,
                    ..
                }
                | E::VariableScopeCreated {
                    instance_key,
                    scope_key: k,
                    ..
                }
                | E::VariableScopeDestroyed {
                    instance_key,
                    scope_key: k,
                }
                | E::ElementCompleted {
                    instance_key,
                    element_instance_key: k,
                    ..
                }
                | E::ElementTerminated {
                    instance_key,
                    element_instance_key: k,
                    ..
                } if *instance_key == root && norm(*k) == scope => return Err(()),
                E::ParallelJoinReset { instance_key, .. }
                | E::ProcessInstanceCompleted { instance_key }
                | E::ProcessInstanceTerminated { instance_key, .. }
                | E::ProcessInstanceMigrated { instance_key, .. }
                    if *instance_key == root =>
                {
                    return Err(());
                }
                _ => None,
            };
            if written.is_some() {
                return Ok(written);
            }
        }
        Ok(if scope == instance.key {
            instance.variables.get(name)
        } else {
            instance
                .scope_variables
                .get(&scope)
                .and_then(|m| m.get(name))
        })
    }

    /// Resolves a job's type at job-creation time (Zeebe
    /// `BpmnJobBehavior.evalTypeExp`). A static type is returned verbatim. A
    /// FEEL expression (a leading `=`, e.g. `=jobType` or `="worker-" + region`)
    /// must evaluate to a non-empty `STRING` of at most
    /// [`expression::MAX_JOB_TYPE_LENGTH`] characters; anything else (evaluation
    /// error, `null`, wrong type, empty, too long) is an `EXTRACT_VALUE_ERROR`
    /// [`expression::Failure`] that the caller raises as an incident with no job
    /// created (#1390).
    pub(crate) fn resolve_job_type(
        &self,
        vars: &BTreeMap<String, Value>,
        job_type: &str,
    ) -> Result<String, expression::Failure> {
        if !expression::is_expression(job_type) {
            return Ok(job_type.to_string());
        }
        expression::evaluate_non_empty_string(job_type, vars, expression::MAX_JOB_TYPE_LENGTH)
    }

    /// Resolves a job's retry count at job-creation time (Zeebe
    /// `BpmnJobBehavior.evalRetriesExp` -> `evaluateLongExpression`). `None` (no
    /// declaration) is [`crate::state::DEFAULT_JOB_RETRIES`]; a literal or FEEL
    /// value must be a `NUMBER` (floored at 0), else an `EXTRACT_VALUE_ERROR`.
    pub(crate) fn resolve_job_retries(
        &self,
        vars: &BTreeMap<String, Value>,
        raw: Option<&str>,
    ) -> Result<i32, expression::Failure> {
        let Some(raw) = raw else {
            return Ok(crate::state::DEFAULT_JOB_RETRIES);
        };
        let n = expression::evaluate_long(raw, vars)?;
        Ok(n.clamp(0, i64::from(i32::MAX)) as i32)
    }

    /// Resolves a user task's assignee (Zeebe
    /// `BpmnUserTaskBehavior.evaluateAssigneeExpression` ->
    /// `evaluateStringExpression`). An absent declaration (or an empty static
    /// value) is unassigned; an expression must yield a `STRING` — a `null`
    /// result is an `EXTRACT_VALUE_ERROR`, like any other failure (#1398). The
    /// raw `=expr` text is never returned.
    pub(crate) fn resolve_user_task_assignee(
        &self,
        vars: &BTreeMap<String, Value>,
        raw: Option<&str>,
    ) -> Result<Option<String>, expression::Failure> {
        let Some(raw) = raw else {
            return Ok(None);
        };
        Ok(Some(expression::evaluate_string(raw, vars)?).filter(|s| !s.is_empty()))
    }

    /// Resolves a user task's due / follow-up date (Zeebe
    /// `evaluateDateTimeExpression(.., isNullable = true)`): absent or `null` is
    /// no date; otherwise a `DATE_TIME` or ISO-8601 date-time `STRING`, else an
    /// `EXTRACT_VALUE_ERROR` (#1398).
    pub(crate) fn resolve_user_task_date(
        &self,
        vars: &BTreeMap<String, Value>,
        raw: Option<&str>,
    ) -> Result<Option<String>, expression::Failure> {
        match raw {
            None => Ok(None),
            Some(raw) => expression::evaluate_nullable_date_time(raw, vars),
        }
    }

    /// Resolves a user-task candidate list (groups or users). A static value is
    /// a comma-separated list; an expression must yield an `ARRAY` of `STRING`s
    /// (Zeebe `evaluateArrayOfStringsExpression`), else an
    /// `EXTRACT_VALUE_ERROR` (#1398). `None` resolves to an empty list.
    pub(crate) fn resolve_user_task_list(
        &self,
        vars: &BTreeMap<String, Value>,
        raw: Option<&str>,
    ) -> Result<Vec<String>, expression::Failure> {
        let Some(raw) = raw else {
            return Ok(Vec::new());
        };
        if expression::is_expression(raw) {
            return expression::evaluate_array_of_strings(raw, vars);
        }
        Ok(raw
            .split(',')
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(str::to_string)
            .collect())
    }

    /// Resolves a user task's priority (Zeebe
    /// `BpmnUserTaskBehavior.evaluatePriorityExpression`): an integral `NUMBER`
    /// in `[0,100]`, else an `EXTRACT_VALUE_ERROR` (#1398). Absent is
    /// [`DEFAULT_PRIORITY`].
    pub(crate) fn resolve_user_task_priority(
        &self,
        vars: &BTreeMap<String, Value>,
        raw: Option<&str>,
    ) -> Result<i32, expression::Failure> {
        match raw {
            None => Ok(DEFAULT_PRIORITY),
            Some(raw) => expression::evaluate_user_task_priority(raw, vars),
        }
    }

    /// Resolves a job's priority (Zeebe `BpmnJobBehavior.evalPriorityExp`): an
    /// 32-bit integral `NUMBER`, else an `EXTRACT_VALUE_ERROR` (#1398). Absent
    /// is [`Self::default_job_priority`].
    pub(crate) fn resolve_job_priority(
        &self,
        vars: &BTreeMap<String, Value>,
        raw: Option<&str>,
    ) -> Result<i32, expression::Failure> {
        match raw {
            None => Ok(self.default_job_priority()),
            Some(raw) => {
                expression::evaluate_job_priority(raw, vars, self.camunda_job_priority_active())
            }
        }
    }

    /// Resolves every user-task property expression (Zeebe
    /// `BpmnUserTaskBehavior.evaluateUserTaskExpressions`): the first failure
    /// is the task's `EXTRACT_VALUE_ERROR` and no task is created (#1398). The
    /// single resolution path for element user tasks and ad-hoc user-task
    /// tools.
    pub(crate) fn resolve_user_task_props(
        &self,
        vars: &BTreeMap<String, Value>,
        props: &crate::model::UserTaskProps,
    ) -> Result<ResolvedUserTask, expression::Failure> {
        Ok(ResolvedUserTask {
            assignee: self.resolve_user_task_assignee(vars, props.assignee.as_deref())?,
            candidate_groups: self
                .resolve_user_task_list(vars, props.candidate_groups.as_deref())?,
            candidate_users: self.resolve_user_task_list(vars, props.candidate_users.as_deref())?,
            due_date: self.resolve_user_task_date(vars, props.due_date.as_deref())?,
            follow_up_date: self.resolve_user_task_date(vars, props.follow_up_date.as_deref())?,
            priority: self.resolve_user_task_priority(vars, props.priority.as_deref())?,
        })
    }

    /// Resolves the full job-creation properties (Zeebe
    /// `BpmnJobBehavior.evaluateJobExpressions`): type, retries and priority.
    /// The single resolution path for every job the engine mints (element,
    /// listener, ad-hoc tool / agent jobs), so no job site can fall back
    /// silently (#1398).
    pub(crate) fn resolve_job_props(
        &self,
        vars: &BTreeMap<String, Value>,
        job_type: &str,
        retries: Option<&str>,
        priority: Option<&str>,
    ) -> Result<JobProps, expression::Failure> {
        Ok(JobProps {
            job_type: self.resolve_job_type(vars, job_type)?,
            retries: self.resolve_job_retries(vars, retries)?,
            priority: self.resolve_job_priority(vars, priority)?,
        })
    }

    /// Resolves a user task's form linkage from its `zeebe:formDefinition`,
    /// enforcing the Zeebe invariant that `formId` and `externalReference` are
    /// mutually exclusive. An `externalReference` wins: it is surfaced verbatim
    /// and suppresses numeric `form_key` resolution, so a task never surfaces
    /// both a `formKey` and an `externalFormReference` (its binding is moot).
    ///
    /// A `formId` dispatches on its declared binding (Zeebe
    /// `BpmnUserTaskBehavior.findLinkedForm`):
    ///
    /// * `latest` (the default) binds the latest deployed form version;
    /// * `deployment` binds the version deployed **alongside the process
    ///   definition** (the same `deployment_key` — `deployment_key` is `0` for
    ///   a definition restored from a pre-#1193 snapshot, which matches no
    ///   deployment and therefore misses rather than mis-binding);
    /// * `versionTag` binds the version carrying the declared tag.
    ///
    /// A `deployment`/`versionTag` miss is a [`FormLinkage::Miss`] (the caller
    /// raises a resolvable incident and creates no task); an unmatched `latest`
    /// `formId` leaves the key unset, exactly as before #1193.
    pub(crate) fn resolve_user_task_form_linkage(
        &self,
        instance_key: Key,
        props: &crate::model::UserTaskProps,
    ) -> FormLinkage {
        if let Some(external) = &props.external_form_reference {
            return FormLinkage::Unbound {
                external_form_reference: Some(external.clone()),
            };
        }
        let Some(form_id) = props.form_id.as_deref() else {
            return FormLinkage::Unbound {
                external_form_reference: None,
            };
        };
        match props.form_binding_type {
            crate::model::BindingType::Latest => match self.state.forms.get(form_id) {
                Some(form) => FormLinkage::Resolved { form_key: form.key },
                None => FormLinkage::Unbound {
                    external_form_reference: None,
                },
            },
            crate::model::BindingType::Deployment => {
                let deployment_key = self
                    .state
                    .instances
                    .get(&instance_key)
                    .and_then(|instance| self.state.definition_for(instance))
                    .map(|definition| definition.deployment_key)
                    .unwrap_or(0);
                let resolved = self
                    .state
                    .form_versions
                    .values()
                    .filter(|form| form.form_id == form_id)
                    .filter(|form| deployment_key != 0 && form.deployment_key == deployment_key)
                    .max_by_key(|form| form.version);
                match resolved {
                    Some(form) => FormLinkage::Resolved { form_key: form.key },
                    None => FormLinkage::Miss {
                        reason: format!(
                            "Expected to find a form with id '{form_id}' in the same deployment \
                             as the process, but no such form was found. Deploy the form together \
                             with the process (or migrate the process instance to a process \
                             definition deployed together with the intended form) and resolve \
                             the incident."
                        ),
                    },
                }
            }
            crate::model::BindingType::VersionTag => {
                let tag = props.form_version_tag.as_deref().unwrap_or_default();
                let resolved = self
                    .state
                    .form_versions
                    .values()
                    .filter(|form| form.form_id == form_id)
                    .filter(|form| !tag.is_empty() && form.version_tag.as_deref() == Some(tag))
                    .max_by_key(|form| form.version);
                match resolved {
                    Some(form) => FormLinkage::Resolved { form_key: form.key },
                    None => FormLinkage::Miss {
                        reason: format!(
                            "Expected to find a form with id '{form_id}' and version tag '{tag}', \
                             but no such form was found. Deploy a form version carrying that tag \
                             and resolve the incident."
                        ),
                    },
                }
            }
        }
    }

    /// Resolves a timer's due time (and, for a cycle, its re-arm interval) at
    /// timer-creation time, honouring a FEEL timer expression
    /// ([`crate::model::TimerDef`]) when one is declared on the element, and
    /// using the statically-parsed `fallback_millis` only when none is.
    ///
    /// Returns a [`ResolvedTimer`]: `due_at` is an absolute epoch time in the
    /// engine's millisecond clock, `interval_millis` is the delay used to re-arm
    /// a repeating (cycle) timer (0 for an absolute date), and `repetitions` is
    /// a bounded cycle's `Rn` fire count (#1596). `vars`
    /// is the scoped view the timer's element sees (empty for a process-level
    /// start timer evaluated at deploy against an empty context). A declared
    /// expression that fails to evaluate, or whose result is not a valid
    /// duration / cycle / date-time, is an `EXTRACT_VALUE_ERROR`
    /// [`expression::Failure`] (Zeebe `CatchEventBehavior` timer evaluation) —
    /// never the static fallback (#1398).
    pub(crate) fn resolve_timer(
        &self,
        vars: &BTreeMap<String, Value>,
        def: Option<&crate::model::TimerDef>,
        base_now: u64,
        fallback_millis: u64,
    ) -> Result<ResolvedTimer, expression::Failure> {
        let resolved = |due_at, interval_millis, repetitions| ResolvedTimer {
            due_at,
            interval_millis,
            repetitions,
        };
        let Some(def) = def else {
            return Ok(resolved(
                base_now.saturating_add(fallback_millis),
                fallback_millis,
                None,
            ));
        };
        match def.kind {
            crate::model::TimerDefKind::Duration => {
                let ms = expression::evaluate_timer(
                    &def.expr,
                    vars,
                    "duration",
                    crate::temporal::parse_duration_millis,
                )?;
                Ok(resolved(base_now.saturating_add(ms), ms, None))
            }
            crate::model::TimerDefKind::Cycle => {
                let cycle = expression::evaluate_timer(
                    &def.expr,
                    vars,
                    "cycle",
                    crate::engine::timer_cycle::TimerCycle::parse,
                )?;
                let (due_at, repetitions) = cycle.first_due(base_now);
                Ok(resolved(due_at, cycle.interval_millis(), repetitions))
            }
            crate::model::TimerDefKind::Date => {
                let dt = expression::evaluate_timer(&def.expr, vars, "date-time", |s| {
                    crate::feel::temporal::DateTime::parse(s.trim())
                })?;
                Ok(resolved(
                    (dt.epoch_nanos() / 1_000_000).max(0) as u64,
                    0,
                    None,
                ))
            }
        }
    }

    /// Looks up the FEEL timer expression declared on `element_id` in the process
    /// definition that owns `instance_key` (if any).
    /// Resolves the next due date of a fired **cycle** timer (Zeebe
    /// `TimerTriggerProcessor.rescheduleTimer`): the cycle definition is
    /// re-evaluated against `vars` (a FEEL cycle sees current variables), then
    /// an interval cycle re-arms at `previous_due_at + interval`, or at
    /// `now + interval` when that is not after now
    /// ([`crate::engine::timer_cycle::rearm_after`]), and a cron cycle at its next match after `max(previous_due_at,
    /// now)` — see [`crate::engine::timer_cycle`]. Without a declared definition the
    /// static `fallback_millis` period is used with the same re-arm rule.
    pub(crate) fn resolve_cycle_rearm(
        &self,
        vars: &BTreeMap<String, Value>,
        def: Option<&crate::model::TimerDef>,
        previous_due_at: u64,
        fallback_millis: u64,
    ) -> Result<u64, expression::Failure> {
        match def {
            Some(def) if def.kind == crate::model::TimerDefKind::Cycle => {
                let cycle = expression::evaluate_timer(
                    &def.expr,
                    vars,
                    "cycle",
                    crate::engine::timer_cycle::TimerCycle::parse,
                )?;
                Ok(cycle.next_due(previous_due_at, self.now))
            }
            Some(def) => Ok(self
                .resolve_timer(vars, Some(def), previous_due_at, fallback_millis)?
                .due_at),
            // Same missed-fire collapse as a declared interval cycle.
            None => Ok(crate::engine::timer_cycle::rearm_fixed(
                previous_due_at,
                self.now,
                fallback_millis,
            )),
        }
    }

    /// The variables a process-level **start event** expression sees: no
    /// instance scope exists yet, so only the replicated
    /// [cluster variables](crate::cluster_vars) (global + default tenant,
    /// overlaid exactly as for an instance) — Zeebe evaluates a timer
    /// start event's expression with the deployment's tenant and no variable
    /// scope (#1878).
    pub(crate) fn start_event_variables(&self) -> BTreeMap<String, Value> {
        let overlaid = self.overlay_cluster_variables(Arc::new(BTreeMap::new()));
        Arc::try_unwrap(overlaid).unwrap_or_else(|shared| (*shared).clone())
    }

    pub(crate) fn timer_def_of(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> Option<crate::model::TimerDef> {
        self.process_of_instance(instance_key)
            .and_then(|p| p.element(element_id))
            .and_then(|e| e.timer.clone())
    }

    /// Resolves a variable scope key to the process instance that owns it. The
    /// key may be the process instance itself or any of its active element
    /// instances; nano keeps a single instance-level variable scope, so both map
    /// to the same instance.
    pub(crate) fn resolve_scope(&self, scope_key: Key) -> Option<Key> {
        if self.state.instances.contains_key(&scope_key) {
            return Some(scope_key);
        }
        self.state
            .instances
            .values()
            .find(|i| i.active.contains_key(&scope_key))
            .map(|i| i.key)
    }

    /// The open join instance of `element_id` in flow-scope instance `scope`
    /// (#1580: joins count per flow-scope instance).
    pub(crate) fn join_eik(&self, instance_key: Key, scope: Key, element_id: &str) -> Option<Key> {
        self.state
            .instances
            .get(&instance_key)?
            .join_instances
            .get(&state::JoinKey::new(scope, element_id))
            .copied()
    }

    /// Writes `value` to `target` (a plain name or a dotted path) inside the
    /// accumulating merge map, seeding nested context from the existing instance
    /// variables so a partial-path mapping (`order.total`) preserves the other
    /// members of `order`.
    fn assign_io_target(
        result: &mut BTreeMap<String, Value>,
        vars: &BTreeMap<String, Value>,
        target: &str,
        value: Value,
    ) -> Result<(), IoMappingFailure> {
        let parts = io_target_segments(target);
        let too_deep = || IoMappingFailure {
            reason: format!(
                "io mapping target '{}' nests its value past the maximum stored depth of {}",
                target,
                crate::model::MAX_STORED_VALUE_DEPTH
            ),
        };
        // Each segment past the first nests the value one level: refuse an
        // over-long path before `set_io_path` recurses over it. Only under the
        // replicated `Bounded` stamp: a legacy entry composes as before.
        let bounded = crate::feel::bounded();
        if bounded && parts.len() > crate::model::MAX_STORED_VALUE_DEPTH {
            return Err(too_deep());
        }
        let (top, composed) = match parts.as_slice() {
            [] => return Ok(()),
            [single] => (*single, value),
            [top, rest @ ..] => {
                let mut root = result
                    .get(*top)
                    .or_else(|| vars.get(*top))
                    .cloned()
                    .unwrap_or_else(|| Value::Map(std::collections::BTreeMap::new()));
                Self::set_io_path(&mut root, rest, value);
                (*top, root)
            }
        };
        // A dotted target nests the value one level per segment: refuse a
        // composed value the journal could not decode (#2390).
        if bounded && composed.depth_exceeds(crate::model::MAX_STORED_VALUE_DEPTH) {
            return Err(too_deep());
        }
        result.insert(top.to_string(), composed);
        Ok(())
    }

    /// Sets a nested path inside a [`Value`], coercing intermediate nodes to
    /// maps as needed.
    pub(crate) fn set_io_path(node: &mut Value, parts: &[&str], value: Value) {
        let Some((head, tail)) = parts.split_first() else {
            *node = value;
            return;
        };
        if !matches!(node, Value::Map(_)) {
            *node = Value::Map(std::collections::BTreeMap::new());
        }
        if let Value::Map(map) = node {
            let entry = map
                .entry((*head).to_string())
                .or_insert_with(|| Value::Map(std::collections::BTreeMap::new()));
            Self::set_io_path(entry, tail, value);
        }
    }

    /// Cloned input mappings declared on an element (empty if none).
    pub(crate) fn io_inputs(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> Vec<crate::model::Mapping> {
        self.process_of_instance(instance_key)
            .and_then(|p| p.element(element_id))
            .map(|e| e.io.inputs.clone())
            .unwrap_or_default()
    }

    /// Cloned output mappings declared on an element (empty if none).
    pub(crate) fn io_outputs(
        &self,
        instance_key: Key,
        element_id: &str,
    ) -> Vec<crate::model::Mapping> {
        let Some(process) = self.process_of_instance(instance_key) else {
            return Vec::new();
        };
        if let Some(element) = process.element(element_id) {
            return element.io.outputs.clone();
        }
        // A nested ad-hoc container with `end` listeners applies its mappings
        // itself, before they run (#4862); they live in the outer catalog.
        if !process
            .adhoc
            .iter()
            .any(|d| d.container_id == element_id && !d.end_listeners.is_empty())
        {
            return Vec::new();
        }
        process
            .adhoc
            .iter()
            .flat_map(|d| &d.tools)
            .find(|t| t.element_id == element_id)
            .map(|t| t.io.outputs.clone())
            .unwrap_or_default()
    }
}

/// The canonical segmentation of an io-mapping target path: the single
/// interpretation shared by assignment and secret provenance (#1640).
pub(crate) fn io_target_segments(target: &str) -> Vec<&str> {
    target.split('.').filter(|p| !p.is_empty()).collect()
}

/// The value a dotted io-mapping target path addresses inside `node` (the
/// read counterpart of `Engine::set_io_path`); `None` when a segment is
/// missing or crosses a non-map value.
pub(crate) fn value_at_io_path<'v>(node: &'v Value, parts: &[&str]) -> Option<&'v Value> {
    let mut current = node;
    for part in parts {
        match current {
            Value::Map(map) => current = map.get(*part)?,
            _ => return None,
        }
    }
    Some(current)
}

/// `true` when writing dotted path `b` replaces (part of) the value at `a`, or
/// vice versa: equal paths, or one is a dotted ancestor of the other.
fn paths_overlap(a: &str, b: &str) -> bool {
    a.is_empty()
        || b.is_empty()
        || a == b
        || a.strip_prefix(b).is_some_and(|r| r.starts_with('.'))
        || b.strip_prefix(a).is_some_and(|r| r.starts_with('.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn padded_io_mapping_sources_are_charged_before_the_trim() {
        // #2390: an `=1` source padded past the source bound must fail, not
        // evaluate as a two-byte expression.
        let pad = " ".repeat(crate::feel::MAX_EVAL_ELEMENTS as usize + 1);
        let vars = BTreeMap::new();
        for src in [format!("=1{pad}"), format!("{pad}=1")] {
            let err = Engine::eval_io_mapping_source(&src, &vars).expect_err("must fail");
            assert!(err.0.contains("allocated elements"), "{}", err.0);
        }
    }

    #[test]
    fn correlation_treats_whitespace_only_key_as_absent() {
        // A whitespace-only declaration is not a real correlation-key
        // expression; it must resolve to Ok("") (absent) rather than being fed
        // to the FEEL parser and raising a spurious incident.
        let engine = Engine::new();
        let vars = BTreeMap::new();
        assert_eq!(
            engine.resolve_correlation_value(&vars, "   "),
            Ok(String::new())
        );
        assert_eq!(
            engine.resolve_correlation_value(&vars, ""),
            Ok(String::new())
        );
    }

    #[test]
    fn correlation_surfaces_unevaluable_declared_key() {
        // A genuinely declared key that cannot evaluate (missing variable)
        // must return Err so the caller can raise an incident.
        let engine = Engine::new();
        let vars = BTreeMap::new();
        assert!(engine
            .resolve_correlation_value(&vars, "missingVar")
            .is_err());
    }

    #[test]
    fn correlation_accepts_string_and_number_only() {
        // Zeebe `evaluateMessageCorrelationKeyExpression`.
        let engine = Engine::new();
        let mut vars = BTreeMap::new();
        vars.insert("n".to_string(), Value::Int(42));
        vars.insert("s".to_string(), Value::Str("k".to_string()));
        vars.insert("b".to_string(), Value::Bool(true));
        assert_eq!(
            engine.resolve_correlation_value(&vars, "n"),
            Ok("42".into())
        );
        assert_eq!(
            engine.resolve_correlation_value(&vars, "=s"),
            Ok("k".into())
        );
        let f = engine.resolve_correlation_value(&vars, "b").unwrap_err();
        assert!(f.message.contains("'BOOLEAN'"), "{}", f.message);
    }

    #[test]
    fn user_task_assignee_null_or_failure_is_an_error_never_the_expression_text() {
        // #900 then #1398: a `=FEEL` assignee that is null, missing or
        // malformed is an EXTRACT_VALUE_ERROR (Zeebe `evaluateStringExpression`)
        // — and never the raw `=expr` stored as the assignee.
        let engine = Engine::new();
        let mut vars = BTreeMap::new();
        vars.insert("nullVar".to_string(), Value::Null);
        vars.insert("x".to_string(), Value::Str("alice".to_string()));
        for raw in ["=nullVar", "=missing", "=1 + "] {
            assert!(
                engine.resolve_user_task_assignee(&vars, Some(raw)).is_err(),
                "{raw}"
            );
        }
        assert_eq!(
            engine.resolve_user_task_assignee(&vars, Some("=x")),
            Ok(Some("alice".to_string()))
        );
        assert_eq!(
            engine.resolve_user_task_assignee(&vars, Some("bob")),
            Ok(Some("bob".to_string()))
        );
        assert_eq!(engine.resolve_user_task_assignee(&vars, None), Ok(None));
    }

    #[test]
    fn user_task_date_is_nullable() {
        let engine = Engine::new();
        let mut vars = BTreeMap::new();
        vars.insert("nullVar".to_string(), Value::Null);
        vars.insert(
            "dateStr".to_string(),
            Value::Str("2026-01-01T00:00:00Z".to_string()),
        );
        vars.insert("bad".to_string(), Value::Str("soon".to_string()));
        assert_eq!(
            engine.resolve_user_task_date(&vars, Some("=nullVar")),
            Ok(None)
        );
        assert_eq!(
            engine.resolve_user_task_date(&vars, Some("=missing")),
            Ok(None)
        );
        assert_eq!(
            engine.resolve_user_task_date(&vars, Some("=dateStr")),
            Ok(Some("2026-01-01T00:00:00Z".to_string()))
        );
        assert!(engine.resolve_user_task_date(&vars, Some("=bad")).is_err());
        assert!(engine.resolve_user_task_date(&vars, Some("=1 + ")).is_err());
    }

    #[test]
    fn cluster_variable_overlay_empty_returns_base_unchanged() {
        // The hot path: with no cluster variables configured, the overlay is a
        // no-op refcount bump — the very same allocation is returned.
        let engine = Engine::new();
        let mut base = BTreeMap::new();
        base.insert("x".to_string(), Value::Int(1));
        let base = Arc::new(base);
        let out = engine.overlay_cluster_variables(Arc::clone(&base));
        assert!(Arc::ptr_eq(&base, &out), "empty snapshot must not clone");
    }

    /// Creates a cluster variable through the replicated command (#1657).
    fn put(engine: &mut Engine, tenant: Option<&str>, name: &str, value: Value) {
        engine
            .apply_command(crate::Command::CreateClusterVariable {
                tenant_id: tenant.map(str::to_string),
                name: name.to_string(),
                value,
                kind: crate::cluster_vars::ClusterVariableKind::Json,
                metadata: Default::default(),
                distributed: false,
                revision: 0,
            })
            .unwrap();
    }

    #[test]
    fn cluster_variable_overlay_layers_under_instance_variables() {
        use crate::cluster_vars::DEFAULT_TENANT;

        let mut engine = Engine::new();
        // A global var, and a same-named var the instance will shadow.
        put(&mut engine, None, "region", Value::Str("EMEA".to_string()));
        put(
            &mut engine,
            None,
            "shared",
            Value::Str("from-global".to_string()),
        );
        // A default-tenant var (visible to the single-tenant engine).
        put(&mut engine, Some(DEFAULT_TENANT), "tier", Value::Int(2));
        // A var scoped to some other tenant must NOT be visible.
        put(
            &mut engine,
            Some("other"),
            "secret",
            Value::Str("nope".to_string()),
        );

        let mut base = BTreeMap::new();
        base.insert(
            "shared".to_string(),
            Value::Str("from-instance".to_string()),
        );
        let out = engine.overlay_cluster_variables(Arc::new(base));

        assert_eq!(out.get("region"), Some(&Value::Str("EMEA".to_string())));
        assert_eq!(out.get("tier"), Some(&Value::Int(2)));
        assert_eq!(
            out.get("secret"),
            None,
            "other-tenant var must be invisible"
        );
        assert_eq!(
            out.get("shared"),
            Some(&Value::Str("from-instance".to_string())),
            "instance variable must shadow the same-named cluster variable"
        );
    }

    /// #1296: a `SECRET_REFERENCE` cluster variable's value is ordinary JSON
    /// that may carry `camunda.secrets.<name>` reference text. The engine NEVER
    /// resolves it — the overlay hands the reference text through unchanged, so
    /// nothing resolved can ever reach the journal or a snapshot. (Resolution
    /// happens at job activation, host-side.)
    #[test]
    fn cluster_variable_overlay_passes_secret_reference_text_through() {
        let mut engine = Engine::new();
        put(
            &mut engine,
            None,
            "api_token",
            Value::Str("camunda.secrets.API_TOKEN".to_string()),
        );

        let out = engine.overlay_cluster_variables(Arc::new(BTreeMap::new()));
        assert_eq!(
            out.get("api_token"),
            Some(&Value::Str("camunda.secrets.API_TOKEN".to_string())),
            "the reference text passes through verbatim, never resolved"
        );
    }
}

// Test-only probe counting how often the conditional re-evaluation candidate
// filter inspects a changed write, so a regression test can bound its work:
// each referenced name must cost ONE lookup per subscription, never one scan
// per changed variable (the O(subscriptions x references x changed variables)
// blow-up Copilot flagged on #1419). A `thread_local` keeps the production
// `Engine` struct and its `Send` guarantee untouched; `cfg(test)` compiles it
// out of every shipped build. It lives BELOW the trailing `#[cfg(test)] mod
// tests` because the feel_fallback_lint source scan stops at the first
// column-0 `#[cfg(test)]` — a probe above the production code would hide every
// FEEL site below it from the lint.
#[cfg(test)]
thread_local! {
    static CONDITIONAL_WRITE_CHECKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Zeroes the [`CONDITIONAL_WRITE_CHECKS`] probe before the measured command.
#[cfg(test)]
pub(crate) fn reset_conditional_write_checks() {
    CONDITIONAL_WRITE_CHECKS.with(|c| c.set(0));
}

/// Reads the [`CONDITIONAL_WRITE_CHECKS`] probe after the measured command.
#[cfg(test)]
pub(crate) fn conditional_write_checks() -> u64 {
    CONDITIONAL_WRITE_CHECKS.with(std::cell::Cell::get)
}

/// Records one changed-write inspection by the candidate filter.
#[cfg(test)]
pub(crate) fn note_conditional_write_check() {
    CONDITIONAL_WRITE_CHECKS.with(|c| c.set(c.get() + 1));
}

#[cfg(test)]
thread_local! {
    static CONDITIONAL_CANDIDATE_VISITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Zeroes the [`CONDITIONAL_CANDIDATE_VISITS`] probe before the measured command.
#[cfg(test)]
pub(crate) fn reset_conditional_candidate_visits() {
    CONDITIONAL_CANDIDATE_VISITS.with(|c| c.set(0));
}

/// Reads the [`CONDITIONAL_CANDIDATE_VISITS`] probe.
#[cfg(test)]
pub(crate) fn conditional_candidate_visits() -> u64 {
    CONDITIONAL_CANDIDATE_VISITS.with(std::cell::Cell::get)
}

/// Records one subscription considered by the conditional candidate filter.
#[cfg(test)]
pub(crate) fn note_conditional_candidate_visit() {
    CONDITIONAL_CANDIDATE_VISITS.with(|c| c.set(c.get() + 1));
}

#[cfg(test)]
thread_local! {
    static CONDITIONAL_INDEX_BUILD_VISITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Zeroes the [`CONDITIONAL_INDEX_BUILD_VISITS`] probe (#3102).
#[cfg(test)]
pub(crate) fn reset_conditional_index_build_visits() {
    CONDITIONAL_INDEX_BUILD_VISITS.with(|c| c.set(0));
}

/// Reads the [`CONDITIONAL_INDEX_BUILD_VISITS`] probe (#3102).
#[cfg(test)]
pub(crate) fn conditional_index_build_visits() -> u64 {
    CONDITIONAL_INDEX_BUILD_VISITS.with(std::cell::Cell::get)
}

/// Records one subscription scanned while (re)building the conditional index.
#[cfg(test)]
pub(crate) fn note_conditional_index_build_visit() {
    CONDITIONAL_INDEX_BUILD_VISITS.with(|c| c.set(c.get() + 1));
}

/// A timer resolved at creation time (see [`Engine::resolve_timer`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedTimer {
    pub(crate) due_at: u64,
    pub(crate) interval_millis: u64,
    /// The `n` of a bounded `Rn/…` cycle; `None` when unbounded / not a cycle.
    pub(crate) repetitions: Option<u32>,
}

/// The remaining-fire count a cycle timer re-arms with after a fire that had
/// `remaining` fires left (including itself), or `None` when that fire was the
/// last and the cycle must NOT re-arm (Zeebe stops an `R2/…` cycle after two
/// fires, #1596). An unbounded cycle (`None`) always re-arms unbounded.
pub(crate) fn rearm_repetitions(remaining: Option<u32>) -> Option<Option<u32>> {
    match remaining {
        None => Some(None),
        Some(n) if n > 1 => Some(Some(n - 1)),
        Some(_) => None,
    }
}

#[cfg(test)]
thread_local! {
    /// Test probe (#3562): list elements deep-copied into full scoped
    /// variable views. A per-completion full view of an ad-hoc container's
    /// growing `outputCollection` makes a turn's drain quadratic.
    static VIEW_LIST_CLONES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn note_view_list_clones(local: &BTreeMap<String, Value>) {
    let n: usize = local
        .values()
        .map(|v| match v {
            Value::List(l) => l.len(),
            _ => 0,
        })
        .sum();
    VIEW_LIST_CLONES.with(|c| c.set(c.get().saturating_add(n as u64)));
}

/// Zeroes the [`VIEW_LIST_CLONES`] probe before the measured commands.
#[cfg(all(test, feature = "serde"))]
pub(crate) fn reset_view_list_clones() {
    VIEW_LIST_CLONES.with(|c| c.set(0));
}

/// The [`VIEW_LIST_CLONES`] probe's count since the last reset.
#[cfg(all(test, feature = "serde"))]
pub(crate) fn view_list_clones() -> u64 {
    VIEW_LIST_CLONES.with(std::cell::Cell::get)
}
