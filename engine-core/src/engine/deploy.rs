//! Deployment: bundle and single-resource deploy, duplicate detection, versioning, and deployment install on replay.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::BTreeSet;

use super::{Engine, EngineError};
use crate::event::Event;
use crate::identity::IdentityApply;
use crate::model::{ElementId, ElementKind, ProcessDefinition};
use crate::state::{self, Key};

/// The outcome of installing a replicated deployment seed (#3053).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[must_use]
pub struct InstallReceipt {
    /// A carried identity whole-state sync merged but refused an entity
    /// this state could not prove deleted: the install is not a complete
    /// delivery, and the deliverer must retry with a fresher capture.
    pub identity_sync_incomplete: bool,
}

impl InstallReceipt {
    /// Folds another partition's receipt into this one.
    pub fn merge(&mut self, other: InstallReceipt) {
        self.identity_sync_incomplete |= other.identity_sync_incomplete;
    }
}

impl Engine {
    ///
    /// Only [`Event::ProcessDeployed`] events are applied: message-start
    /// subscriptions and timer-start arming are intentionally skipped so those
    /// start events remain owned by the single deployment partition (otherwise a
    /// timer-start would fire once per partition). Used by a multi-partition host
    /// to replicate partition 0's deployments to the others.
    pub fn install_deployment(&mut self, events: &[Event]) {
        let _ = self.install_deployment_receipt(events);
    }

    /// [`install_deployment`](Self::install_deployment), returning its
    /// [`InstallReceipt`] (#3053): whether a carried identity sync merged
    /// incompletely, which a peer must report to its deliverer rather than
    /// acknowledge as a successful install.
    pub fn install_deployment_receipt(&mut self, events: &[Event]) -> InstallReceipt {
        let mut receipt = InstallReceipt::default();
        for event in events {
            // Advance the local key generator past any installed key that belongs
            // to THIS partition, exactly as `replay_partition` does. This matters
            // when a partition installs a deployment it also minted (a Raft replica
            // actor for the deploy-owning partition): without it the replica's
            // instance-key counter lags the leader's by the number of keys the
            // deploy minted, so a replicated `CreateInstance` mints a divergent key
            // and the replica forks. Keys minted by OTHER partitions never advance
            // this counter (partition guard), so the common in-memory fan-out to
            // non-owning partitions is unchanged.
            event.advance_allocator(self.partition_id, &mut self.next_local);
            if event.is_deployment() {
                let outcome = state::apply_reporting(&mut self.state, event);
                receipt.identity_sync_incomplete |= outcome == IdentityApply::Incomplete;
                self.spill_index
                    .note_event(event, self.state.instances.len());
            }
        }
        receipt
    }

    /// Like [`install_deployment`](Self::install_deployment) but applies each
    /// `ProcessDeployed` **only when it is newer** than the definition already
    /// registered for its process id (absent, or a strictly lower version).
    ///
    /// Used by segmented multi-partition recovery to replay a partition-agnostic
    /// deployment (a durable replicated copy, keyed to the deployment partition)
    /// into a partition that may already hold that definition from its own
    /// snapshot at an equal or newer version. Because compaction and per-partition
    /// snapshots advance on independent watermarks, an *older* surviving durable
    /// copy could otherwise regress the definition; the version guard makes the
    /// replay idempotent and monotonic. Key generation is advanced exactly as in
    /// [`install_deployment`](Self::install_deployment).
    pub fn install_deployment_if_newer(&mut self, events: &[Event]) {
        for event in events {
            event.advance_allocator(self.partition_id, &mut self.next_local);
            if event.is_deployment() {
                // Always apply every deployment event: each applier retains every
                // version in its `*_versions` map and internally guards the
                // latest-by-id index with a `>=` check, so an out-of-order/older
                // durable copy never regresses the latest pointer. The previous
                // skip-older guard would drop historical versions that a
                // version-pinned binding, a running instance, or an
                // EvaluateDecision by an older key must still resolve.
                state::apply(&mut self.state, event);
                self.spill_index
                    .note_event(event, self.state.instances.len());
            }
        }
    }

    /// Registers one deployment bundle under a single shared deployment key
    /// (see [`crate::Command::DeployBundle`]). Processes are preflighted (and may be
    /// rejected) before anything is emitted, so the bundle stays atomic; the
    /// other kinds cannot fail.
    pub(super) fn deploy_bundle(
        &mut self,
        log: &mut Vec<Event>,
        mut bundle: crate::command::DeploymentBundle,
    ) -> Result<(), EngineError> {
        for process in &mut bundle.processes {
            process.normalize_legacy_agent_tasks();
        }
        // Zeebe: an all-duplicate deployment is a no-op; otherwise every
        // resource is re-versioned under the new deployment key so the bundle
        // stays mutually resolvable for `bindingType: deployment`.
        //
        // …with one membership refinement (#1193 review): content equality does
        // not imply SHARED deployment membership. A duplicate process may be
        // reused only while the bundle's submitted `deployment` bindings still
        // resolve against the deployment the reuse pins — otherwise the bundle
        // is re-versioned together. Deploying a process and its form separately
        // and then resubmitting them unchanged together must not leave the
        // process pinned to a deployment without the form (an incident on every
        // instance).
        //
        // `force` is computed DIRECTLY from the two checks — never by mutating
        // the submitted XML and recursing (#1193 review): rewriting
        // `bindingType="deployment"` to `latest` to break byte-equality both
        // fails to terminate (single-quoted / whitespace-separated attributes,
        // or a programmatic definition with empty `xml`, never rewrite, so the
        // recursion never progresses and exhausts the host stack) and, when it
        // does rewrite, persists XML whose binding semantics differ from what
        // executes. Forcing re-versioning of the verbatim bundle avoids both.
        let all_duplicates = self.bundle_is_all_duplicates(&bundle);
        let force =
            !all_duplicates || !self.bundle_membership_satisfies_submitted_bindings(&bundle);
        let crate::command::DeploymentBundle {
            processes,
            decisions,
            forms,
            resources,
        } = bundle;
        let deployment_key = self.deploy(log, processes, force)?;
        self.deploy_decisions(log, decisions, deployment_key, force);
        self.deploy_forms(log, forms, deployment_key, force);
        self.deploy_generic_resources(log, resources, deployment_key, force);
        Ok(())
    }

    /// Whether every resource in `bundle` is identical to its latest deployed
    /// version (the per-kind duplicate rules below, in one place).
    pub(super) fn bundle_is_all_duplicates(
        &self,
        bundle: &crate::command::DeploymentBundle,
    ) -> bool {
        bundle
            .processes
            .iter()
            .all(|p| self.is_duplicate_process(p))
            && bundle.decisions.iter().all(|d| self.is_duplicate_drg(d))
            && bundle.forms.iter().all(|f| self.is_duplicate_form(f))
            && bundle
                .resources
                .iter()
                .all(|r| self.is_duplicate_resource(r))
    }

    /// Whether reusing every duplicate resource's existing version (the
    /// all-duplicates no-op) keeps the bundle's submitted `deployment` bindings
    /// resolvable (#1193 review): for each `deployment`-bound form / linked
    /// resource a bundle process declares AND the bundle itself carries, the
    /// bound id must already be versioned under the deployment the process's
    /// reuse pins — at the SUBMITTED content, not merely by id. Merely being
    /// submitted in the same bundle is NOT sufficient — an unchanged submission
    /// is itself skipped, so it would not join the process's deployment. A
    /// bundle that fails this is re-versioned together instead of skipping, so
    /// the bindings become satisfiable.
    ///
    /// Only dependencies the bundle CARRIES constrain reuse (#1193 review): a
    /// binding whose form / linked resource is NOT in the submission cannot be
    /// repaired by re-versioning this bundle — the process-only resubmission
    /// contains nothing that would co-deploy the missing dependency, so forcing
    /// a new version would mint one on EVERY identical resubmission and reset
    /// timer starts without ever making the binding resolvable. Such a binding
    /// is left to its runtime resolution (a resolvable incident), and the
    /// unchanged redeployment stays the idempotent no-op Zeebe specifies.
    pub(super) fn bundle_membership_satisfies_submitted_bindings(
        &self,
        bundle: &crate::command::DeploymentBundle,
    ) -> bool {
        bundle.processes.iter().all(|process| {
            // Every `deployment`-bound form id and linked resource id the
            // process declares — across both the executable graph
            // (`process.elements`) and the ad-hoc tool catalog
            // (`process.adhoc[*].tools`, whose pruned user-task tools still
            // carry a form binding, #1193 review) — INTERSECTED with the ids
            // this bundle actually carries. A binding to a dependency outside
            // the bundle is unrepairable here, so it does not force reuse.
            let mut bound_form_ids: Vec<&str> = Vec::new();
            let mut bound_resource_ids: Vec<&str> = Vec::new();
            for element in process.elements.values() {
                Self::collect_deployment_bindings(
                    &element.kind,
                    &mut bound_form_ids,
                    &mut bound_resource_ids,
                );
            }
            for adhoc in &process.adhoc {
                for tool in &adhoc.tools {
                    if let crate::model::AdHocToolKind::UserTask(props) = &tool.kind {
                        // As above, an external form reference makes the binding
                        // moot — it resolves no deployed version (#1193 review).
                        if props.form_binding_type == crate::model::BindingType::Deployment
                            && props.external_form_reference.is_none()
                        {
                            if let Some(form_id) = props.form_id.as_deref() {
                                bound_form_ids.push(form_id);
                            }
                        }
                    }
                }
            }
            bound_form_ids.retain(|id| bundle.forms.iter().any(|f| f.id == *id));
            bound_resource_ids.retain(|id| bundle.resources.iter().any(|r| r.resource_id == *id));

            let deployment_key = self
                .state
                .processes
                .get(&process.id)
                .map(|existing| existing.deployment_key)
                .unwrap_or(0);
            if deployment_key == 0 {
                // The process predates deployment tracking (a legacy-snapshot
                // restore) or is new. A NEW process is not a reusable duplicate,
                // so this gate is moot for it; but a legacy-restored process IS
                // a duplicate (the definition compares equal) whose deployment
                // membership is UNKNOWN — and key 0 never resolves a
                // `deployment` binding. Treat unknown membership as unsatisfied
                // whenever the bundle carries a repairable deployment binding,
                // so the bundle is re-versioned together under a real key (#1193
                // review). With no bundle-carried deployment binding there is
                // nothing this redeployment can repair, so reuse stays a no-op.
                return bound_form_ids.is_empty() && bound_resource_ids.is_empty();
            }

            // Each bundle-carried bound id must be versioned under the pinned
            // deployment at the SUBMITTED content — otherwise reuse would bind
            // the STALE co-deployed version (e.g. P+F(v1) deployed together, F
            // updated to v2 separately, then P+F(v2) resubmitted: an id-only
            // check finds v1 and binds it, not the submitted v2, #1193 review).
            bound_form_ids.iter().all(|form_id| {
                self.form_versioned_under(
                    form_id,
                    deployment_key,
                    bundle.forms.iter().find(|f| f.id == *form_id),
                )
            }) && bound_resource_ids.iter().all(|resource_id| {
                self.resource_versioned_under(
                    resource_id,
                    deployment_key,
                    bundle
                        .resources
                        .iter()
                        .find(|r| r.resource_id == *resource_id),
                )
            })
        })
    }

    /// Collects the `deployment`-bound form ids and linked resource ids one
    /// executable-graph element declares (#1193 review).
    pub(super) fn collect_deployment_bindings<'a>(
        kind: &'a ElementKind,
        bound_form_ids: &mut Vec<&'a str>,
        bound_resource_ids: &mut Vec<&'a str>,
    ) {
        match kind {
            // An external form reference wins over `form_id` at runtime and
            // resolves no deployed version (the binding is moot, #1193 review),
            // so only a task WITHOUT one constrains bundle membership.
            ElementKind::UserTask(props)
                if props.form_binding_type == crate::model::BindingType::Deployment
                    && props.external_form_reference.is_none() =>
            {
                if let Some(form_id) = props.form_id.as_deref() {
                    bound_form_ids.push(form_id);
                }
            }
            ElementKind::ServiceTask {
                linked_resources, ..
            } => {
                for link in linked_resources {
                    if link.binding_type == crate::model::BindingType::Deployment {
                        bound_resource_ids.push(link.resource_id.as_str());
                    }
                }
            }
            _ => {}
        }
    }

    /// Whether a deployed version of `form_id` is pinned to `deployment_key` —
    /// at the submitted schema/tag when `submitted` carries it (#1193 review).
    pub(super) fn form_versioned_under(
        &self,
        form_id: &str,
        deployment_key: Key,
        submitted: Option<&crate::command::FormResource>,
    ) -> bool {
        self.state.form_versions.values().any(|f| {
            f.form_id == form_id
                && f.deployment_key == deployment_key
                && submitted.is_none_or(|s| f.schema == s.schema && f.version_tag == s.version_tag)
        })
    }

    /// Whether a deployed version of `resource_id` is pinned to `deployment_key`
    /// — at the submitted name/content/tag when `submitted` carries it (#1193
    /// review).
    pub(super) fn resource_versioned_under(
        &self,
        resource_id: &str,
        deployment_key: Key,
        submitted: Option<&crate::command::GenericResource>,
    ) -> bool {
        self.state.resource_versions.values().any(|r| {
            r.resource_id == resource_id
                && r.deployment_key == deployment_key
                && submitted.is_none_or(|s| {
                    r.resource_name == s.resource_name
                        && r.content == s.content
                        && r.version_tag == s.version_tag
                })
        })
    }

    pub(super) fn is_duplicate_process(&self, process: &ProcessDefinition) -> bool {
        self.state
            .processes
            .get(&process.id)
            .is_some_and(|existing| {
                definitions_equal_modulo_legacy_flow_ids(&existing.definition, process)
            })
    }

    pub(super) fn is_duplicate_drg(&self, drg: &crate::dmn::DecisionRequirementsGraph) -> bool {
        self.state
            .decision_requirements
            .get(&drg.id)
            .is_some_and(|existing| existing.drg == *drg)
    }

    /// The `version_tag` must match too (#1193 review): a schema-identical
    /// redeploy that carries a NEW tag is not a duplicate.
    pub(super) fn is_duplicate_form(&self, form: &crate::command::FormResource) -> bool {
        self.state.forms.get(&form.id).is_some_and(|existing| {
            existing.schema == form.schema && existing.version_tag == form.version_tag
        })
    }

    /// Zeebe's name+checksum duplicate rule, plus the `version_tag` (#1193).
    pub(super) fn is_duplicate_resource(&self, resource: &crate::command::GenericResource) -> bool {
        self.state
            .resources
            .get(&resource.resource_id)
            .is_some_and(|existing| {
                existing.resource_name == resource.resource_name
                    && existing.content == resource.content
                    && existing.version_tag == resource.version_tag
            })
    }

    /// Validates and registers a batch of process definitions as one deployment.
    ///
    /// All processes are validated first, so the deployment is atomic: if any is
    /// invalid, none are emitted. Each *new or changed* process is assigned a
    /// unique process-definition key and a per-id version (latest known + 1).
    ///
    /// Deployment is idempotent (within a non-forced bundle — see
    /// [`Self::deploy_bundle`]): a process that is byte-for-byte identical to the
    /// current latest version of the same id (`existing.definition == process`,
    /// which includes the verbatim BPMN [`ProcessDefinition::xml`]) reuses that
    /// version's identity and emits **nothing** — no new key, no version bump, no
    /// journaled event. This mirrors Zeebe, where redeploying an unchanged
    /// resource does not create a new version, and keeps repeated idempotent
    /// deploys (e.g. on every app startup) from growing the journal. Keys are
    /// minted only for emitted events so replay (which derives the key counter
    /// from the max key seen in the log) stays in lock-step with the live engine.
    ///
    /// Preflights and registers `processes`, then mints the deployment key
    /// (emitting [`Event::DeploymentCreated`]) and returns it. A duplicate of
    /// the latest version is skipped unless `force` (see [`Self::deploy_bundle`]).
    pub(super) fn deploy(
        &mut self,
        log: &mut Vec<Event>,
        mut processes: Vec<ProcessDefinition>,
        force: bool,
    ) -> Result<Key, EngineError> {
        for process in &mut processes {
            process.normalize_legacy_agent_tasks();
        }
        for process in &processes {
            if !process.elements.contains_key(&process.start_event) {
                return Err(EngineError::NoStartEvent {
                    process_id: process.id.clone(),
                });
            }
        }

        // #2906 rolling-upgrade boundary: a script-task ad-hoc tool is a
        // definition shape a pre-#2906 member cannot decode, so it deploys
        // only under an entry marked `adhoc-script-tools-v1` (every member
        // supports it). Rejected atomically, before anything is emitted.
        if !self.adhoc_script_tools {
            if let Some(process) = processes.iter().find(|p| p.has_adhoc_script_tools()) {
                return Err(EngineError::InvalidProcessModel {
                    process_id: process.id.clone(),
                    reason: "script-task ad-hoc tools need every cluster member to support \
                             `adhoc-script-tools-v1`; finish the rolling upgrade, then \
                             redeploy"
                        .to_string(),
                });
            }
        }

        // Structural preflight: a definition handed straight to
        // `DeployProcess`/`DeployResources` bypasses `ProcessBuilder::build`
        // and the BPMN parser, so re-run the shared event-sub-process
        // validation here before anything is emitted (atomic for a batch).
        for process in &processes {
            process
                .validate_event_subprocesses()
                .and_then(|()| process.validate_compensation_references())
                .map_err(|e| EngineError::InvalidProcessModel {
                    process_id: process.id.clone(),
                    reason: e.to_string(),
                })?;
        }

        // Preflight EVERY process's typed start expressions before anything
        // is emitted or any key is minted: a later process with an invalid
        // start expression must reject the whole batch, never leave the
        // earlier processes installed (#1398).
        let mut preflight = Vec::with_capacity(processes.len());
        for process in &processes {
            // Resolved for every process (even an idempotent redeploy, whose
            // skip is decided below against the live state): resolution is a
            // pure evaluation against an empty context.
            // Zeebe permits a process to declare several *typed*
            // (message/timer) start events alongside an optional none start,
            // and EVERY one of them arms its own trigger at deploy — a message
            // start opens a subscription, a timer start arms a process-level
            // timer — each firing an independent instance at its own start
            // element (issue #855). `process.start_event` designates only the
            // single CreateInstance entry point; it does NOT limit which starts
            // are wired. So scan all process-level (`parent.is_none()`) typed
            // starts, deterministically ordered by element id so key minting
            // and replay stay in lock-step.
            let mut typed_starts: Vec<&crate::model::Element> = process
                .elements
                .values()
                .filter(|e| e.parent.is_none())
                .filter(|e| {
                    matches!(
                        e.kind,
                        ElementKind::MessageStartEvent { .. } | ElementKind::TimerStartEvent { .. }
                    )
                })
                .collect();
            typed_starts.sort_by(|a, b| a.id.cmp(&b.id));
            // Per Zeebe, a start-event message name / timer expression is
            // evaluated at deploy time against an empty context; a failure
            // rejects the deployment (Zeebe `ProcessTransformer` /
            // `TimerStartEventSubscription` validation, #1398) — never a
            // subscription named after the expression text or a static
            // fallback timer. Resolve all before anything is emitted.
            // Cluster variables DO resolve here: Zeebe's timer factory
            // evaluates with the deployment's tenant, whose evaluation
            // context layers the cluster-variable scopes (#1878).
            let empty = self.start_event_variables();
            let mut resolved_starts = Vec::with_capacity(typed_starts.len());
            for start in typed_starts {
                let (start_element_id, start_kind, start_timer_def, start_properties) = (
                    start.id.clone(),
                    start.kind.clone(),
                    start.timer.clone(),
                    &start.properties,
                );
                let resolved = match start_kind {
                    ElementKind::MessageStartEvent { message_name } => self
                        .resolve_event_name(&empty, &message_name)
                        .map(|message_name| ResolvedStart::Message {
                            message_name,
                            // The MCP tool markers declared on the start event
                            // via `zeebe:properties` (Camunda 8.10, #1499) ride
                            // the subscription so the read model / REST search
                            // can project them without re-parsing the XML.
                            tool_name: crate::model::tool_name_of(start_properties),
                            tool_properties: crate::model::tool_properties_of(start_properties),
                        }),
                    ElementKind::TimerStartEvent {
                        interval_millis,
                        repeating,
                    } => self
                        .resolve_timer(&empty, start_timer_def.as_ref(), self.now, interval_millis)
                        .map(|t| ResolvedStart::Timer {
                            due_at: t.due_at,
                            interval_millis: t.interval_millis,
                            repeating,
                            repetitions: if repeating { t.repetitions } else { None },
                        }),
                    _ => continue,
                };
                match resolved {
                    Ok(r) => resolved_starts.push((start_element_id, r)),
                    Err(failure) => {
                        return Err(EngineError::StartEventExpressionInvalid {
                            process_id: process.id.clone(),
                            element_id: start_element_id,
                            reason: failure.message,
                        })
                    }
                }
            }
            // Two message starts whose names differ textually (`go` vs
            // `="go"`) can still resolve to the same name. The raw-name
            // duplicate rule cannot see that, so reject resolved collisions
            // here: otherwise the engine and the read model would each keep a
            // different start for the one subscription (#1499, Zeebe rejects
            // duplicate message start names).
            let mut seen_message_names: BTreeSet<&str> = BTreeSet::new();
            for (start_element_id, r) in &resolved_starts {
                if let ResolvedStart::Message { message_name, .. } = r {
                    if !seen_message_names.insert(message_name.as_str()) {
                        return Err(EngineError::StartEventExpressionInvalid {
                            process_id: process.id.clone(),
                            element_id: start_element_id.clone(),
                            reason: format!(
                                "multiple message start events resolve to the same message name '{message_name}'"
                            ),
                        });
                    }
                }
            }
            preflight.push(resolved_starts);
        }

        // Emit DeploymentCreated FIRST, unconditionally — this is the C8-spec
        // handle the client sees in the response envelope (LongKey pattern,
        // never empty) and mirrors Zeebe's DeploymentIntent.CREATED. The
        // shared deployment_key is minted here and stamped onto every
        // ProcessDeployed that follows in the same call (issue #47).
        let deployment_key = self.mint_key();
        // An all-duplicate deployment returns the existing definitions and
        // emits no `ProcessDeployed`: name the first reused one (#3080).
        // Only under an entry marked `deployment-reused-definition-v1`: an
        // unmarked one journals the previous release's record on every
        // replica, so a mixed-version group never diverges.
        let reused_process_definition_key = if !self.deployment_reused_definition
            || force
            || !processes.iter().all(|p| self.is_duplicate_process(p))
        {
            0
        } else {
            processes
                .first()
                .and_then(|p| self.state.processes.get(&p.id))
                .map_or(0, |existing| existing.key)
        };
        self.emit(
            log,
            Event::DeploymentCreated {
                deployment_key,
                reused_process_definition_key,
            },
        );

        for (process, resolved_starts) in processes.into_iter().zip(preflight) {
            if !force && self.is_duplicate_process(&process) {
                // Idempotent redeploy of the latest version: reuse its identity
                // and skip it entirely (no event, no new subscription/timer).
                continue;
            }
            let version = self.next_version(&process.id);
            let process_definition_key = self.mint_key();
            let process_id = process.id.clone();
            self.emit(
                log,
                Event::ProcessDeployed {
                    deployment_key,
                    process_definition_key,
                    version,
                    process,
                },
            );
            for (start_element_id, resolved) in resolved_starts {
                match resolved {
                    ResolvedStart::Message {
                        message_name,
                        tool_name,
                        tool_properties,
                    } => {
                        self.emit(
                            log,
                            Event::MessageStartSubscriptionCreated {
                                process_definition_key,
                                process_id: process_id.clone(),
                                message_name,
                                start_element_id,
                                tool_name,
                                tool_properties,
                            },
                        );
                    }
                    ResolvedStart::Timer {
                        due_at,
                        interval_millis,
                        repeating,
                        repetitions,
                    } => {
                        let timer_key = self.mint_key();
                        self.emit(
                            log,
                            Event::ProcessStartTimerArmed {
                                timer_key,
                                process_definition_key,
                                process_id: process_id.clone(),
                                start_element_id,
                                due_at,
                                interval_millis,
                                repeating,
                                repetitions,
                            },
                        );
                    }
                }
            }
        }
        Ok(deployment_key)
    }

    /// The version that the next deployment of `process_id` will receive.
    pub(super) fn next_version(&self, process_id: &str) -> i32 {
        next_version_above(
            self.state.processes.get(process_id).map(|p| p.version),
            self.state
                .deleted_resource_archive
                .processes
                .values()
                .filter(|p| p.definition.id == process_id)
                .map(|p| p.version),
        )
    }

    /// Registers decision requirements graphs under `deployment_key` (minted by
    /// [`Engine::deploy_bundle`]): one
    /// [`Event::DecisionRequirementsDeployed`] per DRG, and one
    /// [`Event::DecisionDeployed`] per decision it contains (indexed by id).
    /// An identical latest DRG is skipped unless `force`.
    pub(super) fn deploy_decisions(
        &mut self,
        log: &mut Vec<Event>,
        graphs: Vec<crate::dmn::DecisionRequirementsGraph>,
        deployment_key: Key,
        force: bool,
    ) {
        for drg in graphs {
            if !force && self.is_duplicate_drg(&drg) {
                // Idempotent redeploy of the identical latest DRG: skip.
                continue;
            }
            let version = next_version_above(
                self.state
                    .decision_requirements
                    .get(&drg.id)
                    .map(|d| d.version),
                self.state
                    .deleted_resource_archive
                    .drgs
                    .values()
                    .filter(|d| d.drg.id == drg.id)
                    .map(|d| d.version),
            );
            let decision_requirements_key = self.mint_key();

            // Emit the DRG registration first so the DecisionDeployed applier can
            // resolve the graph it belongs to.
            let decisions = drg.decisions.clone();
            self.emit(
                log,
                Event::DecisionRequirementsDeployed {
                    deployment_key,
                    decision_requirements_key,
                    version,
                    drg,
                },
            );

            for decision in &decisions {
                let decision_version = next_version_above(
                    self.state.decisions.get(&decision.id).map(|d| d.version),
                    self.state
                        .deleted_resource_archive
                        .decisions
                        .values()
                        .filter(|d| d.decision_id == decision.id)
                        .map(|d| d.version),
                );
                let decision_key = self.mint_key();
                self.emit(
                    log,
                    Event::DecisionDeployed {
                        deployment_key,
                        decision_requirements_key,
                        decision_key,
                        decision_id: decision.id.clone(),
                        decision_name: decision.name.clone(),
                        version: decision_version,
                    },
                );
            }
        }
    }

    /// Registers forms under `deployment_key`: one [`Event::FormDeployed`] per
    /// form (versioned per form id). An identical latest form is skipped unless
    /// `force`. The engine does not
    /// execute forms; it stores them so `GetFormByKey` can serve the schema.
    pub(super) fn deploy_forms(
        &mut self,
        log: &mut Vec<Event>,
        forms: Vec<crate::command::FormResource>,
        deployment_key: Key,
        force: bool,
    ) {
        for form in forms {
            if !force && self.is_duplicate_form(&form) {
                // Idempotent redeploy of the identical latest form: skip.
                continue;
            }
            let version = next_version_above(
                self.state.forms.get(&form.id).map(|f| f.version),
                self.state
                    .deleted_resource_archive
                    .forms
                    .values()
                    .filter(|f| f.form_id == form.id)
                    .map(|f| f.version),
            );
            let form_key = self.mint_key();
            self.emit(
                log,
                Event::FormDeployed {
                    deployment_key,
                    form_key,
                    version,
                    form_id: form.id,
                    resource_name: form.resource_name,
                    schema: form.schema,
                    version_tag: form.version_tag,
                },
            );
        }
    }

    /// Registers generic resources under `deployment_key`: one
    /// [`Event::GenericResourceDeployed`] per resource (versioned per
    /// `resource_id`). An identical latest resource is skipped unless `force`. The engine does not execute generic resources; it stores them
    /// so `GetResourceByKey` / `searchResources` can serve the content.
    pub(super) fn deploy_generic_resources(
        &mut self,
        log: &mut Vec<Event>,
        resources: Vec<crate::command::GenericResource>,
        deployment_key: Key,
        force: bool,
    ) {
        for resource in resources {
            if !force && self.is_duplicate_resource(&resource) {
                // Idempotent redeploy of the identical latest resource: skip.
                continue;
            }
            let version = next_version_above(
                self.state
                    .resources
                    .get(&resource.resource_id)
                    .map(|r| r.version),
                self.state
                    .deleted_resource_archive
                    .resources
                    .values()
                    .filter(|r| r.resource_id == resource.resource_id)
                    .map(|r| r.version),
            );
            let resource_key = self.mint_key();
            self.emit(
                log,
                Event::GenericResourceDeployed {
                    deployment_key,
                    resource_key,
                    version,
                    resource_id: resource.resource_id,
                    resource_name: resource.resource_name,
                    content: resource.content,
                    version_tag: resource.version_tag,
                },
            );
        }
    }

    /// Records one decision evaluation as an [`Event::DecisionEvaluated`]: the
    /// one place every evaluation — a businessRuleTask's (successful or failed)
    /// and the standalone EvaluateDecision command's — becomes an event, so they
    /// cannot drift (issue #1292; Zeebe `DecisionBehavior.createDecisionEvaluationEvent`).
    /// Mints the evaluation's own key from the partition key generator and
    /// stamps every evaluated decision with the exact definition (key, version)
    /// evaluated, resolved within `deployed`'s DRG version. `instance_key` /
    /// `element_instance_key` are `0` and `element_id` empty for a standalone
    /// evaluation.
    pub(super) fn decision_evaluated_event(
        &mut self,
        deployed: &state::DeployedDecision,
        result: crate::dmn::DecisionEvaluationResult,
        instance_key: Key,
        element_instance_key: Key,
        element_id: ElementId,
    ) -> Event {
        let decision_evaluation_key = self.mint_key();
        let mut evaluated_decisions = result.evaluated_decisions;
        for evaluated in &mut evaluated_decisions {
            if let Some(definition) = self
                .state
                .decision_in_drg(deployed.decision_requirements_key, &evaluated.decision_id)
            {
                evaluated.decision_key = definition.key;
                evaluated.decision_version = definition.version;
            }
        }
        Event::DecisionEvaluated {
            instance_key,
            element_instance_key,
            element_id,
            decision_key: deployed.key,
            decision_id: deployed.decision_id.clone(),
            decision_output: result.decision_output,
            evaluated_decisions,
            evaluated_at: self.now,
            decision_evaluation_key,
            failure: result.failure,
            decision_requirements_key: deployed.decision_requirements_key,
            decision_requirements_id: deployed.drg.id.clone(),
        }
    }
}

/// A process start event's deploy-time-resolved trigger.
pub(super) enum ResolvedStart {
    Message {
        message_name: String,
        /// The start event's `io.camunda.tool:name` zeebe:property (#1499).
        tool_name: Option<String>,
        /// The start event's `io.camunda.tool:*` zeebe:properties subset.
        tool_properties: std::collections::BTreeMap<String, String>,
    },
    Timer {
        due_at: u64,
        interval_millis: u64,
        repeating: bool,
        /// A bounded `Rn/…` cycle's fire count (#1596).
        repetitions: Option<u32>,
    },
}

/// The version the next deployment of an id receives (#1954): one above the
/// highest version it EVER held — the live latest and every deleted version
/// in the deletion archive (the high-water mark) — so a deleted version number
/// is never reused and a version-pinned request never resolves different
/// content under the same `(id, version)`. Saturates instead of overflowing.
fn next_version_above(latest: Option<i32>, deleted: impl Iterator<Item = i32>) -> i32 {
    let high = deleted.fold(latest.unwrap_or(0), i32::max);
    high.saturating_add(1)
}

/// Definition equality for the idempotent-redeploy check, tolerating a
/// missing sequence-flow id on EITHER side: an existing definition persisted
/// before ids were recorded (#3241, `None` is the serde default for a legacy
/// journal/snapshot), or a submission the replication leader stripped while
/// a member was older or unreachable (#4128) over a definition deployed with
/// ids. Where either flow has no id, the ids are ignored. Every other field,
/// and two ids that are both present, must still match, so a genuine model
/// change is never masked.
pub(super) fn definitions_equal_modulo_legacy_flow_ids(
    existing: &crate::model::ProcessDefinition,
    submitted: &crate::model::ProcessDefinition,
) -> bool {
    if existing == submitted {
        return true;
    }
    let mut normalized = submitted.clone();
    for (id, el) in normalized.elements.iter_mut() {
        let Some(old) = existing.elements.get(id) else {
            return false;
        };
        for (i, flow) in el.outgoing.iter_mut().enumerate() {
            if old.outgoing.get(i).is_none_or(|f| f.id.is_none()) || flow.id.is_none() {
                flow.id = old.outgoing.get(i).and_then(|f| f.id.clone());
            }
        }
    }
    for (i, def) in normalized.adhoc.iter_mut().enumerate() {
        let Some(old) = existing.adhoc.get(i) else {
            return false;
        };
        for (j, flow) in def.inner_flows.iter_mut().enumerate() {
            if old.inner_flows.get(j).is_none_or(|f| f.id.is_none()) || flow.id.is_none() {
                flow.id = old.inner_flows.get(j).and_then(|f| f.id.clone());
            }
        }
    }
    *existing == normalized
}
