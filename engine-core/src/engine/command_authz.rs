//! Per-command engine authorization (ADR 0071 slice E,
//! https://github.com/nanobpm/nano-bpm/issues/2828, closing
//! https://github.com/nanobpm/nano-bpm/issues/2703).
//!
//! The impure collector that maps each client [`Command`] to the check
//! Camunda's processor runs for it (`CslAuthorizationCheck`,
//! `UserTaskAuthorizationCheck`), resolving the targeted resource (the BPMN
//! process id, the user task, …) from engine state, and asks the identity
//! collector/kernel ([`crate::identity::authz`]) for the verdict.
//!
//! Enforcement follows the REPLICATED policy
//! ([`crate::identity::IdentityState::enforcement`], #2827): every replica
//! folds the same policy and identity state from its own log, so every
//! replica takes the same decision. With the policy off (Nano's zero-config
//! default) nothing is checked and behaviour is unchanged.
//!
//! Commands the engine or cluster generates (timers, job expiry, routed and
//! distributed copies, deployment installs, start dispatch, …) are never
//! checked. A command applied WITHOUT caller claims is engine-generated work
//! outside any request scope (the host attaches the request's claims to
//! every client command, #2700), so it is treated as internal too.

use super::*;
use crate::identity::authz::{
    self, AuthorizationRejection, CommandCaller, RequiredAuthorization, TaskProperties,
    UserTaskAlt, UserTaskTarget,
};
use crate::identity::{
    AuthorizationResourceType as R, IdentityCommand, MembershipTarget, PermissionType as P,
};

/// What a command requires.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CommandRequirement {
    /// Engine/cluster-generated, or a target the command itself rejects as
    /// unknown (Camunda looks the record up before checking): no check.
    None,
    /// One permission (Camunda `CslAuthorizationCheck`).
    Single(RequiredAuthorization),
    /// An identity command: one permission, rejected with Camunda's bare
    /// (identifier-less) reason (`AuthorizationRejectionMapper.toBareRejection`).
    Identity(RequiredAuthorization),
    /// A user-task command: Camunda's `UserTaskAuthorizationCheck`
    /// alternatives, ORed.
    UserTask {
        user_task_key: Key,
        alternatives: Vec<UserTaskAlt>,
    },
    /// Every listed permission, checked in order; the first refusal wins
    /// (a conditional evaluation needs `CREATE_PROCESS_INSTANCE` on each
    /// definition it would start).
    All(Vec<RequiredAuthorization>),
}

fn pd(permission: P, process_id: &str) -> CommandRequirement {
    CommandRequirement::Single(RequiredAuthorization::new(
        R::ProcessDefinition,
        permission,
        process_id,
    ))
}

fn identity(resource_type: R, permission: P, id: &str) -> CommandRequirement {
    CommandRequirement::Identity(RequiredAuthorization::new(resource_type, permission, id))
}

/// Camunda's user-task alternatives for a command (8.9
/// `UserTask*Processor`s): `self_target` is whether the caller is the
/// assignee being set (a claim) or removed (a self-unassign).
pub(crate) fn user_task_alternatives(command: &Command, self_target: bool) -> Vec<UserTaskAlt> {
    let update = [
        UserTaskAlt::ProcessDefinition(P::UpdateUserTask),
        UserTaskAlt::UserTask(P::Update, TaskProperties::All),
    ];
    match command {
        // `spec/user-tasks.yaml` documents the UPDATE grants as
        // completion alternatives too.
        Command::CompleteUserTask { .. } => {
            let mut alts = vec![
                UserTaskAlt::ProcessDefinition(P::CompleteUserTask),
                UserTaskAlt::UserTask(P::Complete, TaskProperties::All),
            ];
            alts.extend(update);
            alts
        }
        Command::AssignUserTask { .. } if self_target => {
            let mut alts = vec![
                UserTaskAlt::ProcessDefinition(P::ClaimUserTask),
                UserTaskAlt::UserTask(P::Claim, TaskProperties::All),
            ];
            alts.extend(update);
            alts
        }
        Command::UnassignUserTask { .. } if self_target => {
            let mut alts = update.to_vec();
            alts.push(UserTaskAlt::UserTask(
                P::Claim,
                TaskProperties::AssigneeOnly,
            ));
            alts
        }
        _ => update.to_vec(),
    }
}

impl Engine {
    /// The BPMN process id of the instance `command` targets, through the
    /// shared [`Engine::command_target_instance`] resolution (plus the
    /// instance-keyed commands).
    fn target_process_id(&self, command: &Command) -> Option<&str> {
        let instance_key = match command {
            Command::CancelInstance { instance_key, .. }
            | Command::SuspendInstance { instance_key }
            | Command::ResumeInstance { instance_key }
            | Command::MigrateInstance { instance_key, .. }
            | Command::ModifyInstance { instance_key, .. } => Some(*instance_key),
            Command::CompleteJob { job_key, .. }
            | Command::FailJob { job_key, .. }
            | Command::ThrowJobError { job_key, .. } => {
                self.state.jobs.get(job_key).map(|j| j.instance_key)
            }
            other => self.command_target_instance(other),
        }?;
        self.state
            .instances
            .get(&instance_key)
            .map(|i| i.process_id.as_str())
    }

    /// What a synchronous message correlation (#3454) requires on this
    /// partition, resolved from the subscriptions it matches here (the same
    /// match `apply_command` correlates; read from replicated state only, so
    /// every replica of this partition resolves the same set):
    ///
    /// - each open subscription matching the name and correlation key needs
    ///   `UPDATE_PROCESS_INSTANCE` on its instance's process. A subscription
    ///   whose instance lives on another partition (the canonical
    ///   message-partition copy) carries no process id, so it fails closed to
    ///   a wildcard grant;
    /// - with no matching subscription, each definition a message start
    ///   event would start needs `CREATE_PROCESS_INSTANCE`.
    ///
    /// Nothing matched: no grant (the endpoint answers 404, as Camunda's
    /// lookup precedes its check). Sorted and deduplicated.
    fn correlation_requirements(
        &self,
        message_name: &str,
        correlation_key: &str,
        message_key: Option<Key>,
    ) -> Vec<RequiredAuthorization> {
        let mut process_ids: Vec<&str> = Vec::new();
        let mut any_remote = false;
        let mut matched = false;
        for s in self.state.message_subscriptions.values() {
            if s.state != state::MessageSubscriptionState::Open
                || s.message_name != message_name
                || s.correlation_key != correlation_key
                || message_key.is_some_and(|k| {
                    super::start_message_guard::is_starting_message(s.start_message_key, k)
                })
            {
                continue;
            }
            matched = true;
            // A canonical copy whose instance lives on another partition
            // carries the subscribing process id (#3595); one recorded
            // without it fails closed to a wildcard grant.
            match (self.state.instances.get(&s.instance_key), &s.process_id) {
                (Some(i), _) => process_ids.push(i.process_id.as_str()),
                (None, Some(id)) => process_ids.push(id.as_str()),
                (None, None) => any_remote = true,
            }
        }
        let permission = if matched {
            P::UpdateProcessInstance
        } else {
            for s in self.state.message_start_subscriptions.values() {
                if s.message_name == message_name
                    && definition_suspension::creation_allowed(
                        self.state
                            .suspended_process_definitions
                            .contains(&s.process_definition_key),
                    )
                {
                    process_ids.push(s.process_id.as_str());
                }
            }
            P::CreateProcessInstance
        };
        process_ids.sort_unstable();
        process_ids.dedup();
        let mut required: Vec<RequiredAuthorization> = Vec::new();
        if any_remote {
            required.push(RequiredAuthorization::any(R::ProcessDefinition, permission));
        }
        for id in process_ids {
            required.push(RequiredAuthorization::new(
                R::ProcessDefinition,
                permission,
                id,
            ));
        }
        required
    }

    /// The authorization `command` requires (the collector's mapping).
    /// `caller_id` is the caller's username, for the user-task claim and
    /// self-unassign alternatives.
    pub(crate) fn command_requirement(
        &self,
        command: &Command,
        caller_id: Option<&str>,
    ) -> CommandRequirement {
        use CommandRequirement as Req;
        let by_process = |permission: P| match self.target_process_id(command) {
            Some(id) => pd(permission, id),
            None => Req::None,
        };
        match command {
            Command::DeployProcess(_)
            | Command::DeployResources(_)
            | Command::DeployDecisionRequirements(_)
            | Command::DeployForms(_)
            | Command::DeployGenericResources(_)
            | Command::DeployBundle(_) => {
                Req::Single(RequiredAuthorization::any(R::Resource, P::Create))
            }
            Command::DeleteResource {
                resource_key,
                distributed: None,
                ..
            } => match self.state.process_by_key(*resource_key).or_else(|| {
                // A retry after the definition was deleted (a lost cleanup
                // batch, `recover_history_cleanup_retry`) still targets the
                // same process, so it keeps requiring the same grant.
                self.state
                    .deleted_resource_archive
                    .processes
                    .get(resource_key)
            }) {
                Some(p) => Req::Single(RequiredAuthorization::new(
                    R::Resource,
                    P::DeleteProcess,
                    p.definition.id.as_str(),
                )),
                None => Req::Single(RequiredAuthorization::any(R::Resource, P::DeleteResource)),
            },
            // Creation by key selects the definition by key (precedence over
            // `process_id`, `command.rs`), so the key's process is what is
            // authorized; an unknown key, id or pinned version is rejected
            // by the command itself (404, Camunda resolves before checking).
            Command::CreateInstance {
                process_id,
                process_definition_key,
                version,
                ..
            } => {
                let resolved = match (
                    process_definition_key.filter(|k| *k != 0),
                    version.filter(|v| *v > 0),
                ) {
                    (Some(key), _) => self.state.process_by_key(key),
                    (None, Some(v)) => self.state.process_version(process_id, v),
                    (None, None) => self.state.processes.get(process_id),
                };
                match resolved {
                    Some(p) => pd(P::CreateProcessInstance, &p.definition.id),
                    None => Req::None,
                }
            }
            // A conditional evaluation creates an instance on every
            // definition whose root conditional start holds, so each one
            // needs `CREATE_PROCESS_INSTANCE` (spec/conditionals.yaml: 403 on
            // any unauthorized match), checked before anything is minted.
            // The keyed form is authorized on the keyed definition; an
            // unknown key is rejected by the command itself.
            Command::EvaluateConditionalStartEvents {
                variables,
                process_definition_key,
            } => match process_definition_key {
                Some(key) => match self.state.process_by_key(*key) {
                    Some(p) => pd(P::CreateProcessInstance, &p.definition.id),
                    None => Req::None,
                },
                None => {
                    // The exact starts planning will mint, from the one
                    // shared resolution (same order, same FEEL draws). A
                    // resolution error fails the command itself, before
                    // anything is minted, so it needs no grant here.
                    let mut ids: Vec<String> = Vec::new();
                    if let Ok(planned) = self.resolve_conditional_starts(variables, None) {
                        for (_, id, starts) in planned {
                            if !starts.is_empty() {
                                ids.push(id);
                            }
                        }
                    }
                    ids.sort_unstable();
                    ids.dedup();
                    Req::All(
                        ids.into_iter()
                            .map(|id| {
                                RequiredAuthorization::new(
                                    R::ProcessDefinition,
                                    P::CreateProcessInstance,
                                    id,
                                )
                            })
                            .collect(),
                    )
                }
            },
            Command::CancelInstance { .. } => by_process(P::CancelProcessInstance),
            Command::ModifyInstance { .. } => by_process(P::ModifyProcessInstance),
            Command::SuspendInstance { .. } | Command::ResumeInstance { .. } => {
                by_process(P::SuspendProcessInstance)
            }
            Command::MigrateInstance { .. }
            | Command::SetVariables { .. }
            | Command::ResolveIncident { .. }
            | Command::CompleteJob { .. }
            | Command::FailJob { .. }
            | Command::ThrowJobError { .. }
            | Command::UpdateJobRetries { .. }
            | Command::UpdateJobTimeout { .. }
            | Command::UpdateJob { .. } => by_process(P::UpdateProcessInstance),
            Command::SetProcessDefinitionSuspension {
                process_definition_key,
                ..
            } => match self.state.process_by_key(*process_definition_key) {
                Some(p) => pd(P::SuspendProcessDefinition, &p.definition.id),
                None => Req::None,
            },
            Command::EvaluateDecision { decision, .. } => {
                let id = match decision {
                    // An unknown id is rejected by the command itself (404).
                    crate::command::DecisionReference::Id(id) => {
                        self.state.decisions.get(id).map(|d| d.decision_id.as_str())
                    }
                    crate::command::DecisionReference::Key(k) => self
                        .state
                        .decision_by_key(*k)
                        .map(|d| d.decision_id.as_str()),
                };
                match id {
                    Some(id) => Req::Single(RequiredAuthorization::new(
                        R::DecisionDefinition,
                        P::CreateDecisionInstance,
                        id,
                    )),
                    None => Req::None,
                }
            }
            Command::CorrelateMessage {
                synchronous_correlation: false,
                ..
            } => Req::Single(RequiredAuthorization::any(R::Message, P::Create)),
            // A synchronous correlation (#3454, `spec/messages.yaml`) is
            // authorized against what it matches on THIS partition.
            Command::CorrelateMessage {
                message_name,
                correlation_key,
                message_key,
                synchronous_correlation: true,
                ..
            } => {
                Req::All(self.correlation_requirements(message_name, correlation_key, *message_key))
            }
            Command::CreateClusterVariable {
                name,
                distributed: false,
                ..
            } => Req::Single(RequiredAuthorization::new(
                R::ClusterVariable,
                P::Create,
                name,
            )),
            Command::UpdateClusterVariable { name, .. } => Req::Single(RequiredAuthorization::new(
                R::ClusterVariable,
                P::Update,
                name,
            )),
            Command::DeleteClusterVariable {
                name,
                distributed: false,
                ..
            } => Req::Single(RequiredAuthorization::new(
                R::ClusterVariable,
                P::Delete,
                name,
            )),
            // Global task listeners (#3277; Camunda `GlobalListener*Processor`):
            // the authoritative write needs the `GLOBAL_LISTENER` permission
            // on the listener id. Distributed fan-out copies are
            // cluster-generated and never checked.
            Command::CreateGlobalTaskListener {
                listener,
                distributed: false,
                ..
            } => Req::Single(RequiredAuthorization::new(
                R::GlobalListener,
                P::CreateTaskListener,
                &listener.id,
            )),
            Command::UpdateGlobalTaskListener { listener } => Req::Single(
                RequiredAuthorization::new(R::GlobalListener, P::UpdateTaskListener, &listener.id),
            ),
            Command::DeleteGlobalTaskListener {
                id,
                distributed: false,
                ..
            } => Req::Single(RequiredAuthorization::new(
                R::GlobalListener,
                P::DeleteTaskListener,
                id,
            )),
            Command::CompleteUserTask { user_task_key, .. }
            | Command::AssignUserTask { user_task_key, .. }
            | Command::UnassignUserTask { user_task_key }
            | Command::UpdateUserTask { user_task_key, .. } => {
                let Some(task) = self.state.user_tasks.get(user_task_key) else {
                    return Req::None;
                };
                let self_target = match command {
                    Command::AssignUserTask { assignee, .. } => {
                        caller_id.is_some_and(|c| c == assignee)
                    }
                    Command::UnassignUserTask { .. } => {
                        caller_id.is_some_and(|c| task.assignee.as_deref() == Some(c))
                    }
                    _ => false,
                };
                Req::UserTask {
                    user_task_key: *user_task_key,
                    alternatives: user_task_alternatives(command, self_target),
                }
            }
            // History deletion: instance residency is replica-local
            // (eviction differs per replica), so resolving the owning process
            // from `state.instances` would let the same committed command be
            // authorized on one replica and refused on another, diverging the
            // journals. Require a residency-independent wildcard grant.
            Command::DeleteProcessInstanceHistory { .. } => Req::Single(
                RequiredAuthorization::any(R::ProcessDefinition, P::DeleteProcessInstance),
            ),
            // Decision instances are not engine state, so the decision id is
            // unresolvable here: fail closed to a wildcard grant.
            Command::DeleteDecisionInstance { .. } => Req::Single(RequiredAuthorization::any(
                R::DecisionDefinition,
                P::DeleteDecisionInstance,
            )),
            Command::Identity { command, .. } => identity_requirement(command),
            // Exporting pause / soft pause / resume (#3276,
            // `spec/exporting.yaml`): `EXPORTER:PAUSE` on any exporter.
            Command::SetExportingPhase { .. } => {
                Req::Single(RequiredAuthorization::any(R::Exporter, P::Pause))
            }
            // Engine/cluster-generated commands, distributed copies, and
            // Nano-only surfaces with no Camunda permission (documented in
            // docs/camunda-compatibility.md).
            _ => Req::None,
        }
    }

    /// Read-only preflight of the per-command authorization check, for a
    /// host that must refuse an unauthorized caller BEFORE it commits any
    /// preparatory command on the caller's behalf (#2828 review: a resource
    /// deletion opens an attempt and fences every partition before the
    /// deciding `DeleteResource`). Changes nothing; the deciding command is
    /// still re-checked when applied, so this only fails fast.
    pub fn preflight_authorization(
        &self,
        command: &Command,
        caller: Option<&crate::CallerClaims>,
    ) -> Result<(), EngineError> {
        self.authorize_command(command, caller, self.now)
    }

    /// The exporting phase as `caller` may read it (#3276 review): reading
    /// the phase needs the same `EXPORTER:PAUSE` as changing it
    /// (`spec/exporting.yaml`), derived from the
    /// [`Command::SetExportingPhase`] requirement so the two cannot drift. A
    /// refused caller gets the `FORBIDDEN` rejection and no phase.
    pub fn authorized_exporting_phase(
        &self,
        caller: Option<&crate::CallerClaims>,
    ) -> Result<crate::ExportingPhase, EngineError> {
        let current = self.exporting_phase();
        self.preflight_authorization(
            &Command::SetExportingPhase {
                phase: current,
                revision: 0,
            },
            caller,
        )?;
        Ok(current)
    }

    /// Runs the per-command authorization check for a client command
    /// (#2828). `Ok(())` when the replicated policy is off, the command
    /// needs no check, or the caller holds the permission.
    pub(crate) fn authorize_command(
        &self,
        command: &Command,
        caller: Option<&crate::CallerClaims>,
        now: u64,
    ) -> Result<(), EngineError> {
        let policy = self.state.identity.enforcement;
        if policy.is_off() {
            return Ok(());
        }
        // No claims: engine-generated work outside a request scope.
        let Some(claims) = caller else {
            return Ok(());
        };
        let caller_id = claims.authorized_username.as_deref();
        let identity = &self.state.identity;
        let who = CommandCaller::Client(Some(claims));
        // Resolve the requirement under the SAME replicated FEEL environment
        // planning installs (#2828 review): a conditional start reading
        // `now()` must match here exactly as it will when planned, or it
        // would be left out of the check yet start an instance.
        let mut env = self.replicated_feel_env(command, now);
        let requirement =
            crate::feel::with_env(&mut env, || self.command_requirement(command, caller_id));
        let verdict = match requirement {
            CommandRequirement::None => Ok(()),
            CommandRequirement::Single(required) => {
                authz::check(identity, &policy, who, &required, None)
            }
            CommandRequirement::All(required) => required
                .iter()
                .try_for_each(|r| authz::check(identity, &policy, who, r, None)),
            CommandRequirement::Identity(required) => {
                authz::check(identity, &policy, who, &required, None).map_err(|e| {
                    if e == AuthorizationRejection::permission(&required) {
                        AuthorizationRejection::bare_permission(
                            required.resource_type,
                            required.permission,
                        )
                    } else {
                        e
                    }
                })
            }
            CommandRequirement::UserTask {
                user_task_key,
                alternatives,
            } => {
                let Some(task) = self.state.user_tasks.get(&user_task_key) else {
                    return Ok(());
                };
                let process_id = self
                    .state
                    .instances
                    .get(&task.instance_key)
                    .map_or("", |i| i.process_id.as_str());
                let target = UserTaskTarget {
                    user_task_key,
                    bpmn_process_id: process_id,
                    assignee: task.assignee.as_deref(),
                    candidate_users: &task.candidate_users,
                    candidate_groups: &task.candidate_groups,
                };
                authz::check_user_task(identity, &policy, who, &target, &alternatives)
            }
        };
        verdict.map_err(|r| EngineError::AuthorizationRejected {
            kind: r.kind,
            message: r.message,
        })
    }
}

/// Camunda's identity-processor permission for an identity command
/// (`*CreateProcessor`, `*UpdateProcessor`, `*DeleteProcessor`,
/// `*AddEntityProcessor`, …). The bootstrap and the enforcement policy are
/// cluster-generated (configuration), never checked.
fn identity_requirement(command: &IdentityCommand) -> CommandRequirement {
    use IdentityCommand as I;
    match command {
        I::CreateUser { username, .. } => identity(R::User, P::Create, username),
        I::UpdateUser { username, .. } => identity(R::User, P::Update, username),
        I::DeleteUser { username } => identity(R::User, P::Delete, username),
        I::CreateGroup { group_id, .. } => identity(R::Group, P::Create, group_id),
        I::UpdateGroup { group_id, .. } => identity(R::Group, P::Update, group_id),
        I::DeleteGroup { group_id } => identity(R::Group, P::Delete, group_id),
        I::CreateRole { role_id, .. } => identity(R::Role, P::Create, role_id),
        I::UpdateRole { role_id, .. } => identity(R::Role, P::Update, role_id),
        I::DeleteRole { role_id } => identity(R::Role, P::Delete, role_id),
        I::CreateTenant { tenant_id, .. } => identity(R::Tenant, P::Create, tenant_id),
        I::UpdateTenant { tenant_id, .. } => identity(R::Tenant, P::Update, tenant_id),
        I::DeleteTenant { tenant_id } => identity(R::Tenant, P::Delete, tenant_id),
        I::CreateMappingRule {
            mapping_rule_id, ..
        } => identity(R::MappingRule, P::Create, mapping_rule_id),
        I::UpdateMappingRule {
            mapping_rule_id, ..
        } => identity(R::MappingRule, P::Update, mapping_rule_id),
        I::DeleteMappingRule { mapping_rule_id } => {
            identity(R::MappingRule, P::Delete, mapping_rule_id)
        }
        I::CreateAuthorization(_) => {
            CommandRequirement::Identity(RequiredAuthorization::any(R::Authorization, P::Create))
        }
        I::UpdateAuthorization { .. } => {
            CommandRequirement::Identity(RequiredAuthorization::any(R::Authorization, P::Update))
        }
        I::DeleteAuthorization { .. } => {
            CommandRequirement::Identity(RequiredAuthorization::any(R::Authorization, P::Delete))
        }
        I::AddMember(m) | I::RemoveMember(m) => {
            let resource_type = match m.target {
                MembershipTarget::Group => R::Group,
                MembershipTarget::Role => R::Role,
                MembershipTarget::Tenant => R::Tenant,
            };
            identity(resource_type, P::Update, &m.target_id)
        }
        I::Initialize(_) | I::SetEnforcementPolicy(_) | I::SetEnforcementPolicyGuarded { .. } => {
            CommandRequirement::None
        }
    }
}

#[cfg(test)]
#[path = "command_authz_tests.rs"]
mod tests;
