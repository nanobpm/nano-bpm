//! The user-operations audit log (#2705, Camunda 8.9 `AuditLogResult`).
//!
//! An audit entry is projected from the records of ONE caller-attributed
//! command: the command's lead record, [`Event::CallerAttributed`], names the
//! command kind and the caller, and the `records` that follow it carry the
//! entity keys. A command Camunda does not audit (a job activation, a timer
//! tick, a message correlation) produces no entry. A rejected command journals
//! no record at all, so its `FAIL` entry is written from the command itself
//! ([`AuditFacts::of_command`]) by the gateway's rejection sink.
//!
//! This module is the pure part: which commands are audited and how
//! ([`audit_descriptor`]), who the actor is ([`actor_of`]), and which keys a
//! record or command contributes ([`AuditFacts`]). The SQL glue lives in
//! `store.rs` (table `audit_logs`).
//!
//! Coverage mirrors the operations Camunda's exporter audits
//! (`zeebe/exporters/camunda-exporter/.../handlers/auditlog/`) that exist in
//! Nano: process-instance creation, cancellation, modification, migration,
//! suspension, resumption and history deletion; variable updates; incident
//! resolution; user-task assignment, unassignment, update and completion;
//! decision evaluation and decision-instance deletion; resource deployment and
//! deletion; and operator job updates (retries, timeout). Nano has no identity
//! management commands (users, groups, roles, tenants, mapping rules,
//! authorizations), so no `ADMIN` entry is produced today.

use nanobpmn_engine_core::{CallerClaims, Command, DecisionReference, Event, Key};

/// The `operationType` of an audit entry (`AuditLogOperationTypeEnum`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditOperation {
    Assign,
    Cancel,
    Complete,
    Create,
    Delete,
    Evaluate,
    Migrate,
    Modify,
    Resolve,
    Resume,
    Suspend,
    Unassign,
    Update,
}

impl AuditOperation {
    /// The wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            AuditOperation::Assign => "ASSIGN",
            AuditOperation::Cancel => "CANCEL",
            AuditOperation::Complete => "COMPLETE",
            AuditOperation::Create => "CREATE",
            AuditOperation::Delete => "DELETE",
            AuditOperation::Evaluate => "EVALUATE",
            AuditOperation::Migrate => "MIGRATE",
            AuditOperation::Modify => "MODIFY",
            AuditOperation::Resolve => "RESOLVE",
            AuditOperation::Resume => "RESUME",
            AuditOperation::Suspend => "SUSPEND",
            AuditOperation::Unassign => "UNASSIGN",
            AuditOperation::Update => "UPDATE",
        }
    }
}

/// The `entityType` of an audit entry (`AuditLogEntityTypeEnum`), restricted
/// to the entities Nano audits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditEntity {
    Decision,
    Incident,
    Job,
    ProcessInstance,
    Resource,
    UserTask,
    Variable,
}

impl AuditEntity {
    /// The wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            AuditEntity::Decision => "DECISION",
            AuditEntity::Incident => "INCIDENT",
            AuditEntity::Job => "JOB",
            AuditEntity::ProcessInstance => "PROCESS_INSTANCE",
            AuditEntity::Resource => "RESOURCE",
            AuditEntity::UserTask => "USER_TASK",
            AuditEntity::Variable => "VARIABLE",
        }
    }
}

/// The `category` of an audit entry (`AuditLogCategoryEnum`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditCategory {
    Admin,
    DeployedResources,
    UserTasks,
}

impl AuditCategory {
    /// The wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            AuditCategory::Admin => "ADMIN",
            AuditCategory::DeployedResources => "DEPLOYED_RESOURCES",
            AuditCategory::UserTasks => "USER_TASKS",
        }
    }
}

/// How one audited command kind is recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuditDescriptor {
    pub operation: AuditOperation,
    pub entity: AuditEntity,
    pub category: AuditCategory,
}

/// The audit descriptor of a [`Command::kind`], or `None` for a command
/// Camunda does not audit. The single source of the audited-operation table:
/// the success projection and the rejection sink both read it.
pub fn audit_descriptor(command_kind: &str) -> Option<AuditDescriptor> {
    use AuditCategory as C;
    use AuditEntity as E;
    use AuditOperation as O;
    let (operation, entity, category) = match command_kind {
        "create_instance" => (O::Create, E::ProcessInstance, C::DeployedResources),
        "cancel_instance" => (O::Cancel, E::ProcessInstance, C::DeployedResources),
        "modify_instance" => (O::Modify, E::ProcessInstance, C::DeployedResources),
        "migrate_instance" => (O::Migrate, E::ProcessInstance, C::DeployedResources),
        "suspend_instance" => (O::Suspend, E::ProcessInstance, C::DeployedResources),
        "resume_instance" => (O::Resume, E::ProcessInstance, C::DeployedResources),
        "delete_process_instance_history" => (O::Delete, E::ProcessInstance, C::DeployedResources),
        "set_variables" => (O::Update, E::Variable, C::DeployedResources),
        "resolve_incident" => (O::Resolve, E::Incident, C::DeployedResources),
        "update_job_retries" | "update_job_timeout" | "update_job" => {
            (O::Update, E::Job, C::DeployedResources)
        }
        "assign_user_task" => (O::Assign, E::UserTask, C::UserTasks),
        "unassign_user_task" => (O::Unassign, E::UserTask, C::UserTasks),
        "update_user_task" => (O::Update, E::UserTask, C::UserTasks),
        "complete_user_task" => (O::Complete, E::UserTask, C::UserTasks),
        "evaluate_decision" => (O::Evaluate, E::Decision, C::DeployedResources),
        "delete_decision_instance" => (O::Delete, E::Decision, C::DeployedResources),
        "deploy_process"
        | "deploy_resources"
        | "deploy_decision_requirements"
        | "deploy_forms"
        | "deploy_generic_resources"
        | "deploy_bundle" => (O::Create, E::Resource, C::DeployedResources),
        "delete_resource" => (O::Delete, E::Resource, C::DeployedResources),
        _ => return None,
    };
    Some(AuditDescriptor {
        operation,
        entity,
        category,
    })
}

/// The `actorType` and `actorId` of a caller (Camunda's
/// `AuditLogActorType`): a username is a `USER`, a client id a `CLIENT`, the
/// anonymous flag `ANONYMOUS`, and a caller naming none of them `UNKNOWN`.
pub fn actor_of(caller: &CallerClaims) -> (&'static str, Option<String>) {
    if let Some(user) = &caller.authorized_username {
        ("USER", Some(user.clone()))
    } else if let Some(client) = &caller.authorized_client_id {
        ("CLIENT", Some(client.clone()))
    } else if caller.authorized_anonymous_user {
        ("ANONYMOUS", None)
    } else {
        ("UNKNOWN", None)
    }
}

/// The instance owning a refused command's target, resolved from engine
/// state when the command is refused (#2815), with that instance's process
/// definition `(key, BPMN process id)` at that moment, when known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditOwner {
    pub instance_key: Key,
    pub definition: Option<(Key, String)>,
}

impl AuditOwner {
    /// An owner whose definition is not known.
    pub fn instance(instance_key: Key) -> Self {
        Self {
            instance_key,
            definition: None,
        }
    }
}

/// The keys one record (or one rejected command) contributes to its audit
/// entry. Every field is optional; an entry is the first-wins merge of the
/// facts of its command's records, so the record that names a key first (the
/// command's primary record) decides it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AuditFacts {
    pub process_instance_key: Option<Key>,
    pub element_instance_key: Option<Key>,
    pub process_definition_key: Option<Key>,
    pub process_definition_id: Option<String>,
    pub job_key: Option<Key>,
    pub user_task_key: Option<Key>,
    pub incident_key: Option<Key>,
    pub decision_requirements_key: Option<Key>,
    pub decision_requirements_id: Option<String>,
    pub decision_definition_key: Option<Key>,
    pub decision_definition_id: Option<String>,
    pub decision_evaluation_key: Option<Key>,
    pub deployment_key: Option<Key>,
    pub resource_key: Option<Key>,
    pub entity_description: Option<String>,
}

/// A non-zero key (`0` is the engine's "none" sentinel).
fn nz(key: Key) -> Option<Key> {
    (key != 0).then_some(key)
}

/// The comma-joined names of a variable document (the entry's description).
fn variable_names<'a>(names: impl Iterator<Item = &'a String>) -> Option<String> {
    let joined = names.map(String::as_str).collect::<Vec<_>>().join(",");
    (!joined.is_empty()).then_some(joined)
}

impl AuditFacts {
    /// The keys `event`, a record of an audited command, names.
    pub fn of_event(event: &Event) -> Self {
        let mut f = AuditFacts {
            process_instance_key: event.instance_key().and_then(nz),
            ..AuditFacts::default()
        };
        match event {
            Event::ProcessInstanceCreated {
                process_id,
                process_definition_key,
                ..
            } => {
                f.process_definition_key = nz(*process_definition_key);
                f.process_definition_id = Some(process_id.clone());
            }
            Event::ProcessInstanceMigrated {
                target_process_id,
                target_process_definition_key,
                ..
            } => {
                f.process_definition_key = nz(*target_process_definition_key);
                f.process_definition_id = Some(target_process_id.clone());
            }
            Event::VariablesUpdated { variables, .. } => {
                f.entity_description = variable_names(variables.keys());
            }
            Event::ScopedVariablesUpdated {
                scope_key,
                variables,
                ..
            } => {
                f.element_instance_key = nz(*scope_key);
                f.entity_description = variable_names(variables.keys());
            }
            Event::IncidentResolved {
                incident_key,
                job_key,
                ..
            } => {
                f.incident_key = nz(*incident_key);
                f.job_key = job_key.and_then(nz);
            }
            Event::JobRetriesUpdated { job_key, .. }
            | Event::JobTimeoutUpdated { job_key, .. }
            | Event::JobPriorityUpdated { job_key, .. } => {
                f.job_key = nz(*job_key);
            }
            Event::UserTaskAssigned { user_task_key, .. }
            | Event::UserTaskUpdated { user_task_key, .. }
            | Event::UserTaskCompleted { user_task_key, .. }
            | Event::UserTaskTransitionDeferred { user_task_key, .. }
            | Event::UserTaskCorrectionsApplied { user_task_key, .. }
            | Event::UserTaskTransitionResolved { user_task_key, .. } => {
                f.user_task_key = nz(*user_task_key);
            }
            Event::DecisionEvaluated {
                element_instance_key,
                decision_key,
                decision_id,
                decision_evaluation_key,
                decision_requirements_key,
                decision_requirements_id,
                ..
            } => {
                f.element_instance_key = nz(*element_instance_key);
                f.decision_definition_key = nz(*decision_key);
                f.decision_definition_id = Some(decision_id.clone());
                f.decision_evaluation_key = nz(*decision_evaluation_key);
                f.decision_requirements_key = nz(*decision_requirements_key);
                f.decision_requirements_id = (!decision_requirements_id.is_empty())
                    .then(|| decision_requirements_id.clone());
            }
            Event::DecisionInstanceDeleted {
                decision_evaluation_key,
                ..
            } => {
                f.decision_evaluation_key = nz(*decision_evaluation_key);
            }
            Event::DeploymentCreated {
                deployment_key,
                reused_process_definition_key,
            } => {
                f.deployment_key = nz(*deployment_key);
                // An identical redeployment returns the existing definition
                // and journals no `ProcessDeployed` (#3080).
                f.process_definition_key = nz(*reused_process_definition_key);
            }
            Event::ProcessDeployed {
                deployment_key,
                process_definition_key,
                process,
                ..
            } => {
                // Camunda's `ProcessAuditLogTransformer` (8.9) names the
                // process definition as well as the resource, so the entry
                // answers the `processDefinitionKey`/`Id` filters (#2815).
                f.deployment_key = nz(*deployment_key);
                f.resource_key = nz(*process_definition_key);
                f.process_definition_key = nz(*process_definition_key);
                f.process_definition_id = (!process.id.is_empty()).then(|| process.id.clone());
            }
            Event::DecisionRequirementsDeployed {
                deployment_key,
                decision_requirements_key: resource_key,
                ..
            }
            | Event::FormDeployed {
                deployment_key,
                form_key: resource_key,
                ..
            }
            | Event::GenericResourceDeployed {
                deployment_key,
                resource_key,
                ..
            } => {
                f.deployment_key = nz(*deployment_key);
                f.resource_key = nz(*resource_key);
            }
            Event::DecisionDeployed {
                deployment_key,
                decision_key,
                ..
            } => {
                f.deployment_key = nz(*deployment_key);
                f.resource_key = nz(*decision_key);
            }
            Event::ResourceDeleted { resource_key, .. } => {
                f.resource_key = nz(*resource_key);
            }
            _ => {}
        }
        f
    }

    /// Whether `event`, a record of an audited command, makes the command's
    /// entry a `FAIL` although the command was accepted (#2815). Camunda 8.9
    /// audits a failed decision evaluation (`DecisionEvaluation:FAILED`, an
    /// event, not a rejection) as `EVALUATE` / `DECISION` / `FAIL`
    /// (`DecisionEvaluationAuditLogTransformer`); Nano journals it as a
    /// `DecisionEvaluated` carrying its `failure`. Only a *standalone*
    /// evaluation (`instance_key == 0`) fails its command: a business-rule
    /// task failing inside an instance (create/resolve) raises an incident
    /// while the command itself succeeds.
    pub fn fails_command(event: &Event) -> bool {
        matches!(
            event,
            Event::DecisionEvaluated {
                instance_key: 0,
                failure: Some(_),
                ..
            }
        )
    }

    /// The keys a rejected command names (it journals no record to read them
    /// from). Empty for a command that names none.
    pub fn of_command(command: &Command) -> Self {
        let mut f = AuditFacts::default();
        match command {
            Command::CreateInstance {
                process_id,
                process_definition_key,
                ..
            } => {
                f.process_definition_key = process_definition_key.and_then(nz);
                f.process_definition_id = (!process_id.is_empty()).then(|| process_id.clone());
            }
            Command::CancelInstance { instance_key, .. }
            | Command::ModifyInstance { instance_key, .. }
            | Command::SuspendInstance { instance_key }
            | Command::ResumeInstance { instance_key }
            | Command::DeleteProcessInstanceHistory { instance_key } => {
                f.process_instance_key = nz(*instance_key);
            }
            Command::MigrateInstance {
                instance_key,
                target_process_definition_key,
                ..
            } => {
                f.process_instance_key = nz(*instance_key);
                f.process_definition_key = nz(*target_process_definition_key);
            }
            Command::SetVariables {
                scope_key,
                variables,
                ..
            } => {
                f.element_instance_key = nz(*scope_key);
                f.entity_description = variable_names(variables.keys());
            }
            Command::ResolveIncident { incident_key } => f.incident_key = nz(*incident_key),
            Command::UpdateJobRetries { job_key, .. }
            | Command::UpdateJobTimeout { job_key, .. }
            | Command::UpdateJob { job_key, .. } => f.job_key = nz(*job_key),
            Command::AssignUserTask { user_task_key, .. }
            | Command::UnassignUserTask { user_task_key }
            | Command::UpdateUserTask { user_task_key, .. }
            | Command::CompleteUserTask { user_task_key, .. } => {
                f.user_task_key = nz(*user_task_key);
            }
            Command::EvaluateDecision { decision, .. } => match decision {
                DecisionReference::Id(id) => f.decision_definition_id = Some(id.clone()),
                DecisionReference::Key(key) => f.decision_definition_key = nz(*key),
            },
            Command::DeleteDecisionInstance {
                instance_key,
                decision_evaluation_key,
            } => {
                f.process_instance_key = nz(*instance_key);
                f.decision_evaluation_key = nz(*decision_evaluation_key);
            }
            Command::DeleteResource { resource_key, .. } => f.resource_key = nz(*resource_key),
            _ => {}
        }
        f
    }

    /// The entry's `entityKey` for `entity`, derived from the merged facts.
    pub fn entity_key(&self, entity: AuditEntity) -> Option<Key> {
        match entity {
            AuditEntity::ProcessInstance => self.process_instance_key,
            AuditEntity::Incident => self.incident_key,
            AuditEntity::UserTask => self.user_task_key,
            AuditEntity::Job => self.job_key,
            AuditEntity::Variable => self.element_instance_key.or(self.process_instance_key),
            AuditEntity::Decision => self
                .decision_evaluation_key
                .or(self.decision_definition_key),
            AuditEntity::Resource => self.resource_key.or(self.deployment_key),
        }
    }
}

/// The local key space of `FAIL` entries: a rejected command has no journal
/// position, so its entry is keyed above every position a shard can reach
/// (bit 50 of the 51 local key bits), counting up from there.
pub const AUDIT_FAIL_KEY_BASE: u64 = 1 << 50;

/// For how many of the latest audited commands one read-model shard keeps the
/// entry, counted separately for journaled and for rejected commands: only the
/// node that rejected a command has its entry, so these must not decide which
/// journaled entries stay (#4542). Entries of a process instance are also
/// deleted with the instance's history (retention and explicit deletion); this
/// cap bounds the rest (deployments, standalone decisions).
pub const AUDIT_LOG_MAX_ROWS: i64 = 100_000;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn every_audited_kind_is_a_real_command_kind() {
        // The descriptor table is keyed by `Command::kind` strings; a typo
        // would silently stop auditing. Pin it against real commands.
        let commands = [
            Command::CancelInstance {
                instance_key: 1,
                terminate_suspended: false,
            },
            Command::SuspendInstance { instance_key: 1 },
            Command::ResumeInstance { instance_key: 1 },
            Command::DeleteProcessInstanceHistory { instance_key: 1 },
            Command::ResolveIncident { incident_key: 1 },
            Command::UnassignUserTask { user_task_key: 1 },
            Command::CompleteUserTask {
                user_task_key: 1,
                variables: BTreeMap::new(),
            },
            Command::AssignUserTask {
                user_task_key: 1,
                assignee: "a".into(),
                allow_override: true,
            },
            Command::SetVariables {
                scope_key: 1,
                variables: BTreeMap::new(),
                local: false,
            },
            Command::DeleteDecisionInstance {
                instance_key: 0,
                decision_evaluation_key: 1,
            },
            Command::UpdateJobRetries {
                job_key: 1,
                lease_token: None,
                retries: 1,
            },
        ];
        for c in &commands {
            assert!(audit_descriptor(c.kind()).is_some(), "{}", c.kind());
        }
        assert!(audit_descriptor("activate_jobs").is_none());
        assert!(audit_descriptor("trigger_timers").is_none());
    }

    #[test]
    fn actor_type_follows_the_identity_claim() {
        assert_eq!(
            actor_of(&CallerClaims::user("basic:demo")),
            ("USER", Some("basic:demo".into()))
        );
        assert_eq!(
            actor_of(&CallerClaims::client("loopback")),
            ("CLIENT", Some("loopback".into()))
        );
        let anon = CallerClaims {
            authorized_anonymous_user: true,
            ..CallerClaims::default()
        };
        assert_eq!(actor_of(&anon), ("ANONYMOUS", None));
        assert_eq!(actor_of(&CallerClaims::default()), ("UNKNOWN", None));
    }

    #[test]
    fn entity_key_per_entity_type() {
        let f = AuditFacts {
            process_instance_key: Some(1),
            element_instance_key: Some(2),
            incident_key: Some(3),
            user_task_key: Some(4),
            job_key: Some(5),
            decision_evaluation_key: Some(6),
            deployment_key: Some(7),
            ..AuditFacts::default()
        };
        assert_eq!(f.entity_key(AuditEntity::ProcessInstance), Some(1));
        assert_eq!(f.entity_key(AuditEntity::Variable), Some(2));
        assert_eq!(f.entity_key(AuditEntity::Incident), Some(3));
        assert_eq!(f.entity_key(AuditEntity::UserTask), Some(4));
        assert_eq!(f.entity_key(AuditEntity::Job), Some(5));
        assert_eq!(f.entity_key(AuditEntity::Decision), Some(6));
        assert_eq!(f.entity_key(AuditEntity::Resource), Some(7));
    }
}
