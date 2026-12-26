//! Camunda's resource-type × permission table
//! (`security/security-protocol/.../AuthorizationResourceType.java`) and the
//! default roles' grants (`PlatformDefaultEntities.java`).
//!
//! This is the single source of the table in Nano: every validation (and,
//! later, every check) reads [`AuthorizationResourceType::supported`].

/// A permission (Camunda `PermissionType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
pub enum PermissionType {
    Access,
    Create,
    CreateBatchOperationCancelProcessInstance,
    CreateBatchOperationDeleteProcessInstance,
    CreateBatchOperationMigrateProcessInstance,
    CreateBatchOperationModifyProcessInstance,
    CreateBatchOperationResolveIncident,
    CreateBatchOperationDeleteDecisionInstance,
    CreateBatchOperationDeleteDecisionDefinition,
    CreateBatchOperationDeleteProcessDefinition,
    CreateBatchOperationSuspendProcessInstance,
    CreateBatchOperationUpdateJob,
    CreateProcessInstance,
    CreateDecisionInstance,
    Read,
    ReadProcessInstance,
    ReadUserTask,
    ReadDecisionInstance,
    ReadProcessDefinition,
    ReadDecisionDefinition,
    ReadUsageMetric,
    ReadJobMetric,
    Update,
    UpdateProcessInstance,
    UpdateUserTask,
    Claim,
    Complete,
    ClaimUserTask,
    CompleteUserTask,
    CancelProcessInstance,
    ModifyProcessInstance,
    Delete,
    DeleteProcess,
    DeleteDrd,
    DeleteForm,
    DeleteResource,
    DeleteProcessInstance,
    DeleteDecisionInstance,
    Evaluate,
    SuspendProcessDefinition,
    SuspendProcessInstance,
    Restore,
    Pause,
    CreateTaskListener,
    ReadTaskListener,
    UpdateTaskListener,
    DeleteTaskListener,
    Answer,
    Reveal,
}

impl PermissionType {
    /// Every permission, in declaration order.
    pub const ALL: [PermissionType; 49] = {
        use PermissionType as P;
        [
            P::Access,
            P::Create,
            P::CreateBatchOperationCancelProcessInstance,
            P::CreateBatchOperationDeleteProcessInstance,
            P::CreateBatchOperationMigrateProcessInstance,
            P::CreateBatchOperationModifyProcessInstance,
            P::CreateBatchOperationResolveIncident,
            P::CreateBatchOperationDeleteDecisionInstance,
            P::CreateBatchOperationDeleteDecisionDefinition,
            P::CreateBatchOperationDeleteProcessDefinition,
            P::CreateBatchOperationSuspendProcessInstance,
            P::CreateBatchOperationUpdateJob,
            P::CreateProcessInstance,
            P::CreateDecisionInstance,
            P::Read,
            P::ReadProcessInstance,
            P::ReadUserTask,
            P::ReadDecisionInstance,
            P::ReadProcessDefinition,
            P::ReadDecisionDefinition,
            P::ReadUsageMetric,
            P::ReadJobMetric,
            P::Update,
            P::UpdateProcessInstance,
            P::UpdateUserTask,
            P::Claim,
            P::Complete,
            P::ClaimUserTask,
            P::CompleteUserTask,
            P::CancelProcessInstance,
            P::ModifyProcessInstance,
            P::Delete,
            P::DeleteProcess,
            P::DeleteDrd,
            P::DeleteForm,
            P::DeleteResource,
            P::DeleteProcessInstance,
            P::DeleteDecisionInstance,
            P::Evaluate,
            P::SuspendProcessDefinition,
            P::SuspendProcessInstance,
            P::Restore,
            P::Pause,
            P::CreateTaskListener,
            P::ReadTaskListener,
            P::UpdateTaskListener,
            P::DeleteTaskListener,
            P::Answer,
            P::Reveal,
        ]
    };

    /// Camunda's wire spelling.
    pub fn as_str(self) -> &'static str {
        use PermissionType as P;
        match self {
            P::Access => "ACCESS",
            P::Create => "CREATE",
            P::CreateBatchOperationCancelProcessInstance => {
                "CREATE_BATCH_OPERATION_CANCEL_PROCESS_INSTANCE"
            }
            P::CreateBatchOperationDeleteProcessInstance => {
                "CREATE_BATCH_OPERATION_DELETE_PROCESS_INSTANCE"
            }
            P::CreateBatchOperationMigrateProcessInstance => {
                "CREATE_BATCH_OPERATION_MIGRATE_PROCESS_INSTANCE"
            }
            P::CreateBatchOperationModifyProcessInstance => {
                "CREATE_BATCH_OPERATION_MODIFY_PROCESS_INSTANCE"
            }
            P::CreateBatchOperationResolveIncident => "CREATE_BATCH_OPERATION_RESOLVE_INCIDENT",
            P::CreateBatchOperationDeleteDecisionInstance => {
                "CREATE_BATCH_OPERATION_DELETE_DECISION_INSTANCE"
            }
            P::CreateBatchOperationDeleteDecisionDefinition => {
                "CREATE_BATCH_OPERATION_DELETE_DECISION_DEFINITION"
            }
            P::CreateBatchOperationDeleteProcessDefinition => {
                "CREATE_BATCH_OPERATION_DELETE_PROCESS_DEFINITION"
            }
            P::CreateBatchOperationSuspendProcessInstance => {
                "CREATE_BATCH_OPERATION_SUSPEND_PROCESS_INSTANCE"
            }
            P::CreateBatchOperationUpdateJob => "CREATE_BATCH_OPERATION_UPDATE_JOB",
            P::CreateProcessInstance => "CREATE_PROCESS_INSTANCE",
            P::CreateDecisionInstance => "CREATE_DECISION_INSTANCE",
            P::Read => "READ",
            P::ReadProcessInstance => "READ_PROCESS_INSTANCE",
            P::ReadUserTask => "READ_USER_TASK",
            P::ReadDecisionInstance => "READ_DECISION_INSTANCE",
            P::ReadProcessDefinition => "READ_PROCESS_DEFINITION",
            P::ReadDecisionDefinition => "READ_DECISION_DEFINITION",
            P::ReadUsageMetric => "READ_USAGE_METRIC",
            P::ReadJobMetric => "READ_JOB_METRIC",
            P::Update => "UPDATE",
            P::UpdateProcessInstance => "UPDATE_PROCESS_INSTANCE",
            P::UpdateUserTask => "UPDATE_USER_TASK",
            P::Claim => "CLAIM",
            P::Complete => "COMPLETE",
            P::ClaimUserTask => "CLAIM_USER_TASK",
            P::CompleteUserTask => "COMPLETE_USER_TASK",
            P::CancelProcessInstance => "CANCEL_PROCESS_INSTANCE",
            P::ModifyProcessInstance => "MODIFY_PROCESS_INSTANCE",
            P::Delete => "DELETE",
            P::DeleteProcess => "DELETE_PROCESS",
            P::DeleteDrd => "DELETE_DRD",
            P::DeleteForm => "DELETE_FORM",
            P::DeleteResource => "DELETE_RESOURCE",
            P::DeleteProcessInstance => "DELETE_PROCESS_INSTANCE",
            P::DeleteDecisionInstance => "DELETE_DECISION_INSTANCE",
            P::Evaluate => "EVALUATE",
            P::SuspendProcessDefinition => "SUSPEND_PROCESS_DEFINITION",
            P::SuspendProcessInstance => "SUSPEND_PROCESS_INSTANCE",
            P::Restore => "RESTORE",
            P::Pause => "PAUSE",
            P::CreateTaskListener => "CREATE_TASK_LISTENER",
            P::ReadTaskListener => "READ_TASK_LISTENER",
            P::UpdateTaskListener => "UPDATE_TASK_LISTENER",
            P::DeleteTaskListener => "DELETE_TASK_LISTENER",
            P::Answer => "ANSWER",
            P::Reveal => "REVEAL",
        }
    }

    /// Parses Camunda's wire spelling.
    pub fn parse(s: &str) -> Option<PermissionType> {
        PermissionType::ALL.into_iter().find(|p| p.as_str() == s)
    }

    /// Whether this permission only reads: Camunda's per-permission
    /// `isReadPermission` flag (`PermissionType(true)`), which builds the
    /// `readonly-admin` role. Exhaustive, so a new permission must decide.
    pub fn is_read(self) -> bool {
        use PermissionType as P;
        match self {
            P::Access
            | P::Read
            | P::ReadDecisionDefinition
            | P::ReadDecisionInstance
            | P::ReadJobMetric
            | P::ReadProcessDefinition
            | P::ReadProcessInstance
            | P::ReadUsageMetric
            | P::ReadUserTask
            | P::ReadTaskListener => true,
            P::Create
            | P::CreateBatchOperationCancelProcessInstance
            | P::CreateBatchOperationDeleteProcessInstance
            | P::CreateBatchOperationMigrateProcessInstance
            | P::CreateBatchOperationModifyProcessInstance
            | P::CreateBatchOperationResolveIncident
            | P::CreateBatchOperationDeleteDecisionInstance
            | P::CreateBatchOperationDeleteDecisionDefinition
            | P::CreateBatchOperationDeleteProcessDefinition
            | P::CreateBatchOperationSuspendProcessInstance
            | P::CreateBatchOperationUpdateJob
            | P::CreateProcessInstance
            | P::CreateDecisionInstance
            | P::Update
            | P::UpdateProcessInstance
            | P::UpdateUserTask
            | P::Claim
            | P::Complete
            | P::ClaimUserTask
            | P::CompleteUserTask
            | P::CancelProcessInstance
            | P::ModifyProcessInstance
            | P::Delete
            | P::DeleteProcess
            | P::DeleteDrd
            | P::DeleteForm
            | P::DeleteResource
            | P::DeleteProcessInstance
            | P::DeleteDecisionInstance
            | P::Evaluate
            | P::SuspendProcessDefinition
            | P::SuspendProcessInstance
            | P::Restore
            | P::Pause
            | P::CreateTaskListener
            | P::UpdateTaskListener
            | P::DeleteTaskListener
            | P::Answer
            | P::Reveal => false,
        }
    }
}

/// A resource type (Camunda `AuthorizationResourceType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
pub enum AuthorizationResourceType {
    AuditLog,
    Authorization,
    Backup,
    Batch,
    ClusterVariable,
    Component,
    DecisionDefinition,
    DecisionRequirementsDefinition,
    Document,
    Exporter,
    Expression,
    GlobalListener,
    Group,
    MappingRule,
    Message,
    Probe,
    ProcessDefinition,
    Resource,
    Role,
    Secret,
    System,
    Tenant,
    User,
    UserTask,
}

impl AuthorizationResourceType {
    /// Every resource type, in declaration order.
    pub const ALL: [AuthorizationResourceType; 24] = {
        use AuthorizationResourceType as R;
        [
            R::AuditLog,
            R::Authorization,
            R::Backup,
            R::Batch,
            R::ClusterVariable,
            R::Component,
            R::DecisionDefinition,
            R::DecisionRequirementsDefinition,
            R::Document,
            R::Exporter,
            R::Expression,
            R::GlobalListener,
            R::Group,
            R::MappingRule,
            R::Message,
            R::Probe,
            R::ProcessDefinition,
            R::Resource,
            R::Role,
            R::Secret,
            R::System,
            R::Tenant,
            R::User,
            R::UserTask,
        ]
    };

    /// Camunda's wire spelling.
    pub fn as_str(self) -> &'static str {
        use AuthorizationResourceType as R;
        match self {
            R::AuditLog => "AUDIT_LOG",
            R::Authorization => "AUTHORIZATION",
            R::Backup => "BACKUP",
            R::Batch => "BATCH",
            R::ClusterVariable => "CLUSTER_VARIABLE",
            R::Component => "COMPONENT",
            R::DecisionDefinition => "DECISION_DEFINITION",
            R::DecisionRequirementsDefinition => "DECISION_REQUIREMENTS_DEFINITION",
            R::Document => "DOCUMENT",
            R::Exporter => "EXPORTER",
            R::Expression => "EXPRESSION",
            R::GlobalListener => "GLOBAL_LISTENER",
            R::Group => "GROUP",
            R::MappingRule => "MAPPING_RULE",
            R::Message => "MESSAGE",
            R::Probe => "PROBE",
            R::ProcessDefinition => "PROCESS_DEFINITION",
            R::Resource => "RESOURCE",
            R::Role => "ROLE",
            R::Secret => "SECRET",
            R::System => "SYSTEM",
            R::Tenant => "TENANT",
            R::User => "USER",
            R::UserTask => "USER_TASK",
        }
    }

    /// Parses Camunda's wire spelling.
    pub fn parse(s: &str) -> Option<AuthorizationResourceType> {
        AuthorizationResourceType::ALL
            .into_iter()
            .find(|r| r.as_str() == s)
    }

    /// The permissions Camunda supports on this resource type.
    pub fn supported(self) -> &'static [PermissionType] {
        use AuthorizationResourceType as R;
        use PermissionType as P;
        const CRUD: &[PermissionType] = &[P::Create, P::Read, P::Update, P::Delete];
        match self {
            R::AuditLog => &[P::Read],
            R::Authorization
            | R::ClusterVariable
            | R::Group
            | R::MappingRule
            | R::Role
            | R::Tenant
            | R::User => CRUD,
            R::Batch => &[
                P::Create,
                P::CreateBatchOperationCancelProcessInstance,
                P::CreateBatchOperationDeleteProcessInstance,
                P::CreateBatchOperationMigrateProcessInstance,
                P::CreateBatchOperationModifyProcessInstance,
                P::CreateBatchOperationResolveIncident,
                P::CreateBatchOperationDeleteDecisionInstance,
                P::CreateBatchOperationDeleteDecisionDefinition,
                P::CreateBatchOperationDeleteProcessDefinition,
                P::CreateBatchOperationSuspendProcessInstance,
                P::CreateBatchOperationUpdateJob,
                P::Read,
                P::Update,
            ],
            R::Backup => &[P::Create, P::Read, P::Delete, P::Restore],
            R::Component => &[P::Access],
            R::Exporter => &[P::Pause],
            R::GlobalListener => &[
                P::CreateTaskListener,
                P::ReadTaskListener,
                P::UpdateTaskListener,
                P::DeleteTaskListener,
            ],
            R::Probe => &[P::Create, P::Answer],
            R::Secret => &[P::Read, P::Reveal],
            R::DecisionDefinition => &[
                P::CreateDecisionInstance,
                P::ReadDecisionDefinition,
                P::ReadDecisionInstance,
                P::DeleteDecisionInstance,
            ],
            R::DecisionRequirementsDefinition => &[P::Read],
            R::Document => &[P::Create, P::Read, P::Delete],
            R::Expression => &[P::Evaluate],
            R::Message => &[P::Create, P::Read],
            R::ProcessDefinition => &[
                P::CreateProcessInstance,
                P::ReadProcessDefinition,
                P::ReadProcessInstance,
                P::ReadUserTask,
                P::UpdateProcessInstance,
                P::UpdateUserTask,
                P::ClaimUserTask,
                P::CompleteUserTask,
                P::CancelProcessInstance,
                P::ModifyProcessInstance,
                P::DeleteProcessInstance,
                P::SuspendProcessDefinition,
                P::SuspendProcessInstance,
            ],
            R::Resource => &[
                P::Create,
                P::Read,
                P::DeleteDrd,
                P::DeleteForm,
                P::DeleteProcess,
                P::DeleteResource,
            ],
            R::System => &[P::Read, P::ReadUsageMetric, P::ReadJobMetric, P::Update],
            R::UserTask => &[P::Read, P::Update, P::Claim, P::Complete],
        }
    }

    /// Whether `permission` is supported on this resource type.
    pub fn supports(self, permission: PermissionType) -> bool {
        self.supported().contains(&permission)
    }

    /// The supported read permissions.
    fn read_permissions(self) -> Vec<PermissionType> {
        self.supported()
            .iter()
            .copied()
            .filter(|p| p.is_read())
            .collect()
    }
}

/// One default-role grant: resource type, resource matcher, permissions.
pub(super) type DefaultGrant = (
    AuthorizationResourceType,
    super::ResourceMatcher,
    Vec<PermissionType>,
);

/// One default role: id, display name, and its grants.
pub(super) type DefaultRole = (&'static str, &'static str, Vec<DefaultGrant>);

/// A grant on every resource of the type (`*`).
fn any(r: AuthorizationResourceType, perms: Vec<PermissionType>) -> DefaultGrant {
    (r, super::ResourceMatcher::Any, perms)
}

/// Camunda's default roles, mirroring upstream `PlatformDefaultEntities`
/// (camunda/camunda@2dd529bc, the implementation the 8.9 engine seeds), in a
/// fixed order.
pub(super) fn default_roles() -> Vec<DefaultRole> {
    use AuthorizationResourceType as R;
    use PermissionType as P;
    let admin = AuthorizationResourceType::ALL
        .into_iter()
        .map(|r| any(r, r.supported().to_vec()))
        .collect();
    let readonly = AuthorizationResourceType::ALL
        .into_iter()
        .map(|r| any(r, r.read_permissions()))
        .filter(|(_, _, p)| !p.is_empty())
        .collect();
    let task_worker = ["assignee", "candidateUsers", "candidateGroups"]
        .into_iter()
        .map(|prop| {
            (
                R::UserTask,
                super::ResourceMatcher::Property(prop.to_string()),
                vec![P::Read, P::Claim, P::Complete],
            )
        })
        .collect();
    vec![
        (super::ADMIN_ROLE_ID, "Admin", admin),
        (super::READONLY_ADMIN_ROLE_ID, "Readonly Admin", readonly),
        (
            super::CONNECTORS_ROLE_ID,
            "Connectors",
            vec![
                any(
                    R::ProcessDefinition,
                    vec![
                        P::ReadProcessInstance,
                        P::ReadProcessDefinition,
                        P::CreateProcessInstance,
                        P::UpdateProcessInstance,
                    ],
                ),
                any(R::Message, vec![P::Create]),
                any(R::Document, vec![P::Create, P::Read, P::Delete]),
                any(R::ClusterVariable, vec![P::Read]),
                any(R::Expression, vec![P::Evaluate]),
                any(R::Resource, vec![P::Read]),
                any(R::Secret, vec![P::Reveal]),
                any(R::Probe, vec![P::Answer]),
            ],
        ),
        (
            super::APP_INTEGRATIONS_ROLE_ID,
            "App Integrations",
            vec![
                any(
                    R::ProcessDefinition,
                    vec![
                        P::ReadProcessDefinition,
                        P::CreateProcessInstance,
                        P::ReadProcessInstance,
                        P::UpdateProcessInstance,
                        P::ReadUserTask,
                        P::UpdateUserTask,
                    ],
                ),
                any(R::Document, vec![P::Create]),
            ],
        ),
        (
            super::RPA_ROLE_ID,
            "RPA",
            vec![
                any(R::Resource, vec![P::Read]),
                any(R::ProcessDefinition, vec![P::UpdateProcessInstance]),
            ],
        ),
        (super::TASK_WORKER_ROLE_ID, "Task Worker", task_worker),
    ]
}

#[cfg(test)]
mod registry_parity {
    use super::*;

    /// #2701 review: the table must equal `spec/resource-permissions.json`
    /// (Camunda's enum-derived registry) on every resource type Nano models,
    /// so a pair the API accepts can always be represented and seeded.
    #[test]
    fn supported_matches_spec_registry() {
        let spec = include_str!("../../../spec/resource-permissions.json");
        let json: serde_json::Value = serde_json::from_str(spec).unwrap();
        let map = json["resourcePermissions"].as_object().unwrap();
        for r in AuthorizationResourceType::ALL {
            let mut want: Vec<&str> = map[r.as_str()]
                .as_array()
                .unwrap_or_else(|| panic!("{} missing from spec", r.as_str()))
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            let mut got: Vec<&str> = r.supported().iter().map(|p| p.as_str()).collect();
            want.sort_unstable();
            got.sort_unstable();
            assert_eq!(got, want, "{}", r.as_str());
        }
    }

    /// The reverse direction: every resource type and permission the spec
    /// registry names is modelled here (no intentional exclusions), so no
    /// valid authorization payload fails to deserialize.
    #[test]
    fn spec_registry_is_fully_modelled() {
        let spec = include_str!("../../../spec/resource-permissions.json");
        let json: serde_json::Value = serde_json::from_str(spec).unwrap();
        let map = json["resourcePermissions"].as_object().unwrap();
        for (name, perms) in map {
            assert!(
                AuthorizationResourceType::parse(name).is_some(),
                "resource type {name} not modelled"
            );
            for p in perms.as_array().unwrap() {
                let p = p.as_str().unwrap();
                assert!(
                    PermissionType::parse(p).is_some(),
                    "permission {p} not modelled"
                );
            }
        }
        assert_eq!(map.len(), AuthorizationResourceType::ALL.len());
    }
}
