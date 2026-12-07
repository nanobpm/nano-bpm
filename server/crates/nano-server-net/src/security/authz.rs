//! Authorization vocabulary (epic #2533): what a principal may do to what.
//!
//! Authentication ([`super::AuthProvider`]) says *who* is calling; an
//! [`Authorizer`] says whether that principal may perform an [`Action`] on a
//! [`Resource`]. The server maps every REST route and Falcon frame onto this
//! vocabulary (`server/src/security_mapping.rs`). The default,
//! [`AllowAuthenticated`], keeps today's behaviour: any authenticated caller
//! may do anything.

use serde::Deserialize;

use super::Principal;

/// A permission, named as in Camunda 8 authorizations (`READ`,
/// `CREATE_PROCESS_INSTANCE`, ...).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Action {
    Read,
    Create,
    Update,
    Delete,
    CreateProcessInstance,
    UpdateProcessInstance,
    DeleteProcessInstance,
    CancelProcessInstance,
    /// Activate / complete / fail jobs (worker traffic).
    Work,
    /// Publish messages, broadcast signals, correlate.
    Correlate,
    /// Evaluate decisions / expressions.
    Evaluate,
    /// Intra-cluster peer traffic (replication, forwarding, control plane).
    ClusterPeer,
    /// Operator / administrative actions (clock, backups, configuration).
    Admin,
}

impl Action {
    pub const ALL: [Self; 13] = [
        Self::Read,
        Self::Create,
        Self::Update,
        Self::Delete,
        Self::CreateProcessInstance,
        Self::UpdateProcessInstance,
        Self::DeleteProcessInstance,
        Self::CancelProcessInstance,
        Self::Work,
        Self::Correlate,
        Self::Evaluate,
        Self::ClusterPeer,
        Self::Admin,
    ];
}

/// The kind of resource an action targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResourceType {
    ProcessDefinition,
    ProcessInstance,
    Job,
    UserTask,
    Decision,
    Message,
    Signal,
    Deployment,
    Resource,
    Incident,
    Variable,
    ElementInstance,
    Tenant,
    User,
    Group,
    Role,
    Authorization,
    Document,
    ClusterVariable,
    Agent,
    BatchOperation,
    AuditLog,
    /// The node / cluster itself (topology, health, clock, backups, metrics).
    System,
    /// The embedded console.
    Console,
}

impl ResourceType {
    pub const ALL: [Self; 24] = [
        Self::ProcessDefinition,
        Self::ProcessInstance,
        Self::Job,
        Self::UserTask,
        Self::Decision,
        Self::Message,
        Self::Signal,
        Self::Deployment,
        Self::Resource,
        Self::Incident,
        Self::Variable,
        Self::ElementInstance,
        Self::Tenant,
        Self::User,
        Self::Group,
        Self::Role,
        Self::Authorization,
        Self::Document,
        Self::ClusterVariable,
        Self::Agent,
        Self::BatchOperation,
        Self::AuditLog,
        Self::System,
        Self::Console,
    ];
}

/// The target of an action. `id` / `tenant` are `None` when not known at the
/// choke point (e.g. a search over all instances).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resource {
    pub kind: ResourceType,
    pub id: Option<String>,
    pub tenant: Option<String>,
}

impl Resource {
    /// A resource of `kind` with no specific id or tenant.
    pub fn of(kind: ResourceType) -> Self {
        Self {
            kind,
            id: None,
            tenant: None,
        }
    }
}

/// An authorization decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Allow,
    /// Refuse with `403`.
    Deny,
}

/// Decides whether a principal may perform an action on a resource.
pub trait Authorizer: Send + Sync {
    fn authorize(&self, principal: &Principal, action: &Action, resource: &Resource) -> Decision;
}

/// The default authorizer: every authenticated principal may do anything
/// (today's behaviour).
#[derive(Debug, Clone, Copy, Default)]
pub struct AllowAuthenticated;

impl Authorizer for AllowAuthenticated {
    fn authorize(&self, _: &Principal, _: &Action, _: &Resource) -> Decision {
        Decision::Allow
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::PrincipalKind;

    #[test]
    fn allow_authenticated_allows_everything() {
        let p = Principal::new("default", PrincipalKind::Client, "static-tokens");
        for a in Action::ALL {
            for k in ResourceType::ALL {
                assert_eq!(
                    AllowAuthenticated.authorize(&p, &a, &Resource::of(k)),
                    Decision::Allow
                );
            }
        }
    }
}
