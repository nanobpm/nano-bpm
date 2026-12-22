//! What a caller may READ (#2704): the resource ids a search or get must
//! restrict its rows to, as Camunda's `ResourceAccessChecks` /
//! `AuthorizationCheck` hands the search client an authorized-ids filter
//! instead of checking each row afterwards.
//!
//! A read is not a command, so nothing here rejects: the collector answers
//! the set of ids the caller holds the permission on (or every id), and the
//! search layer applies it inside the query, so totals and paging count only
//! visible rows. The skip logic is the command check's
//! ([`super::authz::check`]): with the replicated policy off, for a request
//! without claims (no security gate) and for an anonymous caller, everything
//! is visible. A caller whose claims name no principal sees nothing.

use std::collections::BTreeSet;

use super::authz::{
    check, resolve_caller, AuthorizationPolicy, CommandCaller, RequiredAuthorization,
    ResolvedCaller, PROP_ASSIGNEE, PROP_CANDIDATE_GROUPS, PROP_CANDIDATE_USERS,
};
use super::{AuthorizationResourceType, IdentityState, OwnerType, PermissionType, ResourceMatcher};
use crate::caller::CallerClaims;

/// The ids of one resource type a caller may read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadScope {
    /// Every id: a wildcard grant, or no check applies.
    All,
    /// Only these ids (empty: nothing is visible).
    Only(BTreeSet<String>),
}

impl ReadScope {
    /// Nothing is visible.
    pub fn none() -> ReadScope {
        ReadScope::Only(BTreeSet::new())
    }

    /// Whether a row of resource id `id` is visible.
    pub fn admits(&self, id: &str) -> bool {
        match self {
            ReadScope::All => true,
            ReadScope::Only(ids) => ids.contains(id),
        }
    }

    pub fn is_all(&self) -> bool {
        matches!(self, ReadScope::All)
    }
}

/// How the caller is gated: everything is visible, nothing is, or it holds
/// exactly the grants of a resolved principal.
enum Gated {
    All,
    Nothing,
    Principal(ResolvedCaller),
}

fn gated(
    state: &IdentityState,
    policy: &AuthorizationPolicy,
    caller: Option<&CallerClaims>,
) -> Gated {
    if !policy.authorizations_enabled {
        return Gated::All;
    }
    let Some(claims) = caller else {
        return Gated::All;
    };
    if claims.authorized_anonymous_user {
        return Gated::All;
    }
    match resolve_caller(state, claims) {
        Some(r) => Gated::Principal(r),
        None => Gated::Nothing,
    }
}

/// The specific ids of `rt` the caller holds `permission` on (wildcards are
/// decided by the command check before this runs).
fn granted_ids(
    state: &IdentityState,
    resolved: &ResolvedCaller,
    rt: AuthorizationResourceType,
    permission: PermissionType,
) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for a in state.authorizations.values() {
        if a.resource_type != rt
            || !a.permissions.contains(&permission)
            || !resolved.owns(a.owner_type, &a.owner_id)
        {
            continue;
        }
        if let ResourceMatcher::Id(id) = &a.resource {
            out.insert(id.clone());
        }
    }
    out
}

/// The `rt` ids `caller` may read with `permission`.
pub fn read_scope(
    state: &IdentityState,
    policy: &AuthorizationPolicy,
    caller: Option<&CallerClaims>,
    rt: AuthorizationResourceType,
    permission: PermissionType,
) -> ReadScope {
    match gated(state, policy, caller) {
        Gated::All => ReadScope::All,
        Gated::Nothing => ReadScope::none(),
        Gated::Principal(resolved) => {
            let wildcard = RequiredAuthorization::any(rt, permission);
            // The wildcard decision is the command check itself, so the two
            // cannot drift.
            if check(
                state,
                policy,
                CommandCaller::Client(caller),
                &wildcard,
                None,
            )
            .is_ok()
            {
                ReadScope::All
            } else {
                ReadScope::Only(granted_ids(state, &resolved, rt, permission))
            }
        }
    }
}

/// What user tasks a caller may read (Camunda 8.9): `PROCESS_DEFINITION`
/// `READ_USER_TASK` on the task's process, or `USER_TASK` `READ` on the
/// task key or on a property that holds the caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserTaskReadScope {
    /// Process ids with `PROCESS_DEFINITION` `READ_USER_TASK`.
    pub by_process: ReadScope,
    /// Task keys with `USER_TASK` `READ`.
    pub by_key: ReadScope,
    /// The user id an `assignee` property grant matches.
    pub assignee: Option<String>,
    /// The user id a `candidateUsers` property grant matches.
    pub candidate_user: Option<String>,
    /// The groups a `candidateGroups` property grant matches.
    pub candidate_groups: BTreeSet<String>,
}

impl UserTaskReadScope {
    /// Everything is visible.
    pub fn all() -> UserTaskReadScope {
        UserTaskReadScope {
            by_process: ReadScope::All,
            by_key: ReadScope::All,
            assignee: None,
            candidate_user: None,
            candidate_groups: BTreeSet::new(),
        }
    }

    pub fn is_all(&self) -> bool {
        self.by_process.is_all() || self.by_key.is_all()
    }

    /// Whether a task is visible.
    pub fn admits(
        &self,
        user_task_key: u64,
        process_id: &str,
        assignee: Option<&str>,
        candidate_users: &[String],
        candidate_groups: &[String],
    ) -> bool {
        self.by_process.admits(process_id)
            || self.by_key.admits(&user_task_key.to_string())
            || self
                .assignee
                .as_deref()
                .is_some_and(|me| assignee == Some(me))
            || self
                .candidate_user
                .as_ref()
                .is_some_and(|me| candidate_users.contains(me))
            || candidate_groups
                .iter()
                .any(|g| self.candidate_groups.contains(g))
    }
}

/// The user tasks `caller` may read.
pub fn user_task_read_scope(
    state: &IdentityState,
    policy: &AuthorizationPolicy,
    caller: Option<&CallerClaims>,
) -> UserTaskReadScope {
    let by_process = read_scope(
        state,
        policy,
        caller,
        AuthorizationResourceType::ProcessDefinition,
        PermissionType::ReadUserTask,
    );
    let by_key = read_scope(
        state,
        policy,
        caller,
        AuthorizationResourceType::UserTask,
        PermissionType::Read,
    );
    let mut out = UserTaskReadScope {
        by_process,
        by_key,
        assignee: None,
        candidate_user: None,
        candidate_groups: BTreeSet::new(),
    };
    if out.is_all() {
        return out;
    }
    let Gated::Principal(resolved) = gated(state, policy, caller) else {
        return out;
    };
    let is_user = resolved.owner_type == Some(OwnerType::User);
    for a in state.authorizations.values() {
        if a.resource_type != AuthorizationResourceType::UserTask
            || !a.permissions.contains(&PermissionType::Read)
            || !resolved.owns(a.owner_type, &a.owner_id)
        {
            continue;
        }
        let ResourceMatcher::Property(p) = &a.resource else {
            continue;
        };
        match p.as_str() {
            PROP_ASSIGNEE if is_user => out.assignee = Some(resolved.id.clone()),
            PROP_CANDIDATE_USERS if is_user => out.candidate_user = Some(resolved.id.clone()),
            PROP_CANDIDATE_GROUPS => out.candidate_groups.clone_from(&resolved.groups),
            _ => {}
        }
    }
    out
}

#[cfg(test)]
#[path = "read_scope_tests.rs"]
mod tests;
