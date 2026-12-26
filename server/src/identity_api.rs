//! The Camunda identity REST surface on the gateway server (#2702): users,
//! groups, roles, tenants, mapping rules, authorizations, memberships and
//! `GET /authentication/me`.
//!
//! The request → command and state → response logic is
//! [`nanobpmn_search::identity`], shared with the in-browser engine; this
//! module only reaches the engine. Writes go through
//! [`ServerImpl::apply_identity_command`] (engine commands on the deploy
//! partition, replicated to every partition); reads take the replicated
//! identity state of a local partition.
//!
//! Each `<operation>_impl` returns `Result<success payload, ProblemDetail>`;
//! the generated `stub_impls.rs` delegation wraps it with [`respond`], which
//! picks the operation's response variant from the spec-derived
//! [`FromOk`] / [`FromProblem`] impls.

use std::sync::Arc;

use nano_server_net::security::basic::hash_secret;
use nanobpm_gateway_rest::models;
use nanobpmn_engine_core::{
    Event, ProblemKind,
    identity::{EntityType, IdentityCommand, IdentityState, MembershipTarget},
};
use nanobpmn_search::identity::{IdentityProblem, commands, me, results, search};

use crate::{RestCaller, ServerImpl, rejection};

/// A response enum's success variant, built from its payload (generated).
pub trait FromOk: Sized {
    type Ok;
    fn from_ok(v: Self::Ok) -> Self;
}

/// A response enum's variant for a problem's status (generated): `Err(())`,
/// the server's 501, only when the operation declares neither that status
/// nor a 500.
pub trait FromProblem: Sized {
    fn from_problem(p: models::ProblemDetail) -> Result<Self, ()>;
}

/// The response of an identity operation.
pub fn respond<R: FromOk + FromProblem>(
    result: Result<R::Ok, models::ProblemDetail>,
) -> Result<R, ()> {
    match result {
        Ok(v) => Ok(R::from_ok(v)),
        Err(p) => R::from_problem(p),
    }
}

type Answer<T> = Result<T, models::ProblemDetail>;

fn problem_of(p: IdentityProblem) -> models::ProblemDetail {
    rejection(p.kind, p.detail)
}

/// The problem of a write the engine (or the cluster) refused: the engine's
/// own rejection class when it rejected the command (409 alone cannot tell
/// `ALREADY_EXISTS` from `INVALID_STATE`), else the class of a cluster-side
/// status.
fn write_problem((status, detail, kind): crate::Refusal) -> models::ProblemDetail {
    let kind = match (kind, status) {
        (Some(kind), _) => kind,
        (None, 400) => ProblemKind::InvalidArgument,
        (None, 404) => ProblemKind::NotFound,
        (None, 503) => ProblemKind::Unavailable,
        _ => return crate::problem("Identity write failed", 500, format!("({status}) {detail}")),
    };
    rejection(kind, detail)
}

/// At most this many argon2 hashes run at once on the blocking pool.
const PASSWORD_HASH_PERMITS: usize = 4;

static PASSWORD_HASHING: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(PASSWORD_HASH_PERMITS);

/// Hashes a password for storage off the async workers: argon2 is
/// deliberately expensive, so it runs on the blocking pool, bounded by a
/// semaphore, like the security gate's password checks.
async fn hash_password(password: &str) -> Answer<String> {
    let invalid = |detail: String| rejection(ProblemKind::InvalidArgument, detail);
    let permit = PASSWORD_HASHING
        .acquire()
        .await
        .map_err(|e| crate::problem("Password hashing failed", 500, e.to_string()))?;
    let password = password.to_string();
    // The permit moves into the blocking job: a cancelled request must not
    // free its slot while argon2 is still running.
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        hash_secret(&password).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| crate::problem("Password hashing failed", 500, e.to_string()))?
    .map_err(invalid)
}

/// A required JSON body the generated extractor admits as absent.
fn required<T>(body: &Option<T>) -> Answer<&T> {
    body.as_ref().ok_or_else(|| {
        rejection(
            ProblemKind::InvalidArgument,
            "No request body was provided".to_string(),
        )
    })
}

fn shared<T>(r: Result<T, IdentityProblem>) -> Answer<T> {
    r.map_err(problem_of)
}

impl ServerImpl {
    /// Applies an identity write and returns the committed events.
    async fn identity_write(&self, command: IdentityCommand) -> Answer<Arc<Vec<Event>>> {
        self.apply_identity_command(command)
            .await
            .map_err(write_problem)
    }

    /// Applies an identity write that answers `204 No Content`.
    async fn identity_write_unit(&self, command: IdentityCommand) -> Answer<()> {
        self.identity_write(command).await.map(|_| ())
    }

    /// Runs `f` over the replicated identity state inside the engine actor
    /// turn, cloning only its answer.
    pub(crate) async fn identity_read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&IdentityState) -> T + Send + 'static,
    ) -> T {
        self.state_read_handle()
            .await
            .with(move |j| f(&j.engine().state().identity))
            .await
    }

    /// The tenants assigned to a job subscriber, for an `ASSIGNED` tenant
    /// filter (#2620): `None` when tenant checks are not enforced for it (the
    /// policy is off, or there is no principal — mirroring `authz::check`),
    /// otherwise its resolved memberships (empty when the principal is
    /// unknown, so it is admitted to no tenant).
    pub(crate) async fn subscriber_assigned_tenants(
        &self,
        caller: Option<nanobpmn_engine_core::CallerClaims>,
    ) -> Option<Vec<String>> {
        self.identity_read(move |state| assigned_tenants_in(state, caller.as_ref()))
            .await
    }

    /// Batched [`Self::subscriber_assigned_tenants`]: one identity read for
    /// every caller, answers in input order (the dispatcher's per-pass
    /// `ASSIGNED` refresh, #2620).
    pub(crate) async fn subscribers_assigned_tenants(
        &self,
        callers: Vec<Option<nanobpmn_engine_core::CallerClaims>>,
    ) -> Vec<Option<Vec<String>>> {
        self.identity_read(move |state| {
            callers
                .iter()
                .map(|c| assigned_tenants_in(state, c.as_ref()))
                .collect()
        })
        .await
    }

    async fn membership(
        &self,
        add: bool,
        target: MembershipTarget,
        target_id: &str,
        entity: EntityType,
        entity_id: &str,
    ) -> Answer<()> {
        self.identity_write_unit(commands::membership(
            add, target, target_id, entity, entity_id,
        ))
        .await
    }
}

/// The single resolution rule behind both subscriber-tenant lookups.
fn assigned_tenants_in(
    state: &IdentityState,
    caller: Option<&nanobpmn_engine_core::CallerClaims>,
) -> Option<Vec<String>> {
    let claims = caller?;
    if !state.enforcement.multi_tenancy_checks_enabled || claims.authorized_anonymous_user {
        return None;
    }
    Some(
        nanobpmn_engine_core::identity::authz::resolve_caller(state, claims)
            .map(|r| r.tenants.into_iter().collect())
            .unwrap_or_default(),
    )
}

/// Generates the membership assign/unassign `_impl`s:
/// `name(add, target, target field, entity, entity field)`.
macro_rules! memberships {
    ($($name:ident: $params:ident ($add:literal, $target:ident . $tf:ident, $entity:ident . $ef:ident);)*) => {
        impl ServerImpl {$(
            pub(crate) async fn $name(&self, _claims: &RestCaller, p: &models::$params) -> Answer<()> {
                self.membership($add, MembershipTarget::$target, &p.$tf, EntityType::$entity, &p.$ef)
                    .await
            }
        )*}
    };
}

memberships! {
    assign_user_to_group_impl: AssignUserToGroupPathParams (true, Group.group_id, User.username);
    unassign_user_from_group_impl: UnassignUserFromGroupPathParams (false, Group.group_id, User.username);
    assign_client_to_group_impl: AssignClientToGroupPathParams (true, Group.group_id, Client.client_id);
    unassign_client_from_group_impl: UnassignClientFromGroupPathParams (false, Group.group_id, Client.client_id);
    assign_mapping_rule_to_group_impl: AssignMappingRuleToGroupPathParams (true, Group.group_id, MappingRule.mapping_rule_id);
    unassign_mapping_rule_from_group_impl: UnassignMappingRuleFromGroupPathParams (false, Group.group_id, MappingRule.mapping_rule_id);
    assign_role_to_user_impl: AssignRoleToUserPathParams (true, Role.role_id, User.username);
    unassign_role_from_user_impl: UnassignRoleFromUserPathParams (false, Role.role_id, User.username);
    assign_role_to_client_impl: AssignRoleToClientPathParams (true, Role.role_id, Client.client_id);
    unassign_role_from_client_impl: UnassignRoleFromClientPathParams (false, Role.role_id, Client.client_id);
    assign_role_to_group_impl: AssignRoleToGroupPathParams (true, Role.role_id, Group.group_id);
    unassign_role_from_group_impl: UnassignRoleFromGroupPathParams (false, Role.role_id, Group.group_id);
    assign_role_to_mapping_rule_impl: AssignRoleToMappingRulePathParams (true, Role.role_id, MappingRule.mapping_rule_id);
    unassign_role_from_mapping_rule_impl: UnassignRoleFromMappingRulePathParams (false, Role.role_id, MappingRule.mapping_rule_id);
    assign_user_to_tenant_impl: AssignUserToTenantPathParams (true, Tenant.tenant_id, User.username);
    unassign_user_from_tenant_impl: UnassignUserFromTenantPathParams (false, Tenant.tenant_id, User.username);
    assign_client_to_tenant_impl: AssignClientToTenantPathParams (true, Tenant.tenant_id, Client.client_id);
    unassign_client_from_tenant_impl: UnassignClientFromTenantPathParams (false, Tenant.tenant_id, Client.client_id);
    assign_group_to_tenant_impl: AssignGroupToTenantPathParams (true, Tenant.tenant_id, Group.group_id);
    unassign_group_from_tenant_impl: UnassignGroupFromTenantPathParams (false, Tenant.tenant_id, Group.group_id);
    assign_role_to_tenant_impl: AssignRoleToTenantPathParams (true, Tenant.tenant_id, Role.role_id);
    unassign_role_from_tenant_impl: UnassignRoleFromTenantPathParams (false, Tenant.tenant_id, Role.role_id);
    assign_mapping_rule_to_tenant_impl: AssignMappingRuleToTenantPathParams (true, Tenant.tenant_id, MappingRule.mapping_rule_id);
    unassign_mapping_rule_from_tenant_impl: UnassignMappingRuleFromTenantPathParams (false, Tenant.tenant_id, MappingRule.mapping_rule_id);
}

/// Generates the get `_impl`s: `name(params.field) => results::fn`.
macro_rules! gets {
    ($($name:ident: $params:ident . $field:ident => $get:ident -> $out:ident;)*) => {
        impl ServerImpl {$(
            pub(crate) async fn $name(&self, _claims: &RestCaller, p: &models::$params) -> Answer<models::$out> {
                let id = p.$field.clone();
                self.identity_read(move |s| results::$get(s, &id)).await.map_err(problem_of)
            }
        )*}
    };
}

gets! {
    get_user_impl: GetUserPathParams.username => get_user -> UserResult;
    get_group_impl: GetGroupPathParams.group_id => get_group -> GroupResult;
    get_role_impl: GetRolePathParams.role_id => get_role -> RoleResult;
    get_tenant_impl: GetTenantPathParams.tenant_id => get_tenant -> TenantResult;
    get_mapping_rule_impl: GetMappingRulePathParams.mapping_rule_id => get_mapping_rule -> MappingRuleResult;
    get_authorization_impl: GetAuthorizationPathParams.authorization_key => get_authorization -> AuthorizationResult;
}

/// Generates the top-level search `_impl`s: `name(query) => search::fn`.
macro_rules! searches {
    ($($name:ident: $query:ident => $search:ident -> $out:ident;)*) => {
        impl ServerImpl {$(
            pub(crate) async fn $name(&self, _claims: &RestCaller, q: &Option<models::$query>) -> Answer<models::$out> {
                let q = q.clone();
                shared(self.identity_read(move |s| search::$search(s, q.as_ref())).await)
            }
        )*}
    };
}

searches! {
    search_users_impl: UserSearchQueryRequest => search_users -> UserSearchResult;
    search_groups_impl: GroupSearchQueryRequest => search_groups -> GroupSearchQueryResult;
    search_roles_impl: RoleSearchQueryRequest => search_roles -> RoleSearchQueryResult;
    search_tenants_impl: TenantSearchQueryRequest => search_tenants -> TenantSearchQueryResult;
    search_mapping_rule_impl: MappingRuleSearchQueryRequest => search_mapping_rules -> MappingRuleSearchQueryResult;
    search_authorizations_impl: AuthorizationSearchQuery => search_authorizations -> AuthorizationSearchResult;
}

/// Generates the per-entity search `_impl`s:
/// `name(params.field, query) => search::fn`.
macro_rules! member_searches {
    ($($name:ident: $params:ident . $field:ident, $query:ident => $search:ident -> $out:ident;)*) => {
        impl ServerImpl {$(
            pub(crate) async fn $name(
                &self,
                _claims: &RestCaller,
                p: &models::$params,
                q: &Option<models::$query>,
            ) -> Answer<models::$out> {
                let (id, q) = (p.$field.clone(), q.clone());
                shared(self.identity_read(move |s| search::$search(s, &id, q.as_ref())).await)
            }
        )*}
    };
}

member_searches! {
    search_users_for_group_impl: SearchUsersForGroupPathParams.group_id, GroupUserSearchQueryRequest => search_users_for_group -> GroupUserSearchResult;
    search_clients_for_group_impl: SearchClientsForGroupPathParams.group_id, GroupClientSearchQueryRequest => search_clients_for_group -> GroupClientSearchResult;
    search_roles_for_group_impl: SearchRolesForGroupPathParams.group_id, RoleSearchQueryRequest => search_roles_for_group -> GroupRoleSearchResult;
    search_mapping_rules_for_group_impl: SearchMappingRulesForGroupPathParams.group_id, MappingRuleSearchQueryRequest => search_mapping_rules_for_group -> GroupMappingRuleSearchResult;
    search_users_for_role_impl: SearchUsersForRolePathParams.role_id, RoleUserSearchQueryRequest => search_users_for_role -> RoleUserSearchResult;
    search_clients_for_role_impl: SearchClientsForRolePathParams.role_id, RoleClientSearchQueryRequest => search_clients_for_role -> RoleClientSearchResult;
    search_groups_for_role_impl: SearchGroupsForRolePathParams.role_id, RoleGroupSearchQueryRequest => search_groups_for_role -> RoleGroupSearchResult;
    search_mapping_rules_for_role_impl: SearchMappingRulesForRolePathParams.role_id, MappingRuleSearchQueryRequest => search_mapping_rules_for_role -> RoleMappingRuleSearchResult;
    search_users_for_tenant_impl: SearchUsersForTenantPathParams.tenant_id, TenantUserSearchQueryRequest => search_users_for_tenant -> TenantUserSearchResult;
    search_clients_for_tenant_impl: SearchClientsForTenantPathParams.tenant_id, TenantClientSearchQueryRequest => search_clients_for_tenant -> TenantClientSearchResult;
    search_group_ids_for_tenant_impl: SearchGroupIdsForTenantPathParams.tenant_id, TenantGroupSearchQueryRequest => search_group_ids_for_tenant -> TenantGroupSearchResult;
    search_roles_for_tenant_impl: SearchRolesForTenantPathParams.tenant_id, RoleSearchQueryRequest => search_roles_for_tenant -> TenantRoleSearchResult;
    search_mapping_rules_for_tenant_impl: SearchMappingRulesForTenantPathParams.tenant_id, MappingRuleSearchQueryRequest => search_mapping_rules_for_tenant -> TenantMappingRuleSearchResult;
}

/// Generates the delete `_impl`s: `name(params.field) => commands::fn`.
macro_rules! deletes {
    ($($name:ident: $params:ident . $field:ident => $cmd:ident;)*) => {
        impl ServerImpl {$(
            pub(crate) async fn $name(&self, _claims: &RestCaller, p: &models::$params) -> Answer<()> {
                self.identity_write_unit(commands::$cmd(&p.$field)).await
            }
        )*}
    };
}

deletes! {
    delete_user_impl: DeleteUserPathParams.username => delete_user;
    delete_group_impl: DeleteGroupPathParams.group_id => delete_group;
    delete_role_impl: DeleteRolePathParams.role_id => delete_role;
    delete_tenant_impl: DeleteTenantPathParams.tenant_id => delete_tenant;
    delete_mapping_rule_impl: DeleteMappingRulePathParams.mapping_rule_id => delete_mapping_rule;
}

impl ServerImpl {
    pub(crate) async fn create_user_impl(
        &self,
        _claims: &RestCaller,
        body: &models::UserRequest,
    ) -> Answer<models::UserCreateResult> {
        let password = shared(commands::create_password(body))?;
        let cmd = commands::create_user(body, hash_password(password).await?);
        let events = self.identity_write(cmd).await?;
        shared(results::committed_user(&events).map(results::user_create_result))
    }

    pub(crate) async fn update_user_impl(
        &self,
        _claims: &RestCaller,
        p: &models::UpdateUserPathParams,
        body: &models::UserUpdateRequest,
    ) -> Answer<models::UserUpdateResult> {
        let password_hash = match commands::new_password(body) {
            Some(password) => Some(hash_password(password).await?),
            None => None,
        };
        let cmd = commands::update_user(&p.username, body, password_hash);
        let events = self.identity_write(cmd).await?;
        shared(results::committed_user(&events).map(results::user_update_result))
    }

    pub(crate) async fn create_group_impl(
        &self,
        _claims: &RestCaller,
        body: &Option<models::GroupCreateRequest>,
    ) -> Answer<models::GroupCreateResult> {
        let events = self
            .identity_write(commands::create_group(required(body)?))
            .await?;
        shared(results::committed_named(&events).map(results::group_create_result))
    }

    pub(crate) async fn update_group_impl(
        &self,
        _claims: &RestCaller,
        p: &models::UpdateGroupPathParams,
        body: &models::GroupUpdateRequest,
    ) -> Answer<models::GroupUpdateResult> {
        let events = self
            .identity_write(commands::update_group(&p.group_id, body))
            .await?;
        shared(results::committed_named(&events).map(results::group_update_result))
    }

    pub(crate) async fn create_role_impl(
        &self,
        _claims: &RestCaller,
        body: &Option<models::RoleCreateRequest>,
    ) -> Answer<models::RoleCreateResult> {
        let events = self
            .identity_write(commands::create_role(required(body)?))
            .await?;
        shared(results::committed_named(&events).map(results::role_create_result))
    }

    pub(crate) async fn update_role_impl(
        &self,
        _claims: &RestCaller,
        p: &models::UpdateRolePathParams,
        body: &models::RoleUpdateRequest,
    ) -> Answer<models::RoleUpdateResult> {
        let events = self
            .identity_write(commands::update_role(&p.role_id, body))
            .await?;
        shared(results::committed_named(&events).map(results::role_update_result))
    }

    pub(crate) async fn create_tenant_impl(
        &self,
        _claims: &RestCaller,
        body: &models::TenantCreateRequest,
    ) -> Answer<models::TenantCreateResult> {
        let events = self.identity_write(commands::create_tenant(body)).await?;
        shared(results::committed_named(&events).map(results::tenant_create_result))
    }

    pub(crate) async fn update_tenant_impl(
        &self,
        _claims: &RestCaller,
        p: &models::UpdateTenantPathParams,
        body: &models::TenantUpdateRequest,
    ) -> Answer<models::TenantUpdateResult> {
        let events = self
            .identity_write(commands::update_tenant(&p.tenant_id, body))
            .await?;
        shared(results::committed_named(&events).map(results::tenant_update_result))
    }

    pub(crate) async fn create_mapping_rule_impl(
        &self,
        _claims: &RestCaller,
        body: &Option<models::MappingRuleCreateRequest>,
    ) -> Answer<models::MappingRuleCreateResult> {
        let events = self
            .identity_write(commands::create_mapping_rule(required(body)?))
            .await?;
        shared(results::committed_mapping_rule(&events).map(results::mapping_rule_create_result))
    }

    pub(crate) async fn update_mapping_rule_impl(
        &self,
        _claims: &RestCaller,
        p: &models::UpdateMappingRulePathParams,
        body: &Option<models::MappingRuleUpdateRequest>,
    ) -> Answer<models::MappingRuleUpdateResult> {
        let cmd = commands::update_mapping_rule(&p.mapping_rule_id, required(body)?);
        let events = self.identity_write(cmd).await?;
        shared(results::committed_mapping_rule(&events).map(results::mapping_rule_update_result))
    }

    pub(crate) async fn create_authorization_impl(
        &self,
        _claims: &RestCaller,
        body: &models::AuthorizationRequest,
    ) -> Answer<models::AuthorizationCreateResult> {
        let cmd = shared(commands::create_authorization(body))?;
        let events = self.identity_write(cmd).await?;
        shared(results::committed_authorization_key(&events))
    }

    pub(crate) async fn update_authorization_impl(
        &self,
        _claims: &RestCaller,
        p: &models::UpdateAuthorizationPathParams,
        body: &models::AuthorizationRequest,
    ) -> Answer<()> {
        let cmd = shared(commands::update_authorization(&p.authorization_key, body))?;
        self.identity_write_unit(cmd).await
    }

    pub(crate) async fn delete_authorization_impl(
        &self,
        _claims: &RestCaller,
        p: &models::DeleteAuthorizationPathParams,
    ) -> Answer<()> {
        let cmd = shared(commands::delete_authorization(&p.authorization_key))?;
        self.identity_write_unit(cmd).await
    }

    pub(crate) async fn get_authentication_impl(
        &self,
        claims: &RestCaller,
    ) -> Answer<models::CamundaUserResult> {
        let caller = claims.clone();
        // A console login session can be ended (#2706); a per-request
        // credential cannot.
        let can_logout = nano_server_net::security::session::in_console_session();
        let mut me = self
            .identity_read(move |s| me::current_user(s, caller.as_ref()))
            .await;
        me.can_logout = can_logout && !me.is_anonymous;
        Ok(me)
    }

    pub(crate) async fn search_own_authorizations_impl(
        &self,
        claims: &RestCaller,
        q: &Option<models::AuthorizationSearchQuery>,
    ) -> Answer<models::OwnAuthorizationSearchResult> {
        let (caller, q) = (claims.clone(), q.clone());
        shared(
            self.identity_read(move |s| {
                me::search_own_authorizations(s, caller.as_ref(), q.as_ref())
            })
            .await,
        )
    }
}

impl ServerImpl {
    /// The shared tenant gate (#3207): `Some(detail)` when `tenant_id` names
    /// a non-default tenant and multi-tenancy is disabled. The rule and the
    /// wording are engine-core's
    /// [`multi_tenancy_disabled_rejection`](nanobpmn_engine_core::identity::multi_tenancy_disabled_rejection),
    /// shared with engine-wasm.
    pub(crate) async fn reject_tenant_when_multi_tenancy_disabled(
        &self,
        tenant_id: Option<&str>,
        operation: &'static str,
    ) -> Option<String> {
        let tenant_id = tenant_id.map(str::to_string);
        self.identity_read(move |state| {
            nanobpmn_engine_core::identity::multi_tenancy_disabled_rejection(
                state,
                tenant_id.as_deref(),
                operation,
            )
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use nanobpm_gateway_rest::apis::{
        authentication, authorization, group, mapping_rule, role, tenant, user,
    };
    use nanobpmn_engine_core::ProblemKind;

    use super::*;

    /// The response variant an operation's problem lands on, by its Debug
    /// name (`Status<code>_...`).
    fn status_of<R: FromProblem + std::fmt::Debug>(kind: ProblemKind) -> String {
        let p = rejection(kind, "x".into());
        let r = R::from_problem(p).expect("declared or 500");
        format!("{r:?}").chars().skip(6).take(3).collect()
    }

    /// #2702: every identity write whose command the engine can reject
    /// `ALREADY_EXISTS` or `INVALID_STATE` answers 409, as Camunda's
    /// `GatewayErrorMapper` does, never the 500 fallback of an undeclared
    /// status (`spec-patches/patches.yaml` adds the 409s upstream omits).
    #[test]
    fn identity_conflicts_answer_409() {
        macro_rules! conflicts {
            ($($t:ty),* $(,)?) => {$(
                for kind in [ProblemKind::AlreadyExists, ProblemKind::InvalidState] {
                    assert_eq!(status_of::<$t>(kind), "409", "{} {kind:?}", stringify!($t));
                }
            )*};
        }
        conflicts!(
            user::CreateUserResponse,
            group::CreateGroupResponse,
            group::AssignClientToGroupResponse,
            group::AssignMappingRuleToGroupResponse,
            group::AssignUserToGroupResponse,
            role::CreateRoleResponse,
            role::UpdateRoleResponse,
            role::DeleteRoleResponse,
            role::AssignRoleToClientResponse,
            role::AssignRoleToGroupResponse,
            role::AssignRoleToMappingRuleResponse,
            role::AssignRoleToUserResponse,
            tenant::CreateTenantResponse,
            tenant::AssignClientToTenantResponse,
            tenant::AssignGroupToTenantResponse,
            tenant::AssignMappingRuleToTenantResponse,
            tenant::AssignRoleToTenantResponse,
            tenant::AssignUserToTenantResponse,
            mapping_rule::CreateMappingRuleResponse,
            mapping_rule::UpdateMappingRuleResponse,
            authorization::CreateAuthorizationResponse,
            authorization::UpdateAuthorizationResponse,
            authorization::DeleteAuthorizationResponse,
        );
    }

    /// The Camunda status of each rejection kind (`GatewayErrorMapper`).
    const CAMUNDA_STATUS: [(ProblemKind, &str); 5] = [
        (ProblemKind::NotFound, "404"),
        (ProblemKind::InvalidArgument, "400"),
        (ProblemKind::AlreadyExists, "409"),
        (ProblemKind::InvalidState, "409"),
        (ProblemKind::Forbidden, "403"),
    ];

    /// The status an operation answers for `kind`, or `"undeclared"` when the
    /// generated mapping has no variant for it (the server's 501).
    fn mapped_status<R: FromProblem + std::fmt::Debug>(kind: ProblemKind) -> String {
        match R::from_problem(rejection(kind, "x".into())) {
            Ok(r) => format!("{r:?}").chars().skip(6).take(3).collect(),
            Err(()) => "undeclared".into(),
        }
    }

    /// #2832: every identity write answers every rejection kind the identity
    /// validator (or the authorization gate) can return with Camunda's
    /// status, declared on the operation (`spec-patches/patches.yaml` adds
    /// what upstream omits): none falls through to the 500 of an undeclared
    /// status. The table covers every identity write × every kind, a
    /// superset of what each validator returns today, so a new rejection in
    /// a validator cannot reintroduce the 500.
    ///
    /// #4362: the identity reads are checked against the kinds each can
    /// return: a get misses (NOT_FOUND; `getAuthorization` also refuses a
    /// malformed key, INVALID_ARGUMENT), a search refuses a bad query
    /// (INVALID_ARGUMENT), a member search does both, and also declares the
    /// authorization gate's FORBIDDEN. `getAuthentication` rejects nothing.
    #[test]
    fn identity_rejections_answer_camunda_status() {
        let mut wrong = Vec::new();
        macro_rules! check {
            ($can_return:expr; $($t:ty),* $(,)?) => {$(
                for (kind, want) in CAMUNDA_STATUS {
                    if !$can_return.contains(&kind) {
                        continue;
                    }
                    let got = mapped_status::<$t>(kind);
                    if got != want {
                        wrong.push(format!("{} {kind:?}: {got}, want {want}", stringify!($t)));
                    }
                }
            )*};
        }
        check!(
            CAMUNDA_STATUS.map(|(kind, _)| kind);
            user::CreateUserResponse,
            user::UpdateUserResponse,
            user::DeleteUserResponse,
            group::CreateGroupResponse,
            group::UpdateGroupResponse,
            group::DeleteGroupResponse,
            group::AssignClientToGroupResponse,
            group::AssignMappingRuleToGroupResponse,
            group::AssignUserToGroupResponse,
            group::UnassignClientFromGroupResponse,
            group::UnassignMappingRuleFromGroupResponse,
            group::UnassignUserFromGroupResponse,
            role::CreateRoleResponse,
            role::UpdateRoleResponse,
            role::DeleteRoleResponse,
            role::AssignRoleToClientResponse,
            role::AssignRoleToGroupResponse,
            role::AssignRoleToMappingRuleResponse,
            role::AssignRoleToUserResponse,
            role::UnassignRoleFromClientResponse,
            role::UnassignRoleFromGroupResponse,
            role::UnassignRoleFromMappingRuleResponse,
            role::UnassignRoleFromUserResponse,
            tenant::CreateTenantResponse,
            tenant::UpdateTenantResponse,
            tenant::DeleteTenantResponse,
            tenant::AssignClientToTenantResponse,
            tenant::AssignGroupToTenantResponse,
            tenant::AssignMappingRuleToTenantResponse,
            tenant::AssignRoleToTenantResponse,
            tenant::AssignUserToTenantResponse,
            tenant::UnassignClientFromTenantResponse,
            tenant::UnassignGroupFromTenantResponse,
            tenant::UnassignMappingRuleFromTenantResponse,
            tenant::UnassignRoleFromTenantResponse,
            tenant::UnassignUserFromTenantResponse,
            mapping_rule::CreateMappingRuleResponse,
            mapping_rule::UpdateMappingRuleResponse,
            mapping_rule::DeleteMappingRuleResponse,
            authorization::CreateAuthorizationResponse,
            authorization::UpdateAuthorizationResponse,
            authorization::DeleteAuthorizationResponse,
        );
        check!(
            [ProblemKind::NotFound];
            user::GetUserResponse,
            group::GetGroupResponse,
            role::GetRoleResponse,
            tenant::GetTenantResponse,
            mapping_rule::GetMappingRuleResponse,
        );
        check!(
            [ProblemKind::NotFound, ProblemKind::InvalidArgument];
            authorization::GetAuthorizationResponse,
        );
        check!(
            [ProblemKind::InvalidArgument];
            user::SearchUsersResponse,
            group::SearchGroupsResponse,
            role::SearchRolesResponse,
            tenant::SearchTenantsResponse,
            mapping_rule::SearchMappingRuleResponse,
            authorization::SearchAuthorizationsResponse,
            authentication::SearchOwnAuthorizationsResponse,
        );
        check!(
            [ProblemKind::NotFound, ProblemKind::InvalidArgument, ProblemKind::Forbidden];
            group::SearchUsersForGroupResponse,
            group::SearchClientsForGroupResponse,
            group::SearchRolesForGroupResponse,
            group::SearchMappingRulesForGroupResponse,
            role::SearchUsersForRoleResponse,
            role::SearchClientsForRoleResponse,
            role::SearchGroupsForRoleResponse,
            role::SearchMappingRulesForRoleResponse,
            tenant::SearchUsersForTenantResponse,
            tenant::SearchClientsForTenantResponse,
            tenant::SearchGroupIdsForTenantResponse,
            tenant::SearchRolesForTenantResponse,
            tenant::SearchMappingRulesForTenantResponse,
        );
        assert!(
            wrong.is_empty(),
            "undeclared identity statuses:\n{}",
            wrong.join("\n")
        );
    }
}
