//! Identity searches over the folded [`IdentityState`]: the spec's filters,
//! sort and paging through the shared [`query`] helpers.

use nanobpmn_engine_core::identity::{
    Authorization, EntityType, IdentityState, MappingRule, MembershipTarget, NamedEntity, User,
};

use super::results::{
    authorization_result, group_result, mapping_rule_result, resource_fields, role_result,
    tenant_result, user_result,
};
use crate::{
    models,
    query::{self, SortKey, SortVal},
    types::Nullable,
};

/// The `$or` clauses of a filter: absent, `null` and `[]` all mean none.
fn or_clauses<T>(v: &Option<Nullable<Vec<T>>>) -> &[T] {
    match v {
        Some(Nullable::Present(c)) => c.as_slice(),
        _ => &[],
    }
}

/// `base AND (any $or clause)`, the semantics every search applies.
fn with_or<T>(base: bool, clauses: &[T], one: impl Fn(&T) -> bool) -> bool {
    base && (clauses.is_empty() || clauses.iter().any(one))
}

fn sort_of<S>(
    sort: Option<&Vec<S>>,
    field: impl Fn(&S) -> (String, Option<models::SortOrderEnum>),
) -> Vec<SortKey> {
    query::sort_keys(sort, field)
}

/// Filters, sorts (entity key as the final tiebreaker) and pages entities.
fn entity_page<'a, E, R>(
    rows: impl Iterator<Item = &'a E>,
    key: impl Fn(&E) -> u64,
    keep: impl Fn(&E) -> bool,
    sort: &[SortKey],
    project: impl Fn(&E, &str) -> SortVal,
    page: Option<&models::SearchQueryPageRequest>,
    shape: impl Fn(&E) -> R,
) -> (Vec<R>, models::SearchQueryPageResponse)
where
    E: 'a,
{
    let mut matched: Vec<&E> = rows.filter(|e| keep(e)).collect();
    query::sort_items(&mut matched, sort, |e, f| project(e, f), |e| key(e));
    let sorted: Vec<(u64, &E)> = matched.into_iter().map(|e| (key(e), e)).collect();
    let p = query::paginate(sorted, page);
    (p.items.into_iter().map(shape).collect(), p.response)
}

/// Pages bare member ids (usernames, client ids, group ids). The only sort
/// field is the id itself; the cursor key is the id's rank in ascending id
/// order, stable while the membership set is unchanged.
fn id_page<R>(
    ids: Vec<String>,
    sort: &[SortKey],
    page: Option<&models::SearchQueryPageRequest>,
    shape: impl Fn(String) -> R,
) -> (Vec<R>, models::SearchQueryPageResponse) {
    let mut ranked: Vec<(u64, String)> = ids
        .into_iter()
        .enumerate()
        .map(|(i, id)| (i as u64, id))
        .collect();
    query::sort_items(
        &mut ranked,
        sort,
        |(_, id), _| SortVal::Str(id.clone()),
        |(k, _)| *k,
    );
    let p = query::paginate(ranked, page);
    (p.items.into_iter().map(shape).collect(), p.response)
}

/// Member ids of one type in a target, ascending and unique.
fn members(
    s: &IdentityState,
    target: MembershipTarget,
    target_id: &str,
    ty: EntityType,
) -> Vec<String> {
    s.memberships
        .iter()
        .filter(|m| m.target == target && m.target_id == target_id && m.entity_type == ty)
        .map(|m| m.entity_id.clone())
        .collect()
}

/// Targets of one kind an entity belongs to, ascending and unique.
fn memberships_of(
    s: &IdentityState,
    target: MembershipTarget,
    ty: EntityType,
    entity_id: &str,
) -> Vec<String> {
    let mut v: Vec<String> = s
        .memberships
        .iter()
        .filter(|m| m.target == target && m.entity_type == ty && m.entity_id == entity_id)
        .map(|m| m.target_id.clone())
        .collect();
    v.sort();
    v.dedup();
    v
}

fn str_val(s: &str) -> SortVal {
    SortVal::Str(s.to_string())
}

// ---- users ----

fn user_matches(u: &User, f: &models::UserFilterFields) -> bool {
    query::match_string(&f.username, &u.username)
        && query::match_string(&f.name, &u.name)
        && query::match_string(&f.email, &u.email)
}

fn user_sort(u: &User, field: &str) -> SortVal {
    match field {
        "username" => str_val(&u.username),
        "name" => str_val(&u.name),
        "email" => str_val(&u.email),
        _ => SortVal::Null,
    }
}

fn user_filter_base(f: &models::UserFilter) -> models::UserFilterFields {
    models::UserFilterFields {
        username: f.username.clone(),
        name: f.name.clone(),
        email: f.email.clone(),
    }
}

fn users_where<'a>(
    rows: impl Iterator<Item = &'a User>,
    q: Option<&models::UserSearchQueryRequest>,
) -> models::UserSearchResult {
    let f = q.and_then(|q| q.filter.as_ref());
    let base = f.map(user_filter_base);
    let ors = f.map(|f| or_clauses(&f.dollar_or)).unwrap_or(&[]);
    let sort = sort_of(
        q.and_then(|q| q.sort.as_ref()),
        |r: &models::UserSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    let (items, page) = entity_page(
        rows,
        |u| u.key,
        |u| {
            with_or(base.as_ref().is_none_or(|b| user_matches(u, b)), ors, |c| {
                user_matches(u, c)
            })
        },
        &sort,
        user_sort,
        q.and_then(|q| q.page.as_ref()),
        user_result,
    );
    models::UserSearchResult { page, items }
}

/// `POST /users/search`.
pub fn search_users(
    s: &IdentityState,
    q: Option<&models::UserSearchQueryRequest>,
) -> models::UserSearchResult {
    users_where(s.users.values(), q)
}

// ---- groups / roles ----

fn group_matches(g: &NamedEntity, f: &models::GroupFilterFields) -> bool {
    query::match_string(&f.group_id, &g.id) && query::match_string(&f.name, &g.name)
}

fn role_matches(r: &NamedEntity, f: &models::RoleFilterFields) -> bool {
    query::match_string(&f.role_id, &r.id) && query::match_string(&f.name, &r.name)
}

fn named_sort(id_field: &'static str) -> impl Fn(&NamedEntity, &str) -> SortVal {
    move |e, field| match field {
        "name" => str_val(&e.name),
        "key" => SortVal::Num(i128::from(e.key)),
        f if f == id_field => str_val(&e.id),
        _ => SortVal::Null,
    }
}

/// `POST /groups/search`.
pub fn search_groups(
    s: &IdentityState,
    q: Option<&models::GroupSearchQueryRequest>,
) -> models::GroupSearchQueryResult {
    let f = q.and_then(|q| q.filter.as_ref());
    let base = f.map(|f| models::GroupFilterFields {
        group_id: f.group_id.clone(),
        name: f.name.clone(),
    });
    let ors = f.map(|f| or_clauses(&f.dollar_or)).unwrap_or(&[]);
    let sort = sort_of(
        q.and_then(|q| q.sort.as_ref()),
        |r: &models::GroupSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    let (items, page) = entity_page(
        s.groups.values(),
        |g| g.key,
        |g| {
            with_or(
                base.as_ref().is_none_or(|b| group_matches(g, b)),
                ors,
                |c| group_matches(g, c),
            )
        },
        &sort,
        named_sort("groupId"),
        q.and_then(|q| q.page.as_ref()),
        group_result,
    );
    models::GroupSearchQueryResult { page, items }
}

fn roles_where<'a>(
    rows: impl Iterator<Item = &'a NamedEntity>,
    q: Option<&models::RoleSearchQueryRequest>,
) -> (Vec<models::RoleResult>, models::SearchQueryPageResponse) {
    let f = q.and_then(|q| q.filter.as_ref());
    let base = f.map(|f| models::RoleFilterFields {
        role_id: f.role_id.clone(),
        name: f.name.clone(),
    });
    let ors = f.map(|f| or_clauses(&f.dollar_or)).unwrap_or(&[]);
    let sort = sort_of(
        q.and_then(|q| q.sort.as_ref()),
        |r: &models::RoleSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    entity_page(
        rows,
        |r| r.key,
        |r| {
            with_or(base.as_ref().is_none_or(|b| role_matches(r, b)), ors, |c| {
                role_matches(r, c)
            })
        },
        &sort,
        named_sort("roleId"),
        q.and_then(|q| q.page.as_ref()),
        role_result,
    )
}

/// `POST /roles/search`.
pub fn search_roles(
    s: &IdentityState,
    q: Option<&models::RoleSearchQueryRequest>,
) -> models::RoleSearchQueryResult {
    let (items, page) = roles_where(s.roles.values(), q);
    models::RoleSearchQueryResult { page, items }
}

/// `POST /groups/{groupId}/roles/search`: the roles the group is assigned to.
pub fn search_roles_for_group(
    s: &IdentityState,
    group_id: &str,
    q: Option<&models::RoleSearchQueryRequest>,
) -> models::GroupRoleSearchResult {
    let ids = memberships_of(s, MembershipTarget::Role, EntityType::Group, group_id);
    let (items, page) = roles_where(ids.iter().filter_map(|id| s.roles.get(id)), q);
    models::GroupRoleSearchResult { page, items }
}

/// `POST /tenants/{tenantId}/roles/search`: the roles assigned to the tenant.
pub fn search_roles_for_tenant(
    s: &IdentityState,
    tenant_id: &str,
    q: Option<&models::RoleSearchQueryRequest>,
) -> models::TenantRoleSearchResult {
    let ids = members(s, MembershipTarget::Tenant, tenant_id, EntityType::Role);
    let (items, page) = roles_where(ids.iter().filter_map(|id| s.roles.get(id)), q);
    models::TenantRoleSearchResult { page, items }
}

// ---- tenants ----

/// `POST /tenants/search`.
pub fn search_tenants(
    s: &IdentityState,
    q: Option<&models::TenantSearchQueryRequest>,
) -> models::TenantSearchQueryResult {
    let f = q.and_then(|q| q.filter.as_ref());
    let sort = sort_of(
        q.and_then(|q| q.sort.as_ref()),
        |r: &models::TenantSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    let (items, page) = entity_page(
        s.tenants.values(),
        |t| t.key,
        |t| {
            f.is_none_or(|f| {
                f.tenant_id.as_ref().is_none_or(|v| *v == t.id)
                    && f.name.as_ref().is_none_or(|v| *v == t.name)
            })
        },
        &sort,
        named_sort("tenantId"),
        q.and_then(|q| q.page.as_ref()),
        tenant_result,
    );
    models::TenantSearchQueryResult { page, items }
}

// ---- mapping rules ----

fn rule_matches(r: &MappingRule, f: &models::MappingRuleFilterFields) -> bool {
    f.claim_name.as_ref().is_none_or(|v| *v == r.claim_name)
        && f.claim_value.as_ref().is_none_or(|v| *v == r.claim_value)
        && query::match_string(&f.name, &r.name)
        && query::match_string(&f.mapping_rule_id, &r.mapping_rule_id)
}

fn rule_sort(r: &MappingRule, field: &str) -> SortVal {
    match field {
        "mappingRuleId" => str_val(&r.mapping_rule_id),
        "claimName" => str_val(&r.claim_name),
        "claimValue" => str_val(&r.claim_value),
        "name" => str_val(&r.name),
        _ => SortVal::Null,
    }
}

fn rules_where<'a>(
    rows: impl Iterator<Item = &'a MappingRule>,
    q: Option<&models::MappingRuleSearchQueryRequest>,
) -> (
    Vec<models::MappingRuleResult>,
    models::SearchQueryPageResponse,
) {
    let f = q.and_then(|q| q.filter.as_ref());
    let base = f.map(|f| models::MappingRuleFilterFields {
        claim_name: f.claim_name.clone(),
        claim_value: f.claim_value.clone(),
        name: f.name.clone(),
        mapping_rule_id: f.mapping_rule_id.clone(),
    });
    let ors = f.map(|f| or_clauses(&f.dollar_or)).unwrap_or(&[]);
    let sort = sort_of(
        q.and_then(|q| q.sort.as_ref()),
        |r: &models::MappingRuleSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    entity_page(
        rows,
        |r| r.key,
        |r| {
            with_or(base.as_ref().is_none_or(|b| rule_matches(r, b)), ors, |c| {
                rule_matches(r, c)
            })
        },
        &sort,
        rule_sort,
        q.and_then(|q| q.page.as_ref()),
        mapping_rule_result,
    )
}

/// `POST /mapping-rules/search`.
pub fn search_mapping_rules(
    s: &IdentityState,
    q: Option<&models::MappingRuleSearchQueryRequest>,
) -> models::MappingRuleSearchQueryResult {
    let (items, page) = rules_where(s.mapping_rules.values(), q);
    models::MappingRuleSearchQueryResult { page, items }
}

fn member_rules<'a>(
    s: &'a IdentityState,
    target: MembershipTarget,
    id: &str,
) -> impl Iterator<Item = &'a MappingRule> {
    members(s, target, id, EntityType::MappingRule)
        .into_iter()
        .filter_map(move |r| s.mapping_rules.get(&r))
}

/// `POST /groups/{groupId}/mapping-rules/search`.
pub fn search_mapping_rules_for_group(
    s: &IdentityState,
    id: &str,
    q: Option<&models::MappingRuleSearchQueryRequest>,
) -> models::GroupMappingRuleSearchResult {
    let (items, page) = rules_where(member_rules(s, MembershipTarget::Group, id), q);
    models::GroupMappingRuleSearchResult { page, items }
}

/// `POST /roles/{roleId}/mapping-rules/search`.
pub fn search_mapping_rules_for_role(
    s: &IdentityState,
    id: &str,
    q: Option<&models::MappingRuleSearchQueryRequest>,
) -> models::RoleMappingRuleSearchResult {
    let (items, page) = rules_where(member_rules(s, MembershipTarget::Role, id), q);
    models::RoleMappingRuleSearchResult { page, items }
}

/// `POST /tenants/{tenantId}/mapping-rules/search`.
pub fn search_mapping_rules_for_tenant(
    s: &IdentityState,
    id: &str,
    q: Option<&models::MappingRuleSearchQueryRequest>,
) -> models::TenantMappingRuleSearchResult {
    let (items, page) = rules_where(member_rules(s, MembershipTarget::Tenant, id), q);
    models::TenantMappingRuleSearchResult { page, items }
}

// ---- member ids ----

/// Generates a member-id search: the target, the member type, the query and
/// result models and the result item's shape.
macro_rules! member_search {
    ($(#[$doc:meta])* $name:ident, $target:ident, $ty:ident, $query:ident, $sort:ident, $result:ident, $item:ident { $field:ident }) => {
        $(#[$doc])*
        pub fn $name(
            s: &IdentityState,
            id: &str,
            q: Option<&models::$query>,
        ) -> models::$result {
            let sort = sort_of(q.and_then(|q| q.sort.as_ref()), |r: &models::$sort| {
                (r.field.clone(), r.order)
            });
            let ids = members(s, MembershipTarget::$target, id, EntityType::$ty);
            let (items, page) = id_page(ids, &sort, q.and_then(|q| q.page.as_ref()), |$field| {
                models::$item { $field }
            });
            models::$result { page, items }
        }
    };
}

member_search!(
    /// `POST /groups/{groupId}/users/search`.
    search_users_for_group, Group, User, GroupUserSearchQueryRequest,
    GroupUserSearchQuerySortRequest, GroupUserSearchResult, GroupUserResult { username }
);
member_search!(
    /// `POST /groups/{groupId}/clients/search`.
    search_clients_for_group, Group, Client, GroupClientSearchQueryRequest,
    GroupClientSearchQuerySortRequest, GroupClientSearchResult, GroupClientResult { client_id }
);
member_search!(
    /// `POST /roles/{roleId}/clients/search`.
    search_clients_for_role, Role, Client, RoleClientSearchQueryRequest,
    RoleClientSearchQuerySortRequest, RoleClientSearchResult, RoleClientResult { client_id }
);
member_search!(
    /// `POST /roles/{roleId}/groups/search`.
    search_groups_for_role, Role, Group, RoleGroupSearchQueryRequest,
    RoleGroupSearchQuerySortRequest, RoleGroupSearchResult, RoleGroupResult { group_id }
);
member_search!(
    /// `POST /tenants/{tenantId}/users/search`.
    search_users_for_tenant, Tenant, User, TenantUserSearchQueryRequest,
    TenantUserSearchQuerySortRequest, TenantUserSearchResult, TenantUserResult { username }
);
member_search!(
    /// `POST /tenants/{tenantId}/clients/search`.
    search_clients_for_tenant, Tenant, Client, TenantClientSearchQueryRequest,
    TenantClientSearchQuerySortRequest, TenantClientSearchResult, TenantClientResult { client_id }
);
member_search!(
    /// `POST /tenants/{tenantId}/groups/search`.
    search_group_ids_for_tenant, Tenant, Group, TenantGroupSearchQueryRequest,
    TenantGroupSearchQuerySortRequest, TenantGroupSearchResult, TenantGroupResult { group_id }
);

/// `POST /roles/{roleId}/users/search` (the one member search with a filter).
pub fn search_users_for_role(
    s: &IdentityState,
    id: &str,
    q: Option<&models::RoleUserSearchQueryRequest>,
) -> models::RoleUserSearchResult {
    let sort = sort_of(
        q.and_then(|q| q.sort.as_ref()),
        |r: &models::RoleUserSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    let filter = q.and_then(|q| q.filter.as_ref());
    let ids: Vec<String> = members(s, MembershipTarget::Role, id, EntityType::User)
        .into_iter()
        .filter(|u| filter.is_none_or(|f| query::match_string(&f.username, u)))
        .collect();
    let (items, page) = id_page(ids, &sort, q.and_then(|q| q.page.as_ref()), |username| {
        models::RoleUserResult { username }
    });
    models::RoleUserSearchResult { page, items }
}

// ---- authorizations ----

fn authorization_matches(a: &Authorization, f: &models::AuthorizationFilter) -> bool {
    let (rid, prop) = resource_fields(&a.resource);
    f.owner_id.as_ref().is_none_or(|v| *v == a.owner_id)
        && f.owner_type
            .is_none_or(|t| t == super::results::owner_type_enum(a.owner_type))
        && f.resource_type
            .is_none_or(|t| t.to_string() == a.resource_type.as_str())
        && f.resource_ids
            .as_ref()
            .is_none_or(|ids| rid.is_some_and(|r| ids.iter().any(|i| i == r)))
        && f.resource_property_names
            .as_ref()
            .is_none_or(|ps| prop.is_some_and(|p| ps.iter().any(|i| i == p)))
}

fn authorization_sort(a: &Authorization, field: &str) -> SortVal {
    let (rid, prop) = resource_fields(&a.resource);
    match field {
        "ownerId" => str_val(&a.owner_id),
        "ownerType" => str_val(a.owner_type.as_str()),
        "resourceId" => query::opt_str_sort_val(rid),
        "resourcePropertyName" => query::opt_str_sort_val(prop),
        "resourceType" => str_val(a.resource_type.as_str()),
        _ => SortVal::Null,
    }
}

/// Searches the authorizations `keep` admits.
pub fn authorizations_where<'a>(
    rows: impl Iterator<Item = &'a Authorization>,
    q: Option<&models::AuthorizationSearchQuery>,
) -> (
    Vec<models::AuthorizationResult>,
    models::SearchQueryPageResponse,
) {
    let f = q.and_then(|q| q.filter.as_ref());
    let sort = sort_of(
        q.and_then(|q| q.sort.as_ref()),
        |r: &models::AuthorizationSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    entity_page(
        rows,
        |a| a.key,
        |a| f.is_none_or(|f| authorization_matches(a, f)),
        &sort,
        authorization_sort,
        q.and_then(|q| q.page.as_ref()),
        authorization_result,
    )
}

/// `POST /authorizations/search`.
pub fn search_authorizations(
    s: &IdentityState,
    q: Option<&models::AuthorizationSearchQuery>,
) -> models::AuthorizationSearchResult {
    let (items, page) = authorizations_where(s.authorizations.values(), q);
    models::AuthorizationSearchResult { page, items }
}
