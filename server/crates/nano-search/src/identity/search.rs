//! Identity searches over the folded [`IdentityState`]: the spec's filters,
//! sort and paging through the shared [`query`] helpers.

use nanobpmn_engine_core::identity::{
    Authorization, EntityType, IdentityState, MappingRule, MembershipTarget, NamedEntity, User,
};

use super::{
    IdentityProblem,
    results::{
        authorization_result, group_result, mapping_rule_result, require_target, resource_fields,
        role_result, tenant_result, user_result,
    },
};
use crate::{
    models,
    query::{self, SortField, SortKey},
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
    sort_field: impl Fn(&str) -> SortField<E>,
    page: Option<&models::SearchQueryPageRequest>,
    shape: impl Fn(&E) -> R,
) -> Result<(Vec<R>, models::SearchQueryPageResponse), IdentityProblem>
where
    E: 'a,
{
    let mut matched: Vec<&E> = rows.filter(|e| keep(e)).collect();
    query::sort_items(
        &mut matched,
        sort,
        |e, f| sort_field(f).value(e),
        |e| key(e),
    );
    let sorted: Vec<(u64, &E)> = matched.into_iter().map(|e| (key(e), e)).collect();
    let p = query::paginate_pinned(sorted, page, sort, "", sort_field)?;
    Ok((p.items.into_iter().map(shape).collect(), p.response))
}

/// Pages bare member ids (usernames, client ids, group ids). The only sort
/// field is the id itself, so the cursor is the id: a page resumes strictly
/// after (or before) it in sort order, which stays correct when members are
/// added or removed between pages (a positional cursor would skip or repeat).
fn id_page<R>(
    mut ids: Vec<String>,
    sort: &[SortKey],
    page: Option<&models::SearchQueryPageRequest>,
    shape: impl Fn(String) -> R,
) -> Result<(Vec<R>, models::SearchQueryPageResponse), IdentityProblem> {
    ids.sort();
    ids.dedup();
    let descending = sort.first().is_some_and(|k| k.descending);
    if descending {
        ids.reverse();
    }
    // `a` precedes `b` in the requested order.
    let precedes = |a: &str, b: &str| if descending { a > b } else { a < b };
    let total = ids.len() as i64;
    let (begin, end) = match page {
        Some(models::SearchQueryPageRequest::LimitPagination(p)) => (0, page_limit(p.limit)),
        Some(models::SearchQueryPageRequest::OffsetPagination(p)) => {
            let from = p
                .from
                .map_or(0, |f| usize::try_from(f).unwrap_or(usize::MAX));
            (from, from.saturating_add(page_limit(p.limit)))
        }
        Some(models::SearchQueryPageRequest::CursorForwardPagination(p)) => {
            let from = query::decode_page_cursor("after", p.after.as_deref(), decode_id_cursor)?
                .map_or(0, |c| ids.partition_point(|id| !precedes(&c, id)));
            (from, from.saturating_add(page_limit(p.limit)))
        }
        Some(models::SearchQueryPageRequest::CursorBackwardPagination(p)) => {
            let to = query::decode_page_cursor("before", p.before.as_deref(), decode_id_cursor)?
                .map_or(0, |c| ids.partition_point(|id| precedes(id, &c)));
            (to.saturating_sub(page_limit(p.limit)), to)
        }
        None => (0, page_limit(None::<u16>)),
    };
    let window: Vec<String> = ids
        .into_iter()
        .skip(begin)
        .take(end.saturating_sub(begin))
        .collect();
    let cursor = |id: Option<&String>| {
        id.map_or(Nullable::Null, |id| Nullable::Present(encode_id_cursor(id)))
    };
    let response = models::SearchQueryPageResponse {
        total_items: total,
        has_more_total_items: false,
        start_cursor: cursor(window.first()),
        end_cursor: cursor(window.last()),
    };
    Ok((window.into_iter().map(shape).collect(), response))
}

/// The spec's page size: 100 when absent, at most 10 000.
fn page_limit<T: Into<u64>>(limit: Option<T>) -> usize {
    limit.map_or(100, |l| {
        usize::try_from(l.into().min(10_000)).unwrap_or(10_000)
    })
}

/// A member-id cursor: a pad-count byte, the id's UTF-8 and that many zero
/// bytes so the length is a multiple of three, in unpadded base64 (the
/// spec's cursor charset: no `=`, length a multiple of four).
fn encode_id_cursor(id: &str) -> String {
    let pad = (3 - (id.len() + 1) % 3) % 3;
    let mut bytes = Vec::with_capacity(id.len() + 1 + pad);
    bytes.push(pad as u8);
    bytes.extend_from_slice(id.as_bytes());
    bytes.resize(bytes.len() + pad, 0);
    query::base64_encode(&bytes)
}

fn decode_id_cursor(cursor: &str) -> Option<String> {
    let bytes = query::base64_decode(cursor)?;
    let (&pad, rest) = bytes.split_first()?;
    let pad = usize::from(pad);
    if pad > 2 || rest.len() < pad || rest[rest.len() - pad..].iter().any(|b| *b != 0) {
        return None;
    }
    String::from_utf8(rest[..rest.len() - pad].to_vec()).ok()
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

// ---- users ----

/// An optional text the engine stores as `""` when unset, as the response
/// projects it ([`super::results::nullable`]): absent when empty, so
/// `$exists` agrees with what a get returns.
fn stored_opt(s: &str) -> Option<&str> {
    (!s.is_empty()).then_some(s)
}

fn user_matches(u: &User, f: &models::UserFilterFields) -> bool {
    query::match_string(&f.username, &u.username)
        && query::match_string_opt(&f.name, stored_opt(&u.name))
        && query::match_string_opt(&f.email, stored_opt(&u.email))
}

fn user_sort_field(field: &str) -> SortField<User> {
    match field {
        "username" => SortField::Text(|u| u.username.clone()),
        "name" => SortField::OptText(|u| stored_opt(&u.name)),
        "email" => SortField::OptText(|u| stored_opt(&u.email)),
        _ => SortField::OptNum(|_| None),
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
) -> Result<models::UserSearchResult, IdentityProblem> {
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
        user_sort_field,
        q.and_then(|q| q.page.as_ref()),
        user_result,
    )?;
    Ok(models::UserSearchResult { page, items })
}

/// `POST /users/search`.
pub fn search_users(
    s: &IdentityState,
    q: Option<&models::UserSearchQueryRequest>,
) -> Result<models::UserSearchResult, IdentityProblem> {
    users_where(s.users.values(), q)
}

// ---- groups / roles ----

fn group_matches(g: &NamedEntity, f: &models::GroupFilterFields) -> bool {
    query::match_string(&f.group_id, &g.id) && query::match_string(&f.name, &g.name)
}

fn role_matches(r: &NamedEntity, f: &models::RoleFilterFields) -> bool {
    query::match_string(&f.role_id, &r.id) && query::match_string(&f.name, &r.name)
}

fn named_sort_field(id_field: &'static str) -> impl Fn(&str) -> SortField<NamedEntity> {
    move |field| match field {
        "name" => SortField::Text(|e| e.name.clone()),
        "key" => SortField::Num(|e| i128::from(e.key)),
        f if f == id_field => SortField::Text(|e| e.id.clone()),
        _ => SortField::OptNum(|_| None),
    }
}

/// `POST /groups/search`.
pub fn search_groups(
    s: &IdentityState,
    q: Option<&models::GroupSearchQueryRequest>,
) -> Result<models::GroupSearchQueryResult, IdentityProblem> {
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
        named_sort_field("groupId"),
        q.and_then(|q| q.page.as_ref()),
        group_result,
    )?;
    Ok(models::GroupSearchQueryResult { page, items })
}

fn roles_where<'a>(
    rows: impl Iterator<Item = &'a NamedEntity>,
    q: Option<&models::RoleSearchQueryRequest>,
) -> Result<(Vec<models::RoleResult>, models::SearchQueryPageResponse), IdentityProblem> {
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
        named_sort_field("roleId"),
        q.and_then(|q| q.page.as_ref()),
        role_result,
    )
}

/// `POST /roles/search`.
pub fn search_roles(
    s: &IdentityState,
    q: Option<&models::RoleSearchQueryRequest>,
) -> Result<models::RoleSearchQueryResult, IdentityProblem> {
    let (items, page) = roles_where(s.roles.values(), q)?;
    Ok(models::RoleSearchQueryResult { page, items })
}

/// `POST /groups/{groupId}/roles/search`: the roles the group is assigned to.
pub fn search_roles_for_group(
    s: &IdentityState,
    group_id: &str,
    q: Option<&models::RoleSearchQueryRequest>,
) -> Result<models::GroupRoleSearchResult, IdentityProblem> {
    require_target(s, MembershipTarget::Group, group_id)?;
    let ids = memberships_of(s, MembershipTarget::Role, EntityType::Group, group_id);
    let (items, page) = roles_where(ids.iter().filter_map(|id| s.roles.get(id)), q)?;
    Ok(models::GroupRoleSearchResult { page, items })
}

/// `POST /tenants/{tenantId}/roles/search`: the roles assigned to the tenant.
pub fn search_roles_for_tenant(
    s: &IdentityState,
    tenant_id: &str,
    q: Option<&models::RoleSearchQueryRequest>,
) -> Result<models::TenantRoleSearchResult, IdentityProblem> {
    require_target(s, MembershipTarget::Tenant, tenant_id)?;
    let ids = members(s, MembershipTarget::Tenant, tenant_id, EntityType::Role);
    let (items, page) = roles_where(ids.iter().filter_map(|id| s.roles.get(id)), q)?;
    Ok(models::TenantRoleSearchResult { page, items })
}

// ---- tenants ----

/// `POST /tenants/search`.
pub fn search_tenants(
    s: &IdentityState,
    q: Option<&models::TenantSearchQueryRequest>,
) -> Result<models::TenantSearchQueryResult, IdentityProblem> {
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
        named_sort_field("tenantId"),
        q.and_then(|q| q.page.as_ref()),
        tenant_result,
    )?;
    Ok(models::TenantSearchQueryResult { page, items })
}

// ---- mapping rules ----

fn rule_matches(r: &MappingRule, f: &models::MappingRuleFilterFields) -> bool {
    f.claim_name.as_ref().is_none_or(|v| *v == r.claim_name)
        && f.claim_value.as_ref().is_none_or(|v| *v == r.claim_value)
        && query::match_string(&f.name, &r.name)
        && query::match_string(&f.mapping_rule_id, &r.mapping_rule_id)
}

fn rule_sort_field(field: &str) -> SortField<MappingRule> {
    match field {
        "mappingRuleId" => SortField::Text(|r| r.mapping_rule_id.clone()),
        "claimName" => SortField::Text(|r| r.claim_name.clone()),
        "claimValue" => SortField::Text(|r| r.claim_value.clone()),
        "name" => SortField::Text(|r| r.name.clone()),
        _ => SortField::OptNum(|_| None),
    }
}

fn rules_where<'a>(
    rows: impl Iterator<Item = &'a MappingRule>,
    q: Option<&models::MappingRuleSearchQueryRequest>,
) -> Result<
    (
        Vec<models::MappingRuleResult>,
        models::SearchQueryPageResponse,
    ),
    IdentityProblem,
> {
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
        rule_sort_field,
        q.and_then(|q| q.page.as_ref()),
        mapping_rule_result,
    )
}

/// `POST /mapping-rules/search`.
pub fn search_mapping_rules(
    s: &IdentityState,
    q: Option<&models::MappingRuleSearchQueryRequest>,
) -> Result<models::MappingRuleSearchQueryResult, IdentityProblem> {
    let (items, page) = rules_where(s.mapping_rules.values(), q)?;
    Ok(models::MappingRuleSearchQueryResult { page, items })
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
) -> Result<models::GroupMappingRuleSearchResult, IdentityProblem> {
    require_target(s, MembershipTarget::Group, id)?;
    let (items, page) = rules_where(member_rules(s, MembershipTarget::Group, id), q)?;
    Ok(models::GroupMappingRuleSearchResult { page, items })
}

/// `POST /roles/{roleId}/mapping-rules/search`.
pub fn search_mapping_rules_for_role(
    s: &IdentityState,
    id: &str,
    q: Option<&models::MappingRuleSearchQueryRequest>,
) -> Result<models::RoleMappingRuleSearchResult, IdentityProblem> {
    require_target(s, MembershipTarget::Role, id)?;
    let (items, page) = rules_where(member_rules(s, MembershipTarget::Role, id), q)?;
    Ok(models::RoleMappingRuleSearchResult { page, items })
}

/// `POST /tenants/{tenantId}/mapping-rules/search`.
pub fn search_mapping_rules_for_tenant(
    s: &IdentityState,
    id: &str,
    q: Option<&models::MappingRuleSearchQueryRequest>,
) -> Result<models::TenantMappingRuleSearchResult, IdentityProblem> {
    require_target(s, MembershipTarget::Tenant, id)?;
    let (items, page) = rules_where(member_rules(s, MembershipTarget::Tenant, id), q)?;
    Ok(models::TenantMappingRuleSearchResult { page, items })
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
        ) -> Result<models::$result, IdentityProblem> {
            require_target(s, MembershipTarget::$target, id)?;
            let sort = sort_of(q.and_then(|q| q.sort.as_ref()), |r: &models::$sort| {
                (r.field.clone(), r.order)
            });
            let ids = members(s, MembershipTarget::$target, id, EntityType::$ty);
            let (items, page) = id_page(ids, &sort, q.and_then(|q| q.page.as_ref()), |$field| {
                models::$item { $field }
            })?;
            Ok(models::$result { page, items })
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
) -> Result<models::RoleUserSearchResult, IdentityProblem> {
    require_target(s, MembershipTarget::Role, id)?;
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
    })?;
    Ok(models::RoleUserSearchResult { page, items })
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

fn authorization_sort_field(field: &str) -> SortField<Authorization> {
    match field {
        "ownerId" => SortField::Text(|a| a.owner_id.clone()),
        "ownerType" => SortField::Text(|a| a.owner_type.as_str().to_string()),
        "resourceId" => SortField::OptText(|a| resource_fields(&a.resource).0),
        "resourcePropertyName" => SortField::OptText(|a| resource_fields(&a.resource).1),
        "resourceType" => SortField::Text(|a| a.resource_type.as_str().to_string()),
        _ => SortField::OptNum(|_| None),
    }
}

/// Searches the authorizations `keep` admits.
pub fn authorizations_where<'a>(
    rows: impl Iterator<Item = &'a Authorization>,
    q: Option<&models::AuthorizationSearchQuery>,
) -> Result<
    (
        Vec<models::AuthorizationResult>,
        models::SearchQueryPageResponse,
    ),
    IdentityProblem,
> {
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
        authorization_sort_field,
        q.and_then(|q| q.page.as_ref()),
        authorization_result,
    )
}

/// `POST /authorizations/search`.
pub fn search_authorizations(
    s: &IdentityState,
    q: Option<&models::AuthorizationSearchQuery>,
) -> Result<models::AuthorizationSearchResult, IdentityProblem> {
    let (items, page) = authorizations_where(s.authorizations.values(), q)?;
    Ok(models::AuthorizationSearchResult { page, items })
}

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::{ProblemKind, identity::Membership};

    use super::*;

    fn named(key: u64, id: &str) -> NamedEntity {
        NamedEntity {
            key,
            id: id.to_string(),
            name: id.to_string(),
            description: String::new(),
        }
    }

    fn user(key: u64, username: &str, name: &str) -> User {
        User {
            key,
            username: username.to_string(),
            name: name.to_string(),
            email: String::new(),
            password_hash: String::new(),
        }
    }

    fn state(members: &[&str]) -> IdentityState {
        let mut s = IdentityState::default();
        s.groups.insert("g".into(), named(1, "g"));
        s.roles.insert("r".into(), named(2, "r"));
        s.tenants.insert("t".into(), named(3, "t"));
        for m in members {
            s.memberships.insert(Membership {
                target: MembershipTarget::Group,
                target_id: "g".into(),
                entity_type: EntityType::User,
                entity_id: m.to_string(),
            });
        }
        s
    }

    fn json<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> T {
        serde_json::from_value(v).expect("decodes")
    }

    fn usernames(r: &models::GroupUserSearchResult) -> Vec<&str> {
        r.items.iter().map(|i| i.username.as_str()).collect()
    }

    fn after(cursor: &Nullable<String>, limit: u16) -> models::GroupUserSearchQueryRequest {
        let Nullable::Present(c) = cursor else {
            panic!("a cursor")
        };
        json(serde_json::json!({"page": {"after": c, "limit": limit}}))
    }

    /// #4718: a boundary user renamed between pages moves the row, not the
    /// position the walk resumes from.
    #[test]
    fn user_walk_survives_a_renamed_boundary_row() {
        let names = |r: &models::UserSearchResult| -> Vec<String> {
            r.items.iter().map(|u| u.username.clone()).collect()
        };
        let cursor = |c: &Nullable<String>| match c {
            Nullable::Present(c) => c.clone(),
            Nullable::Null => panic!("a cursor"),
        };
        for order in ["ASC", "DESC"] {
            for forward in [true, false] {
                let mut s = IdentityState::default();
                for (key, id) in [(1, "a"), (2, "b"), (3, "c"), (4, "d")] {
                    s.users.insert(id.into(), user(key, id, id));
                }
                let read = |s: &IdentityState, page: serde_json::Value| {
                    let q: models::UserSearchQueryRequest = json(serde_json::json!({
                        "sort": [{"field": "name", "order": order}], "page": page
                    }));
                    search_users(s, Some(&q)).expect("a page")
                };
                let first = read(&s, serde_json::json!({"limit": 2}));
                let end = cursor(&first.page.end_cursor);
                let second = read(&s, serde_json::json!({"limit": 2, "after": end}));
                let start = cursor(&second.page.start_cursor);
                let (boundary, want, page) = if forward {
                    let page = serde_json::json!({"limit": 4, "after": end});
                    (names(&first)[1].clone(), names(&second), page)
                } else {
                    let page = serde_json::json!({"limit": 4, "before": start});
                    (names(&second)[0].clone(), names(&first), page)
                };
                let name = if forward == (order == "ASC") {
                    "z"
                } else {
                    "0"
                };
                s.users.get_mut(&boundary).expect("the user").name = name.into();
                let mut got = names(&read(&s, page));
                got.retain(|u| *u != boundary);
                assert_eq!(got, want, "{order} forward {forward}");
            }
        }
    }

    /// A member-id cursor names the member, not its rank: removing an
    /// earlier member between pages neither skips nor repeats one.
    #[test]
    fn member_cursor_survives_membership_changes() {
        let first: models::GroupUserSearchQueryRequest =
            json(serde_json::json!({"page": {"limit": 2}}));
        let s = state(&["b", "c", "d"]);
        let p1 = search_users_for_group(&s, "g", Some(&first)).expect("found");
        assert_eq!(usernames(&p1), ["b", "c"]);
        let p2 = search_users_for_group(
            &state(&["c", "d"]),
            "g",
            Some(&after(&p1.page.end_cursor, 2)),
        )
        .expect("found");
        assert_eq!(usernames(&p2), ["d"]);
        let p2 = search_users_for_group(
            &state(&["a", "b", "c", "d"]),
            "g",
            Some(&after(&p1.page.end_cursor, 2)),
        )
        .expect("found");
        assert_eq!(usernames(&p2), ["d"]);
        // The cursor's member itself gone: resume after where it was.
        let p2 = search_users_for_group(
            &state(&["b", "d"]),
            "g",
            Some(&after(&p1.page.end_cursor, 2)),
        )
        .expect("found");
        assert_eq!(usernames(&p2), ["d"]);
        // Descending order resumes the other way; backward pages precede.
        let desc: models::GroupUserSearchQueryRequest = json(serde_json::json!({
            "sort": [{"field": "username", "order": "DESC"}], "page": {"limit": 1}
        }));
        let d1 = search_users_for_group(&s, "g", Some(&desc)).expect("found");
        assert_eq!(usernames(&d1), ["d"]);
        let Nullable::Present(c) = &d1.page.end_cursor else {
            panic!("a cursor")
        };
        let d2: models::GroupUserSearchQueryRequest = json(serde_json::json!({
            "sort": [{"field": "username", "order": "DESC"}], "page": {"after": c, "limit": 5}
        }));
        assert_eq!(
            usernames(&search_users_for_group(&s, "g", Some(&d2)).expect("found")),
            ["c", "b"]
        );
        let back: models::GroupUserSearchQueryRequest =
            json(serde_json::json!({"page": {"before": c, "limit": 5}}));
        assert_eq!(
            usernames(&search_users_for_group(&s, "g", Some(&back)).expect("found")),
            ["b", "c"]
        );
    }

    #[test]
    fn member_cursor_round_trips_any_id() {
        for id in ["", "a", "ab", "abc", "alice@example.com", "ünï"] {
            let c = encode_id_cursor(id);
            assert!(!c.contains('=') && c.len().is_multiple_of(4), "{c}");
            assert_eq!(decode_id_cursor(&c).as_deref(), Some(id));
        }
        assert_eq!(decode_id_cursor("!!!!"), None);
    }

    /// An undecodable member / entity cursor is a 400 (InvalidArgument), never
    /// the first page.
    #[test]
    fn an_invalid_cursor_is_rejected_not_reset() {
        let s = state(&["a", "b"]);
        for dir in ["after", "before"] {
            let q: models::GroupUserSearchQueryRequest =
                json(serde_json::json!({"page": {dir: "!!!!", "limit": 5}}));
            let r = search_users_for_group(&s, "g", Some(&q));
            assert_eq!(
                r.map_err(|p| p.kind),
                Err(ProblemKind::InvalidArgument),
                "{dir}"
            );
            let q: models::GroupSearchQueryRequest =
                json(serde_json::json!({"page": {dir: "not base64!!", "limit": 5}}));
            let r = search_groups(&s, Some(&q));
            assert_eq!(
                r.map_err(|p| p.kind),
                Err(ProblemKind::InvalidArgument),
                "{dir}"
            );
        }
    }

    /// Every member search answers 404 for a missing parent.
    #[test]
    fn member_searches_of_a_missing_parent_are_not_found() {
        let s = state(&[]);
        let nf = |r: Result<(), IdentityProblem>| {
            assert_eq!(r.map_err(|p| p.kind), Err(ProblemKind::NotFound));
        };
        nf(search_users_for_group(&s, "x", None).map(drop));
        nf(search_clients_for_group(&s, "x", None).map(drop));
        nf(search_roles_for_group(&s, "x", None).map(drop));
        nf(search_mapping_rules_for_group(&s, "x", None).map(drop));
        nf(search_users_for_role(&s, "x", None).map(drop));
        nf(search_clients_for_role(&s, "x", None).map(drop));
        nf(search_groups_for_role(&s, "x", None).map(drop));
        nf(search_mapping_rules_for_role(&s, "x", None).map(drop));
        nf(search_users_for_tenant(&s, "x", None).map(drop));
        nf(search_clients_for_tenant(&s, "x", None).map(drop));
        nf(search_group_ids_for_tenant(&s, "x", None).map(drop));
        nf(search_roles_for_tenant(&s, "x", None).map(drop));
        nf(search_mapping_rules_for_tenant(&s, "x", None).map(drop));
        assert!(search_users_for_group(&s, "g", None).is_ok());
        assert!(search_users_for_role(&s, "r", None).is_ok());
        assert!(search_users_for_tenant(&s, "t", None).is_ok());
    }

    /// An unset name or email is absent, as a get returns it (`null`).
    #[test]
    fn unset_user_fields_do_not_exist() {
        let mut s = IdentityState::default();
        s.users.insert("anon".into(), user(1, "anon", ""));
        s.users.insert("named".into(), user(2, "named", "Named"));
        let found = |filter: serde_json::Value| -> Vec<String> {
            let q: models::UserSearchQueryRequest = json(serde_json::json!({"filter": filter}));
            search_users(&s, Some(&q))
                .unwrap()
                .items
                .into_iter()
                .map(|u| u.username)
                .collect()
        };
        assert_eq!(
            found(serde_json::json!({"name": {"$exists": false}})),
            ["anon"]
        );
        assert_eq!(
            found(serde_json::json!({"name": {"$exists": true}})),
            ["named"]
        );
        assert_eq!(
            found(serde_json::json!({"email": {"$exists": true}})),
            Vec::<String>::new()
        );
        assert_eq!(
            found(serde_json::json!({"email": {"$exists": false}})),
            ["anon", "named"]
        );
    }
}
