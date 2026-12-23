//! `decisions` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

use readstore::query::resources::decisions::{DECISION_DEFINITIONS, DECISION_REQUIREMENTS};
use readstore::query::{self as layer, Op, Predicate, QuerySpec, ReadOptions, RowBudget, Value};

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

/// Phase-1 row budget of a decisions search: every declared filter is
/// pushed down to SQL (no residual), so phase 1 reads `limit + 1` rows; the
/// budget only guards against a defect, never a legitimate page.
const DECISION_ROW_BUDGET: usize = 100_000;

/// One `Eq` predicate on an integer field.
fn eq_int(field: &str, v: i64) -> Predicate {
    Predicate::new(field, Op::Eq, vec![Value::Int(v)])
}

/// One `Eq` predicate on a text field.
fn eq_text(field: &str, v: &str) -> Predicate {
    Predicate::new(field, Op::Eq, vec![Value::Text(v.to_string())])
}

/// A REST key filter (`"123"`) as an integer predicate, or `None` when the
/// string is no key — it then matches no row (the in-memory path compares
/// strings, so an unparseable key matches nothing there either).
fn eq_key(field: &str, want: &str) -> Option<Predicate> {
    let k: u64 = want.parse().ok()?;
    if k.to_string() != want {
        return None;
    }
    // Engine keys are `u64` stored as `i64` (the bit pattern): a high-bit
    // key is a negative column value, never "no key".
    Some(eq_int(field, k as i64))
}

/// The SQL page of a decisions search, or `None` when the request needs the
/// in-memory path (follows the wait-states precedent, #3756):
///
/// * the query layer serves the default (key) order, a first page or a
///   forward (`after`) cursor page, as a keyset read of `limit + 1` keys;
/// * a requested sort, a backward cursor or an offset page falls back to the
///   in-memory path, which also reports the exact total.
///
/// On the SQL path `totalItems` is the lower bound seen (`page + 1` when more
/// rows follow), flagged by `hasMoreTotalItems`, since an exact count would
/// need the scan this path avoids.
pub(crate) struct LayerPage {
    pub keys: Vec<u64>,
    pub response: models::SearchQueryPageResponse,
}

pub(crate) enum LayerRead {
    /// Served by the query layer.
    Page(LayerPage),
    /// The request needs the in-memory path.
    Fallback,
    /// A malformed cursor (400).
    BadCursor(query::InvalidCursor),
    /// The read failed (500).
    Failed,
}

impl ServerImpl {
    fn decisions_layer_page(
        &self,
        route: &str,
        resource: &layer::ResourceDecl,
        key_field: &str,
        predicates: Option<Vec<Predicate>>,
        sort_requested: bool,
        page: Option<&models::SearchQueryPageRequest>,
    ) -> LayerRead {
        // Exactly one owned shard: definitions are replicated to every
        // shard, so with several the per-shard pages would need the
        // latest-version-per-id reconciliation the loaders do before
        // filtering; a shard-less observer reads its definition mirror,
        // which `select_keys` does not consult. Both take the in-memory
        // path, which does both.
        if sort_requested || self.store.shard_count() != 1 {
            return LayerRead::Fallback;
        }
        let (after, limit) = match query::keyset_window::<u64>(page) {
            Ok(Some(w)) => w,
            Ok(None) => return LayerRead::Fallback,
            Err(e) => return LayerRead::BadCursor(e),
        };
        // A filter that can match no row (a non-key key, a non-default
        // tenant, `isLatestVersion: false`) answers an empty page — unless an
        // `after` cursor was given: no row can match, so the cursor's row is
        // gone, and `query::paginate` rejects a missing cursor (one policy on
        // every path).
        let Some(predicates) = predicates else {
            if after.is_some() {
                return LayerRead::BadCursor(query::InvalidCursor { field: "after" });
            }
            return LayerRead::Page(LayerPage {
                keys: Vec::new(),
                response: query::page_response::<u64>(0, None, None),
            });
        };
        let opts = ReadOptions {
            budget: RowBudget(DECISION_ROW_BUDGET),
            explain: false,
        };
        // Engine keys are `u64` stored as `i64`: keep the bit pattern.
        let cursor = after.map(|k| layer::Cursor {
            sort_values: vec![Value::Int(k as i64)],
            key: k as i64,
        });
        // One missing-cursor policy on every path (`query::paginate`): a
        // well-formed cursor whose row no longer matches the search (e.g.
        // replaced by a redeployment) is rejected, never resumed from.
        if let Some(c) = &cursor {
            let mut probe = predicates.clone();
            probe.push(Predicate::new(key_field, Op::Eq, vec![Value::Int(c.key)]));
            let spec = QuerySpec {
                predicates: probe,
                sort: Vec::new(),
                cursor: None,
                direction: layer::PageDirection::After,
                limit: 1,
            };
            match self
                .store
                .select_keys(resource, &spec, opts, &mut |_, _, _| Ok(true))
            {
                Ok((page, _)) if page.items.is_empty() => {
                    return LayerRead::BadCursor(query::InvalidCursor { field: "after" });
                }
                Ok(_) => {}
                Err(_) => return LayerRead::Failed,
            }
        }
        let spec = QuerySpec {
            predicates,
            sort: Vec::new(),
            cursor,
            direction: layer::PageDirection::After,
            limit,
        };
        let started = std::time::Instant::now();
        let Ok((page, stats)) = self
            .store
            .select_keys(resource, &spec, opts, &mut |_, _, _| Ok(true))
        else {
            return LayerRead::Failed;
        };
        crate::search::observe_query(route, &stats, started.elapsed());
        let keys: Vec<u64> = page.items.iter().map(|k| *k as u64).collect();
        let seen = i64::try_from(keys.len()).unwrap_or(i64::MAX);
        let mut response = query::page_response(
            seen.saturating_add(i64::from(page.has_more)),
            keys.first().copied(),
            keys.last().copied(),
        );
        response.has_more_total_items = page.has_more || after.is_some();
        LayerRead::Page(LayerPage { keys, response })
    }
}

/// The decision-definition filter as query-layer predicates; `None` when it
/// matches no row.
pub(crate) fn decision_definition_predicates(
    f: Option<&models::DecisionDefinitionFilter>,
) -> Option<Vec<Predicate>> {
    let mut p = Vec::new();
    let Some(f) = f else {
        return Some(p);
    };
    // The read model keeps only the latest version per decision, so
    // `isLatestVersion=true` matches all rows and `false` matches none.
    if f.is_latest_version == Some(false) {
        return None;
    }
    if f.tenant_id.as_ref().is_some_and(|t| t != "<default>") {
        return None;
    }
    if let Some(v) = &f.decision_definition_id {
        p.push(eq_text("decisionDefinitionId", v));
    }
    if let Some(v) = &f.name {
        p.push(eq_text("name", v));
    }
    if let Some(v) = f.version {
        p.push(eq_int("version", i64::from(v)));
    }
    if let Some(v) = &f.decision_requirements_id {
        p.push(eq_text("decisionRequirementsId", v));
    }
    if let Some(v) = &f.decision_definition_key {
        p.push(eq_key("decisionDefinitionKey", &v.0)?);
    }
    if let Some(v) = &f.decision_requirements_key {
        p.push(eq_key("decisionRequirementsKey", &v.0)?);
    }
    if let Some(v) = &f.decision_requirements_name {
        p.push(eq_text("decisionRequirementsName", v));
    }
    if let Some(v) = f.decision_requirements_version {
        p.push(eq_int("decisionRequirementsVersion", i64::from(v)));
    }
    Some(p)
}

/// The decision-requirements filter as query-layer predicates; `None` when
/// it matches no row.
pub(crate) fn decision_requirements_predicates(
    f: Option<&models::DecisionRequirementsFilter>,
) -> Option<Vec<Predicate>> {
    let mut p = Vec::new();
    let Some(f) = f else {
        return Some(p);
    };
    if f.tenant_id.as_ref().is_some_and(|t| t != "<default>") {
        return None;
    }
    if let Some(v) = &f.decision_requirements_name {
        p.push(eq_text("decisionRequirementsName", v));
    }
    if let Some(v) = &f.decision_requirements_id {
        p.push(eq_text("decisionRequirementsId", v));
    }
    if let Some(v) = &f.decision_requirements_key {
        p.push(eq_key("decisionRequirementsKey", &v.0)?);
    }
    if let Some(v) = f.version {
        p.push(eq_int("version", i64::from(v)));
    }
    if let Some(v) = &f.resource_name {
        p.push(eq_text("resourceName", v));
    }
    Some(p)
}

impl ServerImpl {
    /// Searches decision instances in the read model, applying the filter algebra,
    /// multi-field sort, and pagination shared by the other `search*` endpoints.
    pub(crate) async fn search_decision_instances_impl(
        &self,
        body: &Option<models::DecisionInstanceSearchQuery>,
    ) -> Result<apis::decision_instance::SearchDecisionInstancesResponse, ()> {
        use apis::decision_instance::SearchDecisionInstancesResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        // #2704: only instances of decisions the caller may read, inside the
        // match so totals and pages count only visible rows.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::DecisionInstance)
            .await;
        let rows = self.store.decision_instances();

        let mut matched: Vec<&readstore::DecisionInstanceRow> = rows
            .iter()
            .filter(|row| visible.admits(&row.decision_id))
            .filter(|row| filter.is_none_or(|f| decision_instance_matches(f, row)))
            .collect();

        // A unique cursor key for stable sort tiebreak + cursors. The decision
        // count within one evaluation is unbounded, so a synthetic
        // `decision_evaluation_key * 1000 + idx` collided (the 1,001st row of
        // evaluation `k` shared a key with the first row of evaluation `k + 1`),
        // breaking `paginate`'s unique-key requirement. The composite
        // `(decision_evaluation_key, idx)` is unique per row however large an
        // evaluation grows (#1305 review).
        let entity_key = |row: &readstore::DecisionInstanceRow| -> (u64, u64) {
            (row.decision_evaluation_key, row.idx as u64)
        };

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::DecisionInstanceSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        query::sort_items(
            &mut matched,
            &sort,
            |row, field| match field {
                "evaluationDate" => query::SortVal::Num(row.evaluation_date_ms as i128),
                "decisionDefinitionId" => query::SortVal::Str(row.decision_id.clone()),
                "decisionDefinitionName" => query::SortVal::Str(row.decision_name.clone()),
                "decisionDefinitionKey" => query::SortVal::Num(row.decision_key as i128),
                "decisionDefinitionVersion" => query::SortVal::Num(row.version as i128),
                "decisionDefinitionType" => query::SortVal::Str(row.decision_type.clone()),
                "processInstanceKey" => query::SortVal::Num(row.instance_key as i128),
                "state" => query::SortVal::Str(row.state.clone()),
                "tenantId" => query::SortVal::Str(row.tenant_id.clone()),
                "decisionEvaluationInstanceKey" => {
                    query::SortVal::Str(row.eval_instance_key.clone())
                }
                "businessId" => query::opt_str_sort_val(row.business_id.as_deref()),
                "decisionEvaluationKey" => query::SortVal::Num(row.decision_evaluation_key as i128),
                "elementInstanceKey" => query::SortVal::Num(row.element_instance_key as i128),
                "evaluationFailure" => query::opt_str_sort_val(row.evaluation_failure.as_deref()),
                "processDefinitionKey" => query::key_sort_val(&row.process_definition_key),
                "rootDecisionDefinitionKey" => query::SortVal::Num(row.root_decision_key as i128),
                // Default (key) sort: by evaluation key, then the within-
                // evaluation index via the composite tiebreak below.
                _ => query::SortVal::Num(row.decision_evaluation_key as i128),
            },
            |row| entity_key(row),
        );

        let sorted: Vec<((u64, u64), &readstore::DecisionInstanceRow)> = matched
            .into_iter()
            .map(|row| (entity_key(row), row))
            .collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );
        let items: Vec<models::DecisionInstanceResult> = page
            .items
            .into_iter()
            .map(decision_instance_result)
            .collect();

        Ok(Resp::Status200_TheDecisionInstanceSearchResult(
            models::DecisionInstanceSearchQueryResult::new(page.response, items),
        ))
    }

    pub(crate) async fn search_decision_definitions_impl(
        &self,
        body: &Option<models::DecisionDefinitionSearchQuery>,
    ) -> Result<apis::decision_definition::SearchDecisionDefinitionsResponse, ()> {
        use apis::decision_definition::SearchDecisionDefinitionsResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let sort_requested = body
            .as_ref()
            .and_then(|q| q.sort.as_ref())
            .is_some_and(|s| !s.is_empty());
        // #2704: a caller restricted to some decisions is answered by the
        // in-memory path with the restriction inside the match.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::DecisionDefinition)
            .await;
        let layer = if visible.is_all() {
            self.decisions_layer_page(
                "searchDecisionDefinitions",
                &DECISION_DEFINITIONS,
                "decisionDefinitionKey",
                decision_definition_predicates(filter),
                sort_requested,
                body.as_ref().and_then(|q| q.page.as_ref()),
            )
        } else {
            LayerRead::Fallback
        };
        match layer {
            LayerRead::Page(page) => {
                // Phase 2: wide rows for the returned page only.
                // A key replaced by a concurrent redeployment between the
                // phases would silently drop a row while the cursor and
                // total stay: re-answer the whole page in memory instead.
                let rows: Option<Vec<_>> = page
                    .keys
                    .iter()
                    .map(|k| self.store.decision_definition_by_key(*k))
                    .collect();
                if let Some(rows) = rows {
                    let items = rows.iter().map(decision_definition_result).collect();
                    return Ok(Resp::Status200_TheDecisionDefinitionSearchResult(
                        models::DecisionDefinitionSearchQueryResult::new(page.response, items),
                    ));
                }
            }
            LayerRead::BadCursor(e) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    crate::invalid_cursor_problem(&e),
                ));
            }
            LayerRead::Failed => return Err(()),
            LayerRead::Fallback => {}
        }
        // In-memory path: a requested sort, a backward cursor or an offset.
        let rows = self.store.decision_definitions();

        let mut matched: Vec<&readstore::DecisionDefinitionRow> = rows
            .iter()
            .filter(|row| visible.admits(&row.decision_id))
            .filter(|row| match filter {
                None => true,
                Some(f) => {
                    // The read model keeps only the latest version per decision, so
                    // `isLatestVersion=true` matches all rows and `false` matches none.
                    f.is_latest_version.is_none_or(|want| want)
                        && f.decision_definition_id
                            .as_ref()
                            .is_none_or(|want| want == &row.decision_id)
                        && f.name.as_ref().is_none_or(|want| want == &row.name)
                        && f.version.is_none_or(|want| want == row.version)
                        && f.decision_requirements_id
                            .as_ref()
                            .is_none_or(|want| want == &row.decision_requirements_id)
                        && f.tenant_id.as_ref().is_none_or(|want| want == "<default>")
                        && f.decision_definition_key
                            .as_ref()
                            .is_none_or(|want| want.0 == row.decision_key.to_string())
                        && f.decision_requirements_key
                            .as_ref()
                            .is_none_or(|want| want.0 == row.decision_requirements_key.to_string())
                        && f.decision_requirements_name
                            .as_ref()
                            .is_none_or(|want| want == &row.decision_requirements_name)
                        && f.decision_requirements_version
                            .is_none_or(|want| want == row.decision_requirements_version)
                }
            })
            .collect();

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::DecisionDefinitionSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        query::sort_items(
            &mut matched,
            &sort,
            |row, field| match field {
                "decisionDefinitionId" => query::SortVal::Str(row.decision_id.clone()),
                "decisionDefinitionKey" => query::SortVal::Num(row.decision_key as i128),
                "name" => query::SortVal::Str(row.name.clone()),
                "version" => query::SortVal::Num(row.version as i128),
                "decisionRequirementsId" => {
                    query::SortVal::Str(row.decision_requirements_id.clone())
                }
                "decisionRequirementsKey" => {
                    query::SortVal::Num(row.decision_requirements_key as i128)
                }
                "decisionRequirementsName" => {
                    query::SortVal::Str(row.decision_requirements_name.clone())
                }
                "decisionRequirementsVersion" => {
                    query::SortVal::Num(row.decision_requirements_version as i128)
                }
                "tenantId" => query::SortVal::Str("<default>".to_string()),
                _ => query::SortVal::Num(row.decision_key as i128),
            },
            |row| row.decision_key,
        );

        let sorted: Vec<(u64, &readstore::DecisionDefinitionRow)> = matched
            .into_iter()
            .map(|row| (row.decision_key, row))
            .collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );
        let items: Vec<models::DecisionDefinitionResult> = page
            .items
            .into_iter()
            .map(decision_definition_result)
            .collect();

        Ok(Resp::Status200_TheDecisionDefinitionSearchResult(
            models::DecisionDefinitionSearchQueryResult::new(page.response, items),
        ))
    }

    pub(crate) async fn search_decision_requirements_impl(
        &self,
        body: &Option<models::DecisionRequirementsSearchQuery>,
    ) -> Result<apis::decision_requirements::SearchDecisionRequirementsResponse, ()> {
        use apis::decision_requirements::SearchDecisionRequirementsResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let sort_requested = body
            .as_ref()
            .and_then(|q| q.sort.as_ref())
            .is_some_and(|s| !s.is_empty());
        match self.decisions_layer_page(
            "searchDecisionRequirements",
            &DECISION_REQUIREMENTS,
            "decisionRequirementsKey",
            decision_requirements_predicates(filter),
            sort_requested,
            body.as_ref().and_then(|q| q.page.as_ref()),
        ) {
            LayerRead::Page(page) => {
                // Phase 2: wide rows for the returned page only.
                // A key replaced by a concurrent redeployment between the
                // phases would silently drop a row while the cursor and
                // total stay: re-answer the whole page in memory instead.
                let rows: Option<Vec<_>> = page
                    .keys
                    .iter()
                    .map(|k| self.store.decision_requirements_by_key(*k))
                    .collect();
                if let Some(rows) = rows {
                    let items = rows.iter().map(decision_requirements_result).collect();
                    return Ok(Resp::Status200_TheDecisionRequirementsSearchResult(
                        models::DecisionRequirementsSearchQueryResult::new(page.response, items),
                    ));
                }
            }
            LayerRead::BadCursor(e) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    crate::invalid_cursor_problem(&e),
                ));
            }
            LayerRead::Failed => return Err(()),
            LayerRead::Fallback => {}
        }
        // In-memory path: a requested sort, a backward cursor or an offset.
        let rows = self.store.decision_requirements();

        let mut matched: Vec<&readstore::DecisionRequirementsRow> = rows
            .iter()
            .filter(|row| match filter {
                None => true,
                Some(f) => {
                    f.decision_requirements_name
                        .as_ref()
                        .is_none_or(|want| want == &row.name)
                        && f.decision_requirements_id
                            .as_ref()
                            .is_none_or(|want| want == &row.drg_id)
                        && f.decision_requirements_key
                            .as_ref()
                            .is_none_or(|want| want.0 == row.drg_key.to_string())
                        && f.version.is_none_or(|want| want == row.version)
                        && f.tenant_id.as_ref().is_none_or(|want| want == "<default>")
                        && f.resource_name
                            .as_ref()
                            .is_none_or(|want| want == &row.resource_name)
                }
            })
            .collect();

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::DecisionRequirementsSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        query::sort_items(
            &mut matched,
            &sort,
            |row, field| match field {
                "decisionRequirementsId" => query::SortVal::Str(row.drg_id.clone()),
                "decisionRequirementsKey" => query::SortVal::Num(row.drg_key as i128),
                "decisionRequirementsName" => query::SortVal::Str(row.name.clone()),
                "version" => query::SortVal::Num(row.version as i128),
                "resourceName" => query::SortVal::Str(row.resource_name.clone()),
                "tenantId" => query::SortVal::Str("<default>".to_string()),
                _ => query::SortVal::Num(row.drg_key as i128),
            },
            |row| row.drg_key,
        );

        let sorted: Vec<(u64, &readstore::DecisionRequirementsRow)> =
            matched.into_iter().map(|row| (row.drg_key, row)).collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );
        let items: Vec<models::DecisionRequirementsResult> = page
            .items
            .into_iter()
            .map(decision_requirements_result)
            .collect();

        Ok(Resp::Status200_TheDecisionRequirementsSearchResult(
            models::DecisionRequirementsSearchQueryResult::new(page.response, items),
        ))
    }
}

#[cfg(test)]
#[path = "../decisions_search_tests.rs"]
mod tests;
