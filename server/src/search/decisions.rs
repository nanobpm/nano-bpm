//! `decisions` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

use readstore::query::resources::decisions::{
    DECISION_DEFINITIONS, DECISION_INSTANCES, DECISION_REQUIREMENTS,
};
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

/// The most rows the in-memory fallback of a decisions search sorts and
/// pages (#4310): it reads only the rows its filter selects, through the
/// query layer, and answers 400 when more match — the job search's bound
/// ([`crate::search::jobs::FALLBACK_MAX_ROWS`]), one policy for both.
pub(crate) const DECISION_FALLBACK_MAX_ROWS: usize = crate::search::jobs::FALLBACK_MAX_ROWS;

/// The fallback's matched rows, or the reason it answers without a page.
enum FallbackRows<T> {
    Rows(Vec<T>),
    /// More than [`DECISION_FALLBACK_MAX_ROWS`] rows match (400).
    TooMany,
    /// The filter's evaluation exhausted the read's row budget before it
    /// finished, however few rows match (400: a narrower filter, not a
    /// storage failure).
    BudgetExceeded(usize),
    /// The read failed (500).
    Failed,
}

/// The rows a fallback read returned, as [`FallbackRows`].
fn fallback_rows<T>(
    read: Result<(Vec<T>, bool), readstore::query::ReadModelError>,
) -> FallbackRows<T> {
    match read {
        Ok((_, true)) => FallbackRows::TooMany,
        Ok((rows, false)) => FallbackRows::Rows(rows),
        Err(readstore::query::ReadModelError::RowBudgetExceeded { budget }) => {
            FallbackRows::BudgetExceeded(budget)
        }
        Err(_) => FallbackRows::Failed,
    }
}

/// The rows of a bounded fallback read of `what` (plural), or why it answers
/// none: `Some(detail)` is a 400 (a narrower filter is needed), `None` a 500.
pub(super) fn bounded_rows<T>(
    read: Result<(Vec<T>, bool), readstore::query::ReadModelError>,
    what: &str,
) -> Result<Vec<T>, Option<String>> {
    match fallback_rows(read) {
        FallbackRows::Rows(rows) => Ok(rows),
        FallbackRows::TooMany => Err(Some(too_many_rows_detail(what))),
        FallbackRows::BudgetExceeded(budget) => Err(Some(budget_exceeded_detail(what, budget))),
        FallbackRows::Failed => Err(None),
    }
}

/// A restricted caller who may read no decision: the fallback answers an
/// empty page without reading (#4310).
fn scope_is_empty(scope: &nanobpmn_engine_core::identity::read_scope::ReadScope) -> bool {
    matches!(scope, nanobpmn_engine_core::identity::read_scope::ReadScope::Only(ids) if ids.is_empty())
}

/// The 400 detail when a fallback matches more rows than it may sort, or
/// reaches its scan bound before it finishes (the read reports both as
/// truncated, so the detail must not claim the match count alone).
fn too_many_rows_detail(what: &str) -> String {
    format!(
        "this {what} search matches more than {DECISION_FALLBACK_MAX_ROWS} rows or reaches its \
         scan bound; sorting or offset-paging it needs a narrower filter (the default order \
         with cursor paging pages any number)"
    )
}

/// The 400 detail when a fallback's filter exhausts the read's row budget.
fn budget_exceeded_detail(what: &str, budget: usize) -> String {
    format!(
        "this {what} search reads more than {budget} rows to evaluate its filter; narrow the \
         filter"
    )
}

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
        let mut opts = ReadOptions {
            budget: RowBudget(DECISION_ROW_BUDGET),
            explain: false,
            split: None,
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
                Ok((_, cost)) => opts.charge(&cost),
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

/// The decision-instance filter as query-layer predicates (#3871):
/// `Ok(None)` when it matches no row, `Err(())` when it uses an advanced
/// (operator) form the handler leaves to the in-memory path. Every pushed
/// predicate is the exact equality `decision_instance_matches` applies.
pub(crate) fn decision_instance_predicates(
    f: Option<&models::DecisionInstanceFilter>,
) -> Result<Option<Vec<Predicate>>, ()> {
    instance_predicates(f, false)
}

/// The predicates of [`decision_instance_predicates`] for the forms SQL
/// expresses, the advanced forms dropped (#4310): a superset of the
/// filter's rows, which the fallback's residual matcher then narrows, so a
/// filter mixing an exact key with an advanced date still reads one row.
pub(crate) fn decision_instance_pushdown(
    f: Option<&models::DecisionInstanceFilter>,
) -> Option<Vec<Predicate>> {
    instance_predicates(f, true).unwrap_or(None)
}

/// [`decision_instance_predicates`]; with `partial`, an advanced form is
/// skipped (left to the residual matcher) instead of `Err(())`.
fn instance_predicates(
    f: Option<&models::DecisionInstanceFilter>,
    partial: bool,
) -> Result<Option<Vec<Predicate>>, ()> {
    let mut p = Vec::new();
    let Some(f) = f else {
        return Ok(Some(p));
    };
    // `None` from a key filter: no row can match.
    macro_rules! key {
        ($field:literal, $v:expr) => {
            match eq_key($field, $v) {
                Some(pred) => p.push(pred),
                None => return Ok(None),
            }
        };
    }
    use models::DecisionDefinitionKeyFilterProperty as DefKey;
    use models::DecisionEvaluationInstanceKeyFilterProperty as EvalInstance;
    use models::DecisionInstanceStateFilterProperty as State;
    use models::DecisionRequirementsKeyFilterProperty as DrgKey;
    use models::ElementInstanceKeyFilterProperty as ElementKey;
    match &f.decision_evaluation_instance_key {
        None => {}
        Some(EvalInstance::String(v)) => p.push(eq_text("decisionEvaluationInstanceKey", v)),
        Some(_) if partial => {}
        Some(_) => return Err(()),
    }
    match &f.state {
        None => {}
        Some(State::DecisionInstanceStateEnum(e)) => p.push(eq_text("state", &e.to_string())),
        Some(_) if partial => {}
        Some(_) => return Err(()),
    }
    if let Some(v) = &f.evaluation_failure {
        p.push(eq_text("evaluationFailure", v));
    }
    match &f.evaluation_date {
        None => {}
        Some(models::DateTimeFilterProperty::DateTimeUtc(dt)) => {
            p.push(eq_int("evaluationDate", dt.timestamp_millis()));
        }
        Some(_) if partial => {}
        Some(_) => return Err(()),
    }
    if let Some(v) = &f.decision_definition_id {
        p.push(eq_text("decisionDefinitionId", v));
    }
    if let Some(v) = &f.decision_definition_name {
        p.push(eq_text("decisionDefinitionName", v));
    }
    if let Some(v) = f.decision_definition_version {
        p.push(eq_int("decisionDefinitionVersion", i64::from(v)));
    }
    if let Some(v) = &f.decision_definition_type {
        p.push(eq_text("decisionDefinitionType", &v.to_string()));
    }
    if let Some(v) = &f.tenant_id {
        p.push(eq_text("tenantId", v));
    }
    if let Some(v) = &f.decision_evaluation_key {
        key!("decisionEvaluationKey", &v.0);
    }
    // Stored as the decimal string the in-memory path compares with.
    if let Some(v) = &f.process_definition_key {
        p.push(eq_text("processDefinitionKey", &v.0));
    }
    if let Some(v) = &f.process_instance_key {
        key!("processInstanceKey", &v.0);
    }
    match &f.business_id {
        None => {}
        Some(models::StringFilterProperty::String(v)) => p.push(eq_text("businessId", v)),
        Some(_) if partial => {}
        Some(_) => return Err(()),
    }
    match &f.decision_definition_key {
        None => {}
        Some(DefKey::DecisionDefinitionKey(k)) => key!("decisionDefinitionKey", &k.0),
        Some(_) if partial => {}
        Some(_) => return Err(()),
    }
    match &f.element_instance_key {
        None => {}
        Some(ElementKey::ElementInstanceKey(k)) => key!("elementInstanceKey", &k.0),
        Some(_) if partial => {}
        Some(_) => return Err(()),
    }
    match &f.root_decision_definition_key {
        None => {}
        Some(DefKey::DecisionDefinitionKey(k)) => key!("rootDecisionDefinitionKey", &k.0),
        Some(_) if partial => {}
        Some(_) => return Err(()),
    }
    match &f.decision_requirements_key {
        None => {}
        Some(DrgKey::DecisionRequirementsKey(k)) => key!("decisionRequirementsKey", &k.0),
        Some(_) if partial => {}
        Some(_) => return Err(()),
    }
    Ok(Some(p))
}

/// A decision instance's page cursor key: `(decision_evaluation_key, idx)`,
/// unique on every node however many shards it owns. Both paths encode it,
/// so a cursor from one resumes on the other.
fn decision_instance_cursor(row: &readstore::DecisionInstanceRow) -> (u64, u64) {
    (row.decision_evaluation_key, row.idx as u64)
}

/// The outcome of [`ServerImpl::decision_instances_layer_page`].
enum InstanceLayerRead {
    /// Served by the query layer: the page's rows and its envelope.
    Page(
        Vec<readstore::DecisionInstanceRow>,
        models::SearchQueryPageResponse,
    ),
    /// The request needs the in-memory path.
    Fallback,
    /// A malformed or vanished cursor (400).
    BadCursor(query::InvalidCursor),
    /// The read failed (500).
    Failed,
}

impl ServerImpl {
    /// The query-layer page of a decision-instance search (#3871), on the
    /// [`decisions_layer_page`](Self::decisions_layer_page) policy: the
    /// default (key) order on a single-shard node, as a first page or an
    /// `after` page; anything else (a sort, a backward cursor, an offset, an
    /// advanced filter form, several shards) falls back to the in-memory
    /// path. The layer pages by the store-minted `decision_instance_key`;
    /// the wire cursor stays `(decision_evaluation_key, idx)`.
    fn decision_instances_layer_page(
        &self,
        filter: Option<&models::DecisionInstanceFilter>,
        sort_requested: bool,
        page: Option<&models::SearchQueryPageRequest>,
    ) -> InstanceLayerRead {
        const ROUTE: &str = "searchDecisionInstances";
        // `decision_instance_key` is minted per store: unique, and in the
        // in-memory default order, only within one shard.
        if sort_requested || self.store.shard_count() != 1 {
            return InstanceLayerRead::Fallback;
        }
        let Ok(predicates) = decision_instance_predicates(filter) else {
            return InstanceLayerRead::Fallback;
        };
        let (after, limit) = match query::keyset_window::<(u64, u64)>(page) {
            Ok(Some(w)) => w,
            Ok(None) => return InstanceLayerRead::Fallback,
            Err(e) => return InstanceLayerRead::BadCursor(e),
        };
        let bad_after = || InstanceLayerRead::BadCursor(query::InvalidCursor { field: "after" });
        let Some(predicates) = predicates else {
            if after.is_some() {
                return bad_after();
            }
            return InstanceLayerRead::Page(
                Vec::new(),
                query::page_response::<(u64, u64)>(0, None, None),
            );
        };
        let mut opts = ReadOptions {
            budget: RowBudget(DECISION_ROW_BUDGET),
            explain: false,
            split: None,
        };
        let started = std::time::Instant::now();
        // The cursor's resolution, its validation and the page's keys and
        // rows all come from ONE snapshot (#3871 review): across transactions
        // a vanished cursor row's key could be re-minted (`MAX + 1`) to a
        // replacement, which the probe would accept and the page then skip,
        // and a page row could be deleted and re-minted to a row that fails
        // the filter. A cursor whose row is gone or no longer matches is
        // rejected (`query::paginate`'s policy), never resumed from.
        let read = self.store.with_single_shard_read(|conn| {
            let cursor = match after {
                None => None,
                Some((evaluation, idx)) => {
                    let Some(key) = readstore::decision_instance_key_by_eval(
                        conn,
                        &format!("{evaluation}-{idx}"),
                    )?
                    else {
                        return Ok(None);
                    };
                    let mut probe = predicates.clone();
                    probe.push(eq_int("decisionInstanceKey", key));
                    let spec = QuerySpec {
                        predicates: probe,
                        sort: Vec::new(),
                        cursor: None,
                        direction: layer::PageDirection::After,
                        limit: 1,
                    };
                    let (hit, cost) = layer::select_page(
                        conn,
                        &DECISION_INSTANCES,
                        &spec,
                        opts,
                        |_, _, _| Ok(true),
                        |_, keys| Ok(keys.to_vec()),
                    )?;
                    opts.charge(&cost);
                    if hit.items.is_empty() {
                        return Ok(None);
                    }
                    Some(layer::Cursor {
                        sort_values: vec![Value::Int(key)],
                        key,
                    })
                }
            };
            let spec = QuerySpec {
                predicates,
                sort: Vec::new(),
                cursor,
                direction: layer::PageDirection::After,
                limit,
            };
            layer::validate(&DECISION_INSTANCES, &spec)?;
            layer::select_page(
                conn,
                &DECISION_INSTANCES,
                &spec,
                opts,
                |_, _, _| Ok(true),
                |c, keys| readstore::fetch_decision_instances(c, keys).map_err(Into::into),
            )
            .map(Some)
        });
        let (page, stats) = match read {
            // Checked above; a shard set that changed since is re-answered
            // in memory.
            None => return InstanceLayerRead::Fallback,
            Some(Ok(Some(read))) => read,
            Some(Ok(None)) => return bad_after(),
            Some(Err(_)) => return InstanceLayerRead::Failed,
        };
        crate::search::observe_query(ROUTE, &stats, started.elapsed());
        // A row absent from the snapshot that selected its key cannot be, but
        // a short page would silently shrink while the cursor and total stay:
        // re-answer the whole page in memory if it ever happens.
        if page.items.len() != page.rows.len() {
            return InstanceLayerRead::Fallback;
        }
        let rows = page.items;
        let seen = i64::try_from(rows.len()).unwrap_or(i64::MAX);
        let mut response = query::page_response(
            seen.saturating_add(i64::from(page.has_more)),
            rows.first().map(decision_instance_cursor),
            rows.last().map(decision_instance_cursor),
        );
        response.has_more_total_items = page.has_more || after.is_some();
        InstanceLayerRead::Page(rows, response)
    }

    /// Searches decision instances in the read model, applying the filter algebra,
    /// multi-field sort, and pagination shared by the other `search*` endpoints.
    /// The default order is served by the query layer
    /// ([`Self::decision_instances_layer_page`]); the in-memory path below
    /// answers the rest and reports the exact total.
    pub(crate) async fn search_decision_instances_impl(
        &self,
        body: &Option<models::DecisionInstanceSearchQuery>,
    ) -> Result<apis::decision_instance::SearchDecisionInstancesResponse, ()> {
        use apis::decision_instance::SearchDecisionInstancesResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        // #2704: only instances of decisions the caller may read, inside the
        // match so totals and pages count only visible rows. The query layer
        // has no such restriction, so a restricted caller skips it.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::DecisionInstance)
            .await;
        let sort_requested = body
            .as_ref()
            .and_then(|q| q.sort.as_ref())
            .is_some_and(|s| !s.is_empty());
        let layer = if visible.is_all() {
            self.decision_instances_layer_page(
                filter,
                sort_requested,
                body.as_ref().and_then(|q| q.page.as_ref()),
            )
        } else {
            InstanceLayerRead::Fallback
        };
        match layer {
            InstanceLayerRead::Page(rows, response) => {
                let items = rows.iter().map(decision_instance_result).collect();
                return Ok(Resp::Status200_TheDecisionInstanceSearchResult(
                    models::DecisionInstanceSearchQueryResult::new(response, items),
                ));
            }
            InstanceLayerRead::BadCursor(e) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    crate::invalid_cursor_problem(&e),
                ));
            }
            InstanceLayerRead::Failed => return Err(()),
            InstanceLayerRead::Fallback => {}
        }
        // Fallback (#4310): only the rows the pushed filter selects, bounded.
        // An advanced form is left out of the SQL; the full matcher and the
        // caller's scope run as the read's residual, so only rows the page
        // could hold count toward the cap.
        let keep = |row: &readstore::DecisionInstanceRow| {
            visible.admits(&row.decision_id)
                && filter.is_none_or(|f| decision_instance_matches(f, row))
        };
        let rows = match decision_instance_pushdown(filter) {
            _ if scope_is_empty(&visible) => FallbackRows::Rows(Vec::new()),
            None => FallbackRows::Rows(Vec::new()),
            Some(p) => fallback_rows(self.store.decision_instances_matching(
                &p,
                DECISION_FALLBACK_MAX_ROWS,
                &keep,
            )),
        };
        let rows = match rows {
            FallbackRows::Rows(rows) => rows,
            FallbackRows::TooMany => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                    crate::ProblemKind::InvalidArgument,
                    too_many_rows_detail("decision instances"),
                )));
            }
            FallbackRows::BudgetExceeded(budget) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                    crate::ProblemKind::InvalidArgument,
                    budget_exceeded_detail("decision instance", budget),
                )));
            }
            FallbackRows::Failed => return Err(()),
        };

        // The read kept only visible, matching rows.
        let mut matched: Vec<&readstore::DecisionInstanceRow> = rows.iter().collect();

        // A unique cursor key for stable sort tiebreak + cursors. The decision
        // count within one evaluation is unbounded, so a synthetic
        // `decision_evaluation_key * 1000 + idx` collided (the 1,001st row of
        // evaluation `k` shared a key with the first row of evaluation `k + 1`),
        // breaking `paginate`'s unique-key requirement. The composite
        // `(decision_evaluation_key, idx)` is unique per row however large an
        // evaluation grows (#1305 review).
        let entity_key = decision_instance_cursor;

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
                // An unknown field: by evaluation, then the tiebreak below.
                _ => query::SortVal::Num(row.decision_evaluation_key as i128),
            },
            // The default order (and every tie) is the store-minted key the
            // query layer pages by (#3871), so both paths walk one order; the
            // unique cursor key then orders rows of several shards.
            |row| (row.decision_instance_key, entity_key(row)),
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
        let _snapshot = self.store.pin();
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
        // Fallback (#4310): only the rows the filter selects, bounded.
        // The caller's scope is the read's residual, so only rows it may
        // see count toward the cap.
        let keep = |row: &readstore::DecisionDefinitionRow| visible.admits(&row.decision_id);
        let rows = match decision_definition_predicates(filter) {
            _ if scope_is_empty(&visible) => FallbackRows::Rows(Vec::new()),
            None => FallbackRows::Rows(Vec::new()),
            Some(p) => fallback_rows(self.store.decision_definitions_matching(
                &p,
                DECISION_FALLBACK_MAX_ROWS,
                &keep,
            )),
        };
        let rows = match rows {
            FallbackRows::Rows(rows) => rows,
            FallbackRows::TooMany => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                    crate::ProblemKind::InvalidArgument,
                    too_many_rows_detail("decision definitions"),
                )));
            }
            FallbackRows::BudgetExceeded(budget) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                    crate::ProblemKind::InvalidArgument,
                    budget_exceeded_detail("decision definition", budget),
                )));
            }
            FallbackRows::Failed => return Err(()),
        };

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
        let _snapshot = self.store.pin();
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
        // Fallback (#4310): only the rows the filter selects, bounded.
        let rows = match decision_requirements_predicates(filter) {
            None => FallbackRows::Rows(Vec::new()),
            Some(p) => fallback_rows(self.store.decision_requirements_matching(
                &p,
                DECISION_FALLBACK_MAX_ROWS,
                &|_: &readstore::DecisionRequirementsRow| true,
            )),
        };
        let rows = match rows {
            FallbackRows::Rows(rows) => rows,
            FallbackRows::TooMany => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                    crate::ProblemKind::InvalidArgument,
                    too_many_rows_detail("decision requirements"),
                )));
            }
            FallbackRows::BudgetExceeded(budget) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                    crate::ProblemKind::InvalidArgument,
                    budget_exceeded_detail("decision requirement", budget),
                )));
            }
            FallbackRows::Failed => return Err(()),
        };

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

#[cfg(test)]
#[path = "../decision_instances_search_tests.rs"]
mod decision_instances_search_tests;
