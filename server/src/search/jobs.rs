//! `jobs` search family handlers (ADR 0073, epic #3641).
//!
//! `searchJobs` reads through the declarative query layer
//! (`nanobpmn_read_model::query::resources::jobs::JOBS`) instead of loading
//! the jobs table:
//!
//! * **Phase 1 (narrow).** The filter fields the shared matcher
//!   ([`crate::job_matches_filter`]) checks and SQL can express exactly — job,
//!   process-instance, element-instance and process-definition keys, `type`,
//!   `elementId` and `state` under `$eq`/`$neq`/`$in`/`$notIn`/`$exists` —
//!   become compiled predicates over the `qx_jobs_*` indexes. A request sorted
//!   by one index-ordered field (or unsorted) is read as a keyset page:
//!   `(sort, key) > (?, ?) LIMIT n + 1`.
//! * **Residual.** When the filter carries anything SQL does not select
//!   exactly (`$like`, error/time/retry filters), the full matcher runs over
//!   each pushed-down candidate on the read connection, so the result is the
//!   matcher's by construction; the SQL predicates only ever narrow.
//! * **Phase 2 (fetch).** Wide rows are read only for the returned page.
//!
//! A sort no index orders (several keys, or a computed field) is the bounded
//! fallback: the matching rows, at most [`FALLBACK_MAX_ROWS`], are sorted and
//! paged in memory with the shared `nano-search` pipeline.

use nanobpmn_read_model::query::resources::jobs::{JOBS, job_on, state_code};
use nanobpmn_read_model::query::{
    Cursor, Op, PageDirection, Predicate, QuerySpec, QueryStats, ReadModelError, ReadOptions,
    RowBudget, Sort, Value,
};

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

/// Rows one job search may read in phase 1 (candidates scanned, residual
/// included). Above the nwf-scale jobs table, so no request the loader path
/// answered is refused; it bounds the read, not the result.
const JOB_SEARCH_ROW_BUDGET: usize = 2_000_000;

/// Matches the fallback (a sort no index orders) sorts in memory.
pub(crate) const FALLBACK_MAX_ROWS: usize = 50_000;

/// Sort fields the query layer orders by an index, in the REST spelling;
/// each is a `JOBS` field of the same name whose column sorts exactly as
/// `job_sort_val` projects it.
const INDEXED_SORTS: &[&str] = &[
    "jobKey",
    "processInstanceKey",
    "elementInstanceKey",
    "type",
    "elementId",
    "processDefinitionId",
    "creationTime",
];

/// The pushed-down form of a job filter.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct JobPushdown {
    pub predicates: Vec<Predicate>,
    /// SQL selects exactly the matcher's rows: no residual is needed and a
    /// `COUNT(*)` of the predicates is the exact total.
    pub exact: bool,
}

/// One filter property's operators, values projected to the strings the
/// matcher compares (the `ops!` shape of `nano-search`).
struct Cond {
    eq: Option<String>,
    neq: Option<String>,
    exists: Option<bool>,
    in_: Option<Vec<String>>,
    not_in: Option<Vec<String>>,
    like: bool,
}

impl Cond {
    fn eq(v: String) -> Self {
        Cond {
            eq: Some(v),
            neq: None,
            exists: None,
            in_: None,
            not_in: None,
            like: false,
        }
    }
}

macro_rules! cond {
    ($a:expr, $conv:expr, $like:expr, $not_in:expr) => {{
        let a = $a;
        let conv = $conv;
        Cond {
            eq: a.dollar_eq.as_ref().map(&conv),
            neq: a.dollar_neq.as_ref().map(&conv),
            exists: a.dollar_exists,
            in_: a.dollar_in.as_ref().map(|v| v.iter().map(&conv).collect()),
            not_in: $not_in,
            like: $like,
        }
    }};
}

/// Adds `c` on `field` to `out`. `to_values` maps one matcher string to the
/// stored values equal to it (empty: no stored value can equal it). Returns
/// `false` when no row can match; clears `exact` when a part stays residual.
fn push_cond(
    out: &mut JobPushdown,
    field: &str,
    c: Cond,
    to_values: &dyn Fn(&str) -> Vec<Value>,
) -> bool {
    // Every job row carries every pushed field: `$exists: false` matches
    // nothing, `$exists: true` everything.
    if c.exists == Some(false) {
        return false;
    }
    if c.like {
        out.exact = false;
    }
    if let Some(eq) = c.eq {
        let vs = to_values(&eq);
        if vs.is_empty() {
            return false;
        }
        out.predicates.push(Predicate::new(field, Op::In, vs));
    }
    if let Some(neq) = c.neq {
        let vs = to_values(&neq);
        if !vs.is_empty() {
            out.predicates.push(Predicate::new(field, Op::NotIn, vs));
        }
    }
    if let Some(in_) = c.in_ {
        let vs: Vec<Value> = in_.iter().flat_map(|s| to_values(s)).collect();
        if vs.is_empty() {
            return false;
        }
        out.predicates.push(Predicate::new(field, Op::In, vs));
    }
    if let Some(not_in) = c.not_in {
        let vs: Vec<Value> = not_in.iter().flat_map(|s| to_values(s)).collect();
        if !vs.is_empty() {
            out.predicates.push(Predicate::new(field, Op::NotIn, vs));
        }
    }
    true
}

/// A key column holds the `u64` key as `i64`; the matcher compares the key's
/// decimal string, so only the canonical spelling of a `u64` can equal one.
fn key_values(s: &str) -> Vec<Value> {
    match s.parse::<u64>() {
        Ok(k) if k.to_string() == s => vec![Value::Int(k as i64)],
        _ => Vec::new(),
    }
}

fn text_values(s: &str) -> Vec<Value> {
    vec![Value::Text(s.to_string())]
}

/// Every engine job state. The `match` makes a new variant a compile error
/// here, so the state mapping cannot silently miss one.
fn all_job_states() -> [nanobpmn_engine_core::JobState; 6] {
    use nanobpmn_engine_core::JobState as S;
    let _exhaustive = |s: S| match s {
        S::Created | S::Activated | S::Failed | S::Errored | S::Completed | S::Canceled => (),
    };
    [
        S::Created,
        S::Activated,
        S::Failed,
        S::Errored,
        S::Completed,
        S::Canceled,
    ]
}

/// The stored state codes whose REST state is `name` (`CREATED` covers both
/// `Created` and `Activated`).
fn state_values(name: &str) -> Vec<Value> {
    all_job_states()
        .into_iter()
        .filter(|s| job_state_enum(*s).to_string() == name)
        .map(|s| Value::Int(state_code(s)))
        .collect()
}

/// The query-layer form of `f`, or `None` when no job can match it.
pub(crate) fn job_pushdown(f: &models::JobFilter) -> Option<JobPushdown> {
    let mut out = JobPushdown {
        predicates: Vec::new(),
        exact: true,
    };
    macro_rules! key_field {
        ($prop:expr, $field:literal, $bare:path, $adv:path, $conv:expr, $values:expr) => {
            match $prop {
                None => {}
                Some($bare(k)) => {
                    if !push_cond(&mut out, $field, Cond::eq(k.0.clone()), &$values) {
                        return None;
                    }
                }
                Some($adv(a)) => {
                    let not_in = a
                        .dollar_not_in
                        .as_ref()
                        .map(|v| v.iter().map($conv).collect());
                    if !push_cond(&mut out, $field, cond!(a, $conv, false, not_in), &$values) {
                        return None;
                    }
                }
            }
        };
    }
    key_field!(
        &f.job_key,
        "jobKey",
        models::JobKeyFilterProperty::JobKey,
        models::JobKeyFilterProperty::AdvancedJobKeyFilter,
        |k: &models::JobKey| k.0.clone(),
        key_values
    );
    key_field!(
        &f.process_instance_key,
        "processInstanceKey",
        models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey,
        models::ProcessInstanceKeyFilterProperty::AdvancedProcessInstanceKeyFilter,
        |k: &models::ProcessInstanceKey| k.0.clone(),
        key_values
    );
    key_field!(
        &f.element_instance_key,
        "elementInstanceKey",
        models::ElementInstanceKeyFilterProperty::ElementInstanceKey,
        models::ElementInstanceKeyFilterProperty::AdvancedElementInstanceKeyFilter,
        |k: &models::ElementInstanceKey| k.0.clone(),
        key_values
    );
    // `processDefinitionKey` is stored as its decimal string (TEXT) and the
    // matcher compares strings, so any spelling pushes as text.
    key_field!(
        &f.process_definition_key,
        "processDefinitionKey",
        models::ProcessDefinitionKeyFilterProperty::ProcessDefinitionKey,
        models::ProcessDefinitionKeyFilterProperty::AdvancedProcessDefinitionKeyFilter,
        |k: &models::ProcessDefinitionKey| k.0.clone(),
        text_values
    );
    for (field, prop) in [("type", &f.r_type), ("elementId", &f.element_id)] {
        match prop {
            None => {}
            Some(models::StringFilterProperty::String(v)) => {
                if !push_cond(&mut out, field, Cond::eq(v.clone()), &text_values) {
                    return None;
                }
            }
            Some(models::StringFilterProperty::AdvancedStringFilter(a)) => {
                let s = |v: &String| v.clone();
                let not_in = a.dollar_not_in.as_ref().map(|v| v.iter().map(s).collect());
                let like = a.dollar_like.is_some();
                if !push_cond(&mut out, field, cond!(a, s, like, not_in), &text_values) {
                    return None;
                }
            }
        }
    }
    match &f.state {
        None => {}
        Some(models::JobStateFilterProperty::JobStateEnum(e)) => {
            if !push_cond(&mut out, "state", Cond::eq(e.to_string()), &state_values) {
                return None;
            }
        }
        Some(models::JobStateFilterProperty::AdvancedJobStateFilter(a)) => {
            let conv = |e: &models::JobStateEnum| e.to_string();
            let like = a.dollar_like.is_some();
            if !push_cond(&mut out, "state", cond!(a, conv, like, None), &state_values) {
                return None;
            }
        }
    }
    // The rest of what the matcher checks stays residual.
    if f.error_message.is_some()
        || f.error_code.is_some()
        || f.has_failed_with_retries_left.is_some()
        || f.creation_time.is_some()
        || f.last_update_time.is_some()
        || f.end_time.is_some()
        || f.deadline.is_some()
    {
        out.exact = false;
    }
    Some(out)
}

/// A predicate every job satisfies that the compiler cannot push down
/// (`creationTime` declares no SQL operators): it makes the layer hand each
/// candidate to the residual callback, which runs the full matcher.
fn force_residual() -> Predicate {
    Predicate::new("creationTime", Op::IsNotNull, Vec::new())
}

/// `(totalItems, hasMoreTotalItems)` of a residual-filtered page: the
/// matches seen are a lower bound when rows lie beyond the page (`more`) or
/// before it (`before`: earlier pages were not counted).
fn residual_page_total(seen: usize, more: bool, before: bool) -> (i64, bool) {
    let seen = i64::try_from(seen).unwrap_or(i64::MAX);
    (seen.saturating_add(i64::from(more)), more || before)
}

/// The page a request asks for, in keyset terms.
#[derive(Debug, PartialEq, Eq)]
struct Window {
    /// Rows to skip from the start (`from` of an offset page).
    skip: usize,
    limit: usize,
    /// The cursor row's key and the direction to walk from it.
    cursor: Option<(u64, PageDirection)>,
}

fn window(page: Option<&models::SearchQueryPageRequest>) -> Result<Window, query::InvalidCursor> {
    use models::SearchQueryPageRequest as P;
    if let Some(P::CursorBackwardPagination(p)) = page {
        let before = query::decode_page_cursor("before", p.before.as_deref(), |c| {
            <u64 as query::CursorKey>::decode(c)
        })?;
        // The same clamp as every page request; without a cursor a backward
        // page is the first `limit` rows, as `query::paginate` serves it.
        let mut limit_page = models::LimitPagination::new();
        limit_page.limit = p.limit;
        let (_, limit) =
            query::positional_window(Some(&P::LimitPagination(limit_page))).unwrap_or((0, 0));
        return Ok(Window {
            skip: 0,
            limit,
            cursor: before.map(|k| (k, PageDirection::Before)),
        });
    }
    if let Some((after, limit)) = query::keyset_window::<u64>(page)? {
        return Ok(Window {
            skip: 0,
            limit,
            cursor: after.map(|k| (k, PageDirection::After)),
        });
    }
    let (skip, limit) = query::positional_window(page).unwrap_or((0, 0));
    Ok(Window {
        skip,
        limit,
        cursor: None,
    })
}

/// The value the `JOBS` sort field holds for `job` (the keyset position of a
/// cursor row).
fn sort_value(job: &readstore::JobRow, sort: Option<&Sort>) -> Value {
    let int = |v: u64| Value::Int(v as i64);
    match sort.map(|s| s.field.as_str()) {
        Some("processInstanceKey") => int(job.instance_key),
        Some("elementInstanceKey") => int(job.element_instance_key),
        Some("type") => Value::Text(job.job_type.clone()),
        Some("elementId") => Value::Text(job.element_id.clone()),
        Some("processDefinitionId") => Value::Text(job.process_definition_id.clone()),
        Some("creationTime") => int(job.created_at_ms),
        _ => int(job.key),
    }
}

/// The layer sort for a request's sort list, or `None` when no single index
/// orders it (the fallback).
fn indexed_sort(sort: &[query::SortKey]) -> Option<Option<Sort>> {
    match sort {
        [] => Some(None),
        [k] if INDEXED_SORTS.contains(&k.field.as_str()) => Some(Some(Sort {
            field: k.field.clone(),
            descending: k.descending,
        })),
        _ => None,
    }
}

impl ServerImpl {
    /// The job rows for `keys`, in `keys` order (phase 2).
    fn jobs_by_keys(&self, keys: &[u64]) -> Vec<readstore::JobRow> {
        if keys.is_empty() {
            return Vec::new();
        }
        let rows = self.store.jobs_matching(&readstore::RowPushdown {
            keys: Some(keys.to_vec()),
            ..Default::default()
        });
        let mut by_key: std::collections::HashMap<u64, readstore::JobRow> =
            rows.into_iter().map(|r| (r.key, r)).collect();
        keys.iter().filter_map(|k| by_key.remove(k)).collect()
    }

    /// `COUNT(*)` of the jobs `predicates` select, summed over the shards.
    fn count_jobs(&self, predicates: &[Predicate]) -> Result<u64, ReadModelError> {
        let spec = QuerySpec {
            predicates: predicates.to_vec(),
            ..Default::default()
        };
        let q = nanobpmn_read_model::query::compile(&JOBS, &spec, None, i64::MAX as usize)?;
        let sql = format!("SELECT COUNT(*) FROM ({})", q.sql);
        let mut total = 0u64;
        for (_, shard) in self.store.shards() {
            let n: i64 = shard.with_read_conn(|c| {
                Ok(c.query_row(
                    &sql,
                    nanobpmn_read_model::query::rusqlite::params_from_iter(q.params.iter()),
                    |r| r.get(0),
                )?)
            })?;
            total = total.saturating_add(u64::try_from(n).unwrap_or(0));
        }
        Ok(total)
    }

    pub(crate) async fn search_jobs_impl(
        &self,
        body: &Option<models::JobSearchQuery>,
    ) -> Result<apis::job::SearchJobsResponse, ()> {
        use apis::job::SearchJobsResponse as Resp;

        let started = std::time::Instant::now();
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let page_request = body.as_ref().and_then(|q| q.page.as_ref());
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::JobSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        let observe = |stats: &QueryStats| {
            crate::search::observe_query("searchJobs", stats, started.elapsed());
        };
        let bad_cursor = |dir: PageDirection| {
            let field = if dir == PageDirection::After {
                "after"
            } else {
                "before"
            };
            Resp::Status400_TheProvidedDataIsNotValid(crate::invalid_cursor_problem(
                &query::InvalidCursor { field },
            ))
        };
        let roots = readstore::RootResolver::new(|k| self.store.process_instance(k));
        let window = page_or_400!(window(page_request), Resp);
        let pushdown = match filter {
            None => Some(JobPushdown {
                predicates: Vec::new(),
                exact: true,
            }),
            Some(f) => job_pushdown(f),
        };
        let Some(pushdown) = pushdown else {
            // A contradiction: no job can match, so no cursor row can either.
            observe(&QueryStats::default());
            if let Some((_, dir)) = window.cursor {
                return Ok(bad_cursor(dir));
            }
            return Ok(Resp::Status200_TheJobSearchResult(
                models::JobSearchQueryResult::new(
                    query::page_response::<u64>(0, None, None),
                    Vec::new(),
                ),
            ));
        };
        let mut predicates = pushdown.predicates.clone();
        if !pushdown.exact {
            predicates.push(force_residual());
        }
        let matches = |job: &readstore::JobRow| filter.is_none_or(|f| job_matches_filter(f, job));
        let mut residual = |conn: &nanobpmn_read_model::query::rusqlite::Connection,
                            key: i64,
                            _: &[Predicate]|
         -> Result<bool, ReadModelError> {
            Ok(job_on(conn, key)?.is_some_and(|job| matches(&job)))
        };
        let opts = ReadOptions {
            budget: RowBudget(JOB_SEARCH_ROW_BUDGET),
            explain: false,
        };

        let Some(layer_sort) = indexed_sort(&sort) else {
            // Fallback: a sort no index orders. Read the matches (bounded),
            // then sort and page them with the shared pipeline.
            let spec = QuerySpec {
                predicates,
                limit: FALLBACK_MAX_ROWS,
                ..Default::default()
            };
            let (keys, stats) = self
                .store
                .select_keys(&JOBS, &spec, opts, &mut residual)
                .map_err(|_| ())?;
            if keys.has_more {
                observe(&stats);
                let fields: Vec<&str> = sort.iter().map(|k| k.field.as_str()).collect();
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                    crate::ProblemKind::InvalidArgument,
                    format!(
                        "more than {FALLBACK_MAX_ROWS} jobs match; sorting them by {} needs a \
                         narrower filter (sort by one of {} to page any number of jobs)",
                        fields.join(", "),
                        INDEXED_SORTS.join(", ")
                    ),
                )));
            }
            let keys: Vec<u64> = keys.items.iter().map(|k| *k as u64).collect();
            let rows = self.jobs_by_keys(&keys);
            let mut matched: Vec<&readstore::JobRow> = rows.iter().collect();
            query::sort_items(
                &mut matched,
                &sort,
                |job, field| job_sort_val(job, field),
                |job| job.key,
            );
            let sorted: Vec<(u64, &readstore::JobRow)> =
                matched.into_iter().map(|job| (job.key, job)).collect();
            let page = match query::paginate(sorted, page_request) {
                Ok(page) => page,
                Err(e) => {
                    observe(&stats);
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                        crate::invalid_cursor_problem(&e),
                    ));
                }
            };
            let items: Vec<models::JobSearchResult> = page
                .items
                .into_iter()
                .map(|job| job_search_result(job, &roots))
                .collect();
            observe(&QueryStats {
                rows_returned: items.len() as u64,
                ..stats
            });
            return Ok(Resp::Status200_TheJobSearchResult(
                models::JobSearchQueryResult::new(page.response, items),
            ));
        };

        // Keyset path. A cursor row must still exist and match the search: a
        // cursor this search could not have issued is rejected, never
        // restarted from the first page.
        let mut cursor = None;
        let mut direction = PageDirection::After;
        if let Some((key, dir)) = window.cursor {
            let row = self.jobs_by_keys(&[key]).into_iter().next();
            let Some(row) = row.filter(|r| matches(r)) else {
                observe(&QueryStats::default());
                return Ok(bad_cursor(dir));
            };
            cursor = Some(Cursor {
                sort_value: sort_value(&row, layer_sort.as_ref()),
                key: row.key as i64,
            });
            direction = dir;
        }
        let spec = QuerySpec {
            predicates: predicates.clone(),
            sort: layer_sort,
            cursor,
            direction,
            limit: window.skip.saturating_add(window.limit),
        };
        let (page, stats) = self
            .store
            .select_keys(&JOBS, &spec, opts, &mut residual)
            .map_err(|_| ())?;
        let keys: Vec<u64> = page
            .items
            .iter()
            .skip(window.skip)
            .map(|k| *k as u64)
            .collect();
        let (total, has_more_total) = if pushdown.exact {
            let total = self.count_jobs(&predicates).map_err(|_| ())?;
            (i64::try_from(total).unwrap_or(i64::MAX), false)
        } else {
            let before = window.cursor.is_some();
            residual_page_total(page.items.len(), page.has_more, before)
        };
        let rows = self.jobs_by_keys(&keys);
        let mut response = query::page_response(
            total,
            rows.first().map(|r| r.key),
            rows.last().map(|r| r.key),
        );
        response.has_more_total_items = has_more_total;
        let items: Vec<models::JobSearchResult> = rows
            .iter()
            .map(|job| job_search_result(job, &roots))
            .collect();
        observe(&QueryStats {
            rows_returned: items.len() as u64,
            ..stats
        });
        Ok(Resp::Status200_TheJobSearchResult(
            models::JobSearchQueryResult::new(response, items),
        ))
    }
}

#[cfg(test)]
#[path = "tests/jobs.rs"]
mod tests;
