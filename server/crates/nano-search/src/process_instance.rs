//! `searchProcessInstances`: the single spec-derived implementation both the
//! gateway and `engine-wasm` call, plus the process-instance filter matcher the
//! gateway's process-instance batch operations share with it.

use nanobpmn_engine_core::ProcessInstanceState;
use nanobpmn_engine_core::identity::read_scope::ReadScope;
use nanobpmn_read_model as readstore;
use nanobpmn_read_model::query::resources::process::PROCESS_INSTANCES;
use nanobpmn_read_model::query::{
    Allowance, Cursor, PageDirection, QuerySpec, ReadModelError, ReadOptions, RowBudget, Sort,
    Value,
};

use crate::{convert::epoch, models, query, source::ReadSource, types};

/// `POST /v2/process-instances/search`: filter (every top-level field and the
/// `$or` clauses), sort and paginate process instances.
pub fn search_process_instances<S: ReadSource + ?Sized>(
    store: &S,
    body: Option<&models::ProcessInstanceSearchQuery>,
) -> Result<models::ProcessInstanceSearchQueryResult, PageError> {
    search_process_instances_visible(store, body, &ReadScope::All)
}

/// [`search_process_instances`] restricted to the instances of the process
/// ids `visible` admits (#2704: `PROCESS_DEFINITION` `READ_PROCESS_INSTANCE`).
/// The restriction is part of the match, before sorting and paging, so the
/// total and the pages count only visible instances.
pub fn search_process_instances_visible<S: ReadSource + ?Sized>(
    store: &S,
    body: Option<&models::ProcessInstanceSearchQuery>,
    visible: &ReadScope,
) -> Result<models::ProcessInstanceSearchQueryResult, PageError> {
    let filter = body.and_then(|q| q.filter.as_ref());
    let in_key_order = visible.is_all() && unfiltered_store_window(body).is_some();
    // The rows, their joins and their parents are read in one snapshot.
    let _snapshot = pin_for(store, in_key_order || filter_is_selective(filter));
    if visible.is_all()
        && let Some(result) = unfiltered_store_page(store, body)
    {
        return result.map_err(PageError::Read);
    }
    let instances = process_instance_candidates(store, filter);
    let mut matched = matched_process_instances(store, &instances, filter);
    matched.retain(|inst| visible.admits(&inst.process_id));

    let sort = query::sort_keys(
        body.and_then(|q| q.sort.as_ref()),
        |r: &models::ProcessInstanceSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    query::sort_items(
        &mut matched,
        &sort,
        |inst, field| process_instance_sort_val(inst, field),
        |inst| inst.key,
    );

    let sorted: Vec<(u64, &readstore::ProcessInstanceRow)> =
        matched.into_iter().map(|inst| (inst.key, inst)).collect();
    // Cursors pin a mutable sort field's value (#4638), so a boundary row
    // whose `state` or `hasIncident` changes between pages does not move the
    // walk.
    let page = query::paginate_pinned(
        sorted,
        body.and_then(|q| q.page.as_ref()),
        &sort,
        "processInstanceKey",
        process_instance_sort_field,
    )?;
    // Build result models only for the returned page, never the whole
    // (potentially very large) matched set. One memoised root resolver spans
    // the page so instances sharing a parent chain walk it once.
    let roots = readstore::RootResolver::new(|k| store.process_instance(k));
    let items: Vec<models::ProcessInstanceResult> = page
        .items
        .into_iter()
        .map(|inst| process_instance_result(inst, &roots))
        .collect();
    Ok(models::ProcessInstanceSearchQueryResult::new(
        page.response,
        items,
    ))
}

/// The unfiltered key-ordered fast path (#3103): with no filter predicate,
/// a key sort (the default) and a positional page, the page is pushed into the
/// store (`ORDER BY key LIMIT/OFFSET` over the primary key) and the total is
/// the O(1) instance count, so the default page never loads every row. `None`
/// when the request needs the general filter/sort/cursor pipeline.
fn unfiltered_store_page<S: ReadSource + ?Sized>(
    store: &S,
    body: Option<&models::ProcessInstanceSearchQuery>,
) -> Option<Result<models::ProcessInstanceSearchQueryResult, ReadModelError>> {
    let (descending, offset, limit) = unfiltered_store_window(body)?;
    let rows = match key_ordered_rows(store, descending, offset, limit) {
        Ok(rows) => rows,
        Err(e) => return Some(Err(e)),
    };
    let (total, more) = total_with_page(store.instance_total(), offset, limit, rows.len());
    let mut response = query::page_response(
        i64::try_from(total).unwrap_or(i64::MAX),
        rows.first().map(|r| r.key),
        rows.last().map(|r| r.key),
    );
    response.has_more_total_items = more;
    let roots = readstore::RootResolver::new(|k| store.process_instance(k));
    let items = rows
        .iter()
        .map(|inst| process_instance_result(inst, &roots))
        .collect();
    Some(Ok(models::ProcessInstanceSearchQueryResult::new(
        response, items,
    )))
}

/// Rows `offset..offset + limit` of every instance in (unsigned) key order.
///
/// A split store (ADR 0075) cannot serve `LIMIT/OFFSET` from an index, so
/// there the keys come from the bounded merge over the hot rows and the
/// history files, and only the rows of the page are read. The skipped rows are
/// charged too: past the allowance of a page this is
/// [`ReadModelError::RowBudgetExceeded`], never a walk of the whole history.
fn key_ordered_rows<S: ReadSource + ?Sized>(
    store: &S,
    descending: bool,
    offset: usize,
    limit: usize,
) -> Result<Vec<readstore::ProcessInstanceRow>, ReadModelError> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    if !store.is_split() {
        return Ok(if descending {
            store.newest_process_instances(offset, limit)
        } else {
            store.oldest_process_instances(offset, limit)
        });
    }
    let _snapshot = store.pin();
    // Not raised for the offset: a deep one runs out.
    let left = Allowance::for_files(limit);
    // No page longer than the allowance can be read, so do not ask for one.
    let window = offset
        .saturating_add(limit)
        .min(left.rows().saturating_add(1));
    // The walk starts at the end of the unsigned key range (no instance has
    // the key 0 or `u64::MAX`): from a cursor it seeks the primary key, where
    // the first page of a key order is sorted.
    let end = if descending { -1 } else { 0 };
    let spec = QuerySpec {
        predicates: Vec::new(),
        sort: vec![Sort {
            field: "processInstanceKey".to_string(),
            descending,
        }],
        cursor: Some(Cursor {
            sort_values: vec![Value::Int(end)],
            key: end,
        }),
        direction: PageDirection::After,
        limit: window,
    };
    let opts = ReadOptions {
        budget: RowBudget(window.saturating_add(1)),
        explain: false,
        split: Some(left),
    };
    let (page, _) = store.select_keys(&PROCESS_INSTANCES, &spec, opts, &mut |_, _, _| Ok(true))?;
    page.items
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|k| {
            store
                .process_instance(k.cast_unsigned())
                .ok_or(ReadModelError::Sqlite(
                    readstore::query::rusqlite::Error::QueryReturnedNoRows,
                ))
        })
        .collect()
}

/// Why a page of process instances was not served.
#[derive(Debug)]
pub enum PageError {
    /// The request's cursor is not one of this search.
    Cursor(query::InvalidCursor),
    /// The read failed, or would have read more of a split store than one
    /// request may.
    Read(ReadModelError),
}

impl PageError {
    /// Whether another request (a shallower page, a valid cursor) would be
    /// served, as opposed to a failed read.
    pub fn is_client_error(&self) -> bool {
        matches!(
            self,
            Self::Cursor(_) | Self::Read(ReadModelError::RowBudgetExceeded { .. })
        )
    }

    /// The client-facing message.
    pub fn detail(&self) -> String {
        match self {
            Self::Cursor(e) => e.detail(),
            Self::Read(ReadModelError::RowBudgetExceeded { budget }) => format!(
                "this page is too deep: a request may read at most {budget} process instances, \
                 counting the ones it skips. Use cursor paging or a filter"
            ),
            Self::Read(e) => e.to_string(),
        }
    }
}

impl From<query::InvalidCursor> for PageError {
    fn from(e: query::InvalidCursor) -> Self {
        Self::Cursor(e)
    }
}

/// The `(total, more)` of an unfiltered page of `rows` rows. Where the count
/// stopped early, the page can say more: the total is no less than what it
/// reached, and a short page is the end.
fn total_with_page(
    (counted, more): (usize, bool),
    offset: usize,
    limit: usize,
    rows: usize,
) -> (usize, bool) {
    if !more || rows == 0 {
        return (counted, more);
    }
    let seen = offset.saturating_add(rows);
    if rows < limit {
        (seen, false)
    } else {
        (counted.max(seen), true)
    }
}

/// The most rows (`offset + limit`) an unfiltered key-ordered page may walk
/// and still skip scan admission. The fast path's `LIMIT/OFFSET` steps over
/// every skipped row while holding an indexed reader, so a deep offset is a
/// table walk in all but name and must queue like one (#4392 review).
pub const MAX_UNADMITTED_PAGE_ROWS: usize = 10_000;

/// Whether an unrestricted search is served by the unfiltered key-ordered
/// fast path (an indexed page plus the O(1) count) **and** its walk is
/// bounded by [`MAX_UNADMITTED_PAGE_ROWS`], so it may skip scan admission.
/// A count-only window (`limit == 0`) fetches no rows and walks no offset,
/// so it is bounded at any `from`. Derived from the fast path's own
/// eligibility check (#4392), so the two cannot drift.
pub fn is_bounded_unfiltered_store_page(body: Option<&models::ProcessInstanceSearchQuery>) -> bool {
    unfiltered_store_window(body).is_some_and(|(_, offset, limit)| {
        limit == 0 || offset.saturating_add(limit) <= MAX_UNADMITTED_PAGE_ROWS
    })
}

/// The fast path's `(descending, offset, limit)`, or `None` when the request
/// needs the general filter/sort/cursor pipeline.
fn unfiltered_store_window(
    body: Option<&models::ProcessInstanceSearchQuery>,
) -> Option<(bool, usize, usize)> {
    let filter = body.and_then(|q| q.filter.as_ref());
    if filter.is_some_and(|f| *f != models::ProcessInstanceFilter::new()) {
        return None;
    }
    let sort = query::sort_keys(
        body.and_then(|q| q.sort.as_ref()),
        |r: &models::ProcessInstanceSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    let descending = match sort.as_slice() {
        [] => false,
        [only] if only.field == "processInstanceKey" => only.descending,
        _ => return None,
    };
    let (offset, limit) = query::positional_window(body.and_then(|q| q.page.as_ref()))?;
    Some((descending, offset, limit))
}

/// Whether the candidates for `filter` are a few rows (a key point lookup)
/// rather than possibly the whole table: the read model's own pushdown
/// selectivity, and no facet that reads live secondary tables (variables,
/// element instances, jobs, incidents) (#4392).
pub fn filter_is_selective(filter: Option<&models::ProcessInstanceFilter>) -> bool {
    filter.is_some_and(|f| {
        crate::pushdown::process_instance_pushdown(f).is_selective()
            && !ProcessInstanceMatcher::reads_live_secondary_data(f)
    })
}

/// The snapshot of a request, on a connection for what it reads: `bounded` by
/// an index, or possibly a whole table.
fn pin_for<S: ReadSource + ?Sized>(store: &S, bounded: bool) -> readstore::query::conn::Pins {
    if bounded {
        store.pin()
    } else {
        store.pin_scan()
    }
}

/// The indexed candidate rows for `filter` (#1890): every instance when
/// unfiltered, else the superset its key / definition-key predicates admit.
fn process_instance_candidates<S: ReadSource + ?Sized>(
    store: &S,
    filter: Option<&models::ProcessInstanceFilter>,
) -> Vec<readstore::ProcessInstanceRow> {
    let pushdown = filter
        .map(crate::pushdown::process_instance_pushdown)
        .unwrap_or_default();
    store.process_instances_matching(&pushdown)
}

/// The rows of `instances` matched by `filter` (all of them when `None`), in
/// input order. One shared matcher (the same algebra the batch-selection path
/// uses), honouring every top-level field AND the `$or` clause list (#1293).
fn matched_process_instances<'a, S: ReadSource + ?Sized>(
    store: &S,
    instances: &'a [readstore::ProcessInstanceRow],
    filter: Option<&models::ProcessInstanceFilter>,
) -> Vec<&'a readstore::ProcessInstanceRow> {
    let matcher = filter.map(|f| ProcessInstanceMatcher::new(f, store));
    instances
        .iter()
        .filter(|inst| {
            matcher.as_ref().is_none_or(|m| {
                m.matches(
                    inst,
                    ProcessInstanceStatePolicy::HonourFilter,
                    BatchHierarchyPolicy::HonourFilters,
                )
            })
        })
        .collect()
}

/// One page of process-instance read-model rows matched by `filter`, newest
/// first (`key DESC` — keys are monotonic), plus the total number of matches
/// for the pager. The console's instance list (`GET /console/api/instances`)
/// uses this so it filters with exactly the `searchProcessInstances` algebra
/// (#2169) — one filter implementation, no console-only predicate to drift.
///
/// With no filter there is no predicate to apply, so the page is pushed into
/// the store (`key DESC LIMIT/OFFSET` over the primary-key index) and the total
/// is the store's own count: the unfiltered list (and the console's poll) stays
/// bounded instead of loading every row. Where that count stopped early (a split
/// store, ADR 0075), the total is one past a full page at least, so the pager
/// goes on. A filtered page scans via the shared matcher.
pub fn process_instance_rows_page<S: ReadSource + ?Sized>(
    store: &S,
    filter: Option<&models::ProcessInstanceFilter>,
    offset: usize,
    limit: usize,
) -> Result<(Vec<readstore::ProcessInstanceRow>, usize), PageError> {
    let _snapshot = pin_for(store, filter.is_none() || filter_is_selective(filter));
    if filter.is_none() {
        let rows = key_ordered_rows(store, true, offset, limit).map_err(PageError::Read)?;
        let (total, more) = total_with_page(store.instance_total(), offset, limit, rows.len());
        let next = offset.saturating_add(rows.len()).saturating_add(1);
        let total = if more && !rows.is_empty() {
            total.max(next)
        } else {
            total
        };
        return Ok((rows, total));
    }
    let instances = process_instance_candidates(store, filter);
    let mut page_keys: Vec<u64> = matched_process_instances(store, &instances, filter)
        .into_iter()
        .map(|inst| inst.key)
        .collect();
    page_keys.sort_unstable_by(|a, b| b.cmp(a));
    let total = page_keys.len();
    let page_keys: Vec<u64> = page_keys.into_iter().skip(offset).take(limit).collect();
    // Move only the page's rows out of the candidate set (rows are not `Clone`).
    let wanted: std::collections::HashSet<u64> = page_keys.iter().copied().collect();
    let mut by_key: std::collections::HashMap<u64, readstore::ProcessInstanceRow> = instances
        .into_iter()
        .filter(|inst| wanted.contains(&inst.key))
        .map(|inst| (inst.key, inst))
        .collect();
    let rows = page_keys.iter().filter_map(|k| by_key.remove(k)).collect();
    Ok((rows, total))
}

/// The `searchProcessInstances` sort projection: every spec sort field.
pub fn process_instance_sort_field(field: &str) -> query::SortField<readstore::ProcessInstanceRow> {
    match field {
        "processDefinitionId" => query::SortField::Text(|inst| inst.process_definition_id.clone()),
        "processDefinitionKey" => query::SortField::Key(|inst| &inst.process_definition_key),
        "state" => {
            query::SortField::Text(|inst| process_instance_state_enum(inst.state).to_string())
        }
        "businessId" => query::SortField::OptText(|inst| inst.business_id.as_deref()),
        "startDate" => query::SortField::Num(|inst| inst.start_date_ms as i128),
        "suspendedDate" => {
            query::SortField::OptNum(|inst| inst.suspended_date_ms.map(|ms| ms as i128))
        }
        "endDate" => query::SortField::OptNum(|inst| inst.end_date_ms.map(|ms| ms as i128)),
        "hasIncident" => query::SortField::Num(|inst| i128::from(inst.has_incident)),
        "parentProcessInstanceKey" => {
            query::SortField::OptNum(|inst| inst.parent_process_instance_key.map(|k| k as i128))
        }
        "parentElementInstanceKey" => {
            query::SortField::OptNum(|inst| inst.parent_element_instance_key.map(|k| k as i128))
        }
        "processDefinitionVersion" => query::SortField::Num(|inst| i128::from(inst.version)),
        // Constant in Nano: the result always projects these as null
        // (`process_instance_result`), so every row ties and the
        // entity-key tiebreak orders them.
        "processDefinitionName" | "processDefinitionVersionTag" => query::SortField::Num(|_| 0),
        "processInstanceKey" => query::SortField::Num(|inst| inst.key as i128),
        "tenantId" => query::SortField::Text(|_| "<default>".to_string()),
        _ => query::SortField::Num(|inst| inst.key as i128),
    }
}

/// The value of `inst` on `field` (see [`process_instance_sort_field`]).
pub fn process_instance_sort_val(
    inst: &readstore::ProcessInstanceRow,
    field: &str,
) -> query::SortVal {
    process_instance_sort_field(field).value(inst)
}

/// How a process-instance batch matcher treats the call-activity hierarchy
/// (issue #977). Batch operations differ by contract, so the policy is passed
/// explicitly rather than inferred:
///
/// * [`HonourFilters`](BatchHierarchyPolicy::HonourFilters) — evaluate the
///   caller's `parentProcessInstanceKey` / `parentElementInstanceKey` predicates
///   verbatim (incident-resolution and the `search` surface).
/// * [`RootOnly`](BatchHierarchyPolicy::RootOnly) — ignore the caller's parent
///   filters **and** target only root instances
///   (`parent_process_instance_key.is_none()`). Cancellation: only ACTIVE root
///   instances are cancellable (`spec/process-instances.yaml:371-375`), so a
///   child-scoped request must neither scope to the child nor enqueue active
///   call-activity children.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BatchHierarchyPolicy {
    HonourFilters,
    RootOnly,
}

/// Per-instance cross-entity index backing the inherited element / job /
/// incident filters on a process-instance query (`elementId`,
/// `elementInstanceState`, `hasElementInstanceIncident`, `errorMessage`,
/// `hasRetriesLeft`). These are **existential** predicates over an instance's
/// child rows (element instances, jobs, incidents), not columns on
/// [`readstore::ProcessInstanceRow`], so they are pre-indexed by
/// `instance_key` once per query — only when at least one such filter is
/// actually present, so the common path pays nothing for the extra scans.
///
/// Built lazily via [`InstanceCrossEntityIndex::new`]; each child-row source
/// (element instances, jobs, incidents) is scanned only when a filter that
/// reads it is supplied — at the top level or in any `$or` clause — mirroring
/// the `variables_index` construction in `search_process_instances_impl`.
#[derive(Default)]
pub struct InstanceCrossEntityIndex {
    /// `instance_key → its element instances` (for the element predicates).
    /// The whole row is kept per element — not a per-field map — so the
    /// `elementId` / `elementInstanceState` / `hasElementInstanceIncident`
    /// predicates stay correlated: they must hold of the **same** element
    /// instance, not of three independent rows (a COMPLETED `review` plus an
    /// ACTIVE `approve` must not satisfy `elementId: "review",
    /// elementInstanceState: "ACTIVE"`).
    elements: std::collections::HashMap<u64, Vec<IndexedElement>>,
    /// `instance_key → worker/incident error messages` (for `errorMessage`):
    /// the last `errorMessage` of each failed/errored job plus each incident's
    /// reason — the two places a process-level error message is projected.
    error_messages: std::collections::HashMap<u64, Vec<String>>,
    /// `instance_key → true when any job has failed with retries left` (for
    /// `hasRetriesLeft`).
    has_retries_left: std::collections::HashMap<u64, bool>,
}

/// One element instance as carried by [`InstanceCrossEntityIndex::elements`].
pub struct IndexedElement {
    element_id: String,
    /// The element-instance state wire spelling (`ACTIVE` / `COMPLETED` /
    /// `TERMINATED`).
    state: String,
    has_incident: bool,
}

/// The child-row sources an [`InstanceCrossEntityIndex`] is built from. Each
/// field is loaded by the caller **only when a supplied filter reads it** (see
/// [`InstanceCrossEntityIndex::needs_elements`] / `needs_jobs` /
/// `needs_incidents`), so an `elementId`-only query never materializes the job
/// or incident tables. `None` sources are treated as empty; construction
/// asserts the filter only reads sources that were loaded.
#[derive(Default)]
pub struct CrossEntitySources {
    element_instances: Option<Vec<readstore::ElementInstanceRow>>,
    jobs: Option<Vec<readstore::JobRow>>,
    incidents: Option<Vec<readstore::IncidentRow>>,
}

impl InstanceCrossEntityIndex {
    /// Builds the index, populating only the maps the supplied `filters`
    /// (the base filter plus every `$or` clause) actually constrain on and
    /// reading only the sources in `sources`.
    #[allow(
        clippy::expect_used,
        reason = "construction invariant: sources_for loads exactly the sources the supplied filters read, so a missing source here is a wiring bug between the two, not a runtime condition"
    )]
    pub fn new(filters: &[&models::ProcessInstanceFilter], sources: &CrossEntitySources) -> Self {
        let mut idx = InstanceCrossEntityIndex::default();
        if Self::needs_elements_any(filters) {
            let rows = sources
                .element_instances
                .as_deref()
                .expect("element predicates require the element-instance source");
            for e in rows {
                idx.elements
                    .entry(e.instance_key)
                    .or_default()
                    .push(IndexedElement {
                        element_id: e.element_id.clone(),
                        state: element_instance_state_enum(e.state).to_string(),
                        has_incident: e.has_incident,
                    });
            }
        }
        if filters.iter().any(|f| f.error_message.is_some()) {
            for j in sources
                .jobs
                .as_deref()
                .expect("errorMessage requires the job source")
            {
                if let Some(msg) = &j.error_message {
                    idx.error_messages
                        .entry(j.instance_key)
                        .or_default()
                        .push(msg.clone());
                }
            }
            for i in sources
                .incidents
                .as_deref()
                .expect("errorMessage requires the incident source")
            {
                idx.error_messages
                    .entry(i.instance_key)
                    .or_default()
                    .push(i.reason.clone());
            }
        }
        if filters.iter().any(|f| f.has_retries_left.is_some()) {
            for j in sources
                .jobs
                .as_deref()
                .expect("hasRetriesLeft requires the job source")
            {
                if j.has_failed_with_retries_left {
                    idx.has_retries_left.insert(j.instance_key, true);
                }
            }
        }
        idx
    }

    /// Whether any element predicate (`elementId` / `elementInstanceState` /
    /// `hasElementInstanceIncident`) is present, so the caller loads the
    /// element-instance source only then.
    fn needs_elements(filter: &models::ProcessInstanceFilter) -> bool {
        filter.element_id.is_some()
            || filter.element_instance_state.is_some()
            || filter.has_element_instance_incident.is_some()
    }

    /// [`Self::needs_elements`] over every group of one query (base + `$or`
    /// clauses).
    fn needs_elements_any(filters: &[&models::ProcessInstanceFilter]) -> bool {
        filters.iter().any(|f| Self::needs_elements(f))
    }

    /// Whether any job-reading predicate (`errorMessage` / `hasRetriesLeft`)
    /// is present.
    fn needs_jobs(filter: &models::ProcessInstanceFilter) -> bool {
        filter.error_message.is_some() || filter.has_retries_left.is_some()
    }

    /// [`Self::needs_jobs`] over every group of one query.
    fn needs_jobs_any(filters: &[&models::ProcessInstanceFilter]) -> bool {
        filters.iter().any(|f| Self::needs_jobs(f))
    }

    /// Whether any incident-reading predicate (`errorMessage`) is present.
    fn needs_incidents(filter: &models::ProcessInstanceFilter) -> bool {
        filter.error_message.is_some()
    }

    /// [`Self::needs_incidents`] over every group of one query.
    fn needs_incidents_any(filters: &[&models::ProcessInstanceFilter]) -> bool {
        filters.iter().any(|f| Self::needs_incidents(f))
    }

    /// Whether any cross-entity filter is present (so the caller can skip
    /// building the index entirely when none is).
    pub fn is_needed(filter: &models::ProcessInstanceFilter) -> bool {
        Self::needs_elements(filter) || Self::needs_jobs(filter) || Self::needs_incidents(filter)
    }

    /// Loads exactly the child-row sources the supplied `filters` (the base
    /// filter plus every `$or` clause) read: the element-instance table only
    /// when an element predicate is present, jobs only for `errorMessage` /
    /// `hasRetriesLeft`, incidents only for `errorMessage` — so an
    /// `elementId`-only query never scans the job or incident tables. Shared
    /// by the search and batch-selection paths so both honour the same
    /// lazy-source contract.
    pub fn sources_for<S: ReadSource + ?Sized>(
        filters: &[&models::ProcessInstanceFilter],
        store: &S,
    ) -> CrossEntitySources {
        let all = readstore::RowPushdown::default();
        CrossEntitySources {
            element_instances: Self::needs_elements_any(filters)
                .then(|| store.element_instances_matching(&all)),
            jobs: Self::needs_jobs_any(filters).then(|| store.jobs_matching(&all)),
            incidents: Self::needs_incidents_any(filters).then(|| store.incidents_matching(&all)),
        }
    }
}

/// Evaluates the inherited element / job / incident / batch-operation filters
/// on a process-instance query against instance `instance_key`, using the
/// pre-indexed `index`. Each is an **existential** predicate over the
/// instance's child rows:
///
/// - `elementId` / `elementInstanceState` / `hasElementInstanceIncident` — the
///   instance has **one** element instance satisfying all supplied element
///   predicates at once (they are correlated: a COMPLETED `review` plus an
///   ACTIVE `approve` must not satisfy `elementId: "review",
///   elementInstanceState: "ACTIVE"`). `hasElementInstanceIncident: false`
///   inverts the whole existential: it selects instances with **no** element
///   satisfying the supplied id/state predicates that carries an incident.
/// - `errorMessage` — it has a failed/errored job or incident whose message
///   matches.
/// - `hasRetriesLeft` — it has a job that failed with retries left (`false`
///   selects instances with no such job).
///
/// `incidentErrorHashCode` and `batchOperationId` / `batchOperationKey` are
/// declared on the filter schema but Nano does not project a per-instance value
/// for them (no incident error-hash column; batch membership lives in the
/// separate `BatchOperationStore`, not the read model), so they are matched
/// against an **absent** value: equality / `$in` / `$exists: true` correctly
/// exclude (fail closed — the field is honoured, not silently broadening a
/// mutating batch) while `$exists: false` still matches. This mirrors the
/// `endDate` / `processDefinitionName` convention.
pub fn match_instance_cross_entity_filters(
    filter: &models::ProcessInstanceFilter,
    instance_key: u64,
    index: &InstanceCrossEntityIndex,
) -> bool {
    // The element predicates are evaluated together, existentially over the
    // instance's element rows, so an id/state/incident combination must hold of
    // the SAME element instance. An instance with no element instances matches
    // an `elementId` filter only against an absent value (so `$exists: false`
    // still matches) and never matches a state or `hasElementInstanceIncident:
    // true` predicate.
    let element_matches = {
        let has_element_predicates = filter.element_id.is_some()
            || filter.element_instance_state.is_some()
            || filter.has_element_instance_incident.is_some();
        if !has_element_predicates {
            true
        } else {
            let elements = index.elements.get(&instance_key);
            let row_matches = |e: &IndexedElement| {
                let id_ok = match &filter.element_id {
                    None => true,
                    Some(f) => query::match_string_property(f, Some(e.element_id.as_str())),
                };
                let state_ok = match &filter.element_instance_state {
                    None => true,
                    Some(f) => {
                        query::match_element_instance_state(&Some(f.clone()), e.state.as_str())
                    }
                };
                id_ok && state_ok
            };
            match filter.has_element_instance_incident {
                None => match elements {
                    Some(rows) => rows.iter().any(row_matches),
                    // No element rows: `elementId` still matches against an
                    // absent value (the `$exists: false` case); a state
                    // predicate can never be satisfied.
                    None => {
                        let id_ok = match &filter.element_id {
                            None => true,
                            Some(f) => query::match_string_property(f, None),
                        };
                        id_ok && filter.element_instance_state.is_none()
                    }
                },
                // `true`: some element satisfying the id/state predicates
                // carries an incident. `false`: none does (the inverted
                // existential — an instance with no element instances has no
                // incidented element, so it matches).
                Some(want) => {
                    let any_incidented = elements
                        .map(|rows| rows.iter().any(|e| row_matches(e) && e.has_incident))
                        .unwrap_or(false);
                    any_incidented == want
                }
            }
        }
    };
    // `errorMessage`: existential over the instance's job/incident messages.
    let error_message_matches = match &filter.error_message {
        None => true,
        Some(f) => match index.error_messages.get(&instance_key) {
            Some(msgs) => msgs
                .iter()
                .any(|m| query::match_string_property(f, Some(m.as_str()))),
            None => query::match_string_property(f, None),
        },
    };
    // `hasRetriesLeft`: `true` requires a job that failed with retries left.
    let retries_matches = match filter.has_retries_left {
        None => true,
        Some(want) => {
            index
                .has_retries_left
                .get(&instance_key)
                .copied()
                .unwrap_or(false)
                == want
        }
    };
    element_matches
        && error_message_matches
        && retries_matches
        // Not projected per-instance → matched against an absent value (fail
        // closed; see the doc comment).
        && query::match_integer(&filter.incident_error_hash_code, None)
        && query::match_string_opt(&filter.batch_operation_id, None)
        && query::match_string_opt(&filter.batch_operation_key, None)
}

/// Evaluates a process-instance `variables` filter against an instance's
/// process-scoped (root) variables, provided as a `name → serialized-JSON value`
/// map (absent when the instance has no root variables). Each
/// [`models::VariableValueFilterProperty`] selects a variable by `name` and
/// matches its value with the entry's `StringFilterProperty`; multiple entries
/// are ANDed (Camunda semantics). A variable absent from the instance is matched
/// against `None`, so an equality/`$like`/`$in` operator honestly excludes it
/// (rather than the field being silently ignored) while `$exists: false` still
/// matches — mirroring the `endDate` / `searchClusterVariables` convention.
pub fn match_instance_variables(
    filter: &Option<Vec<models::VariableValueFilterProperty>>,
    vars: Option<&std::collections::HashMap<String, String>>,
) -> bool {
    match filter {
        None => true,
        Some(entries) => entries.iter().all(|entry| {
            let value = vars.and_then(|m| m.get(&entry.name)).map(String::as_str);
            query::match_string_property(&entry.value, value)
        }),
    }
}

/// How a [`ProcessInstanceMatcher`] treats the filter's `state` field.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ProcessInstanceStatePolicy {
    /// Search: honour the supplied `state` predicate.
    HonourFilter,
    /// Process-instance batch operations: `state` is ignored and overridden to
    /// ACTIVE (`spec/process-instances.yaml:371-375`, `416-418`).
    ActiveOnly,
    /// Process-instance cancellation batch: `state` is ignored and overridden to
    /// ACTIVE or SUSPENDED (`spec/process-instances.yaml:443-445`).
    LiveOnly,
    /// Process-instance resumption batch (#3206): only SUSPENDED instances are
    /// eligible, enforced on top of the caller's `state` predicate, which is
    /// still honoured (top level and `$or` branches) so it can only narrow.
    SuspendedOnly,
    /// Process-instance suspension batch (#3206): only ACTIVE instances are
    /// eligible, enforced on top of the caller's `state` predicate, which is
    /// still honoured (top level and `$or` branches) so it can only narrow.
    ActiveHonourFilter,
    /// Process-instance deletion batch (#1948): only ENDED (COMPLETED or
    /// TERMINATED) instances are deletable, so that is enforced on top of the
    /// caller's `state` predicate — which is still honoured, so a
    /// `state = COMPLETED` filter never broadens to TERMINATED instances.
    EndedOnly,
    /// Process-definition element statistics (#3206): only instances still
    /// running (not COMPLETED or TERMINATED) count, enforced on top of the
    /// caller's `state` predicate, which is still honoured so it can only
    /// narrow. A completed instance's historical elements never stay in the
    /// totals.
    RunningHonourFilter,
}

impl ProcessInstanceStatePolicy {
    /// The process-instance states this policy can ever admit, as a
    /// superset-safe candidate narrowing pushed into the read model's
    /// `state` index (#4308). `None` = unconstrained (the caller's `state`
    /// predicate alone decides). Derived from the same gate as
    /// [`ProcessInstanceMatcher::matches`]; `candidate_states_cover_the_gate`
    /// pins the two together.
    pub fn candidate_states(self) -> Option<Vec<ProcessInstanceState>> {
        use ProcessInstanceState as S;
        match self {
            Self::HonourFilter => None,
            Self::ActiveOnly | Self::ActiveHonourFilter => Some(vec![S::Active]),
            Self::LiveOnly => Some(vec![S::Active, S::Suspended]),
            Self::SuspendedOnly => Some(vec![S::Suspended]),
            Self::EndedOnly => Some(vec![S::Completed, S::Terminated]),
            Self::RunningHonourFilter => Some(vec![S::Active, S::Terminating, S::Suspended]),
        }
    }
}

/// One AND-group of a process-instance filter (the top-level fields, or one
/// `$or` clause). Indexes are NOT per-group: they live once on the
/// [`ProcessInstanceMatcher`] so N `$or` clauses never build N copies.
pub struct ProcessInstanceFilterGroup {
    filter: models::ProcessInstanceFilter,
}

/// Query-level indexes shared by every group of one [`ProcessInstanceMatcher`].
pub struct ProcessInstanceIndexes {
    /// Root variables for the UNION of variable names referenced by the base
    /// filter and every `$or` clause — one scan, one map.
    variables: std::collections::HashMap<u64, std::collections::HashMap<String, String>>,
    /// Cross-entity (element / job / incident) index, built from the UNION of
    /// the base filter and every `$or` clause: the clause shape
    /// (`ProcessInstanceFilterFields`) carries the same cross-entity fields the
    /// top-level filter does, so a clause-only `elementId` / `hasRetriesLeft` /
    /// `errorMessage` must populate the index too — otherwise it matches
    /// against an empty index (missed matches, or overbroad `false` matches).
    cross: InstanceCrossEntityIndex,
}

/// The single process-instance filter predicate, shared by
/// `searchProcessInstances` and every process-instance batch creator so the
/// two can never drift. Honours every top-level field AND, when a non-empty
/// `$or` list is present, requires at least one clause to match (each clause an
/// AND of its own fields) — #1293.
pub struct ProcessInstanceMatcher {
    base: ProcessInstanceFilterGroup,
    or_clauses: Vec<ProcessInstanceFilterGroup>,
    indexes: ProcessInstanceIndexes,
}

impl ProcessInstanceMatcher {
    pub fn new<S: ReadSource + ?Sized>(filter: &models::ProcessInstanceFilter, store: &S) -> Self {
        let mut base = filter.clone();
        let clauses: Vec<models::ProcessInstanceFilter> = base
            .dollar_or
            .take()
            .unwrap_or_default()
            .into_iter()
            .map(process_instance_or_clause)
            .collect();
        let variable_names: std::collections::HashSet<String> = std::iter::once(&base)
            .chain(clauses.iter())
            .filter_map(|f| f.variables.as_ref())
            .flatten()
            .map(|e| e.name.clone())
            .collect();
        // One cross-entity index for the whole query, built from every group
        // that can carry element / job / incident predicates: the base filter
        // AND each `$or` clause (the clause schema carries the same fields).
        // `needs_elements` / `needs_jobs` / `needs_incidents` keep the build
        // lazy — a source table is loaded only when some group reads it.
        let index_groups: Vec<&models::ProcessInstanceFilter> =
            std::iter::once(&base).chain(clauses.iter()).collect();
        let indexes = ProcessInstanceIndexes {
            variables: root_variables_index(&variable_names, store),
            cross: if index_groups
                .iter()
                .any(|f| InstanceCrossEntityIndex::is_needed(f))
            {
                InstanceCrossEntityIndex::new(
                    &index_groups,
                    &InstanceCrossEntityIndex::sources_for(&index_groups, store),
                )
            } else {
                InstanceCrossEntityIndex::default()
            },
        };
        ProcessInstanceMatcher {
            base: ProcessInstanceFilterGroup { filter: base },
            or_clauses: clauses
                .into_iter()
                .map(|filter| ProcessInstanceFilterGroup { filter })
                .collect(),
            indexes,
        }
    }

    /// Whether any group of `filter` (the base filter or an `$or` clause) reads a facet
    /// backed by LIVE secondary tables (root variables, element instances,
    /// jobs, incidents) rather than the instance row itself. Rows that exist
    /// only in the terminal archive have no such secondary data, so for them
    /// these facets cannot be evaluated: a negated predicate (`$exists:false`,
    /// `$neq`, `hasRetriesLeft:false`) would match the ABSENT data and broaden
    /// the selection. Callers selecting archive-only rows must fail closed
    /// (exclude them) when this is `true` (#1948).
    pub fn reads_live_secondary_data(filter: &models::ProcessInstanceFilter) -> bool {
        let group_reads = |f: &models::ProcessInstanceFilter| {
            f.variables.as_ref().is_some_and(|v| !v.is_empty())
                || InstanceCrossEntityIndex::is_needed(f)
        };
        group_reads(filter)
            || filter
                .dollar_or
                .iter()
                .flatten()
                .any(|c| group_reads(&process_instance_or_clause(c.clone())))
    }

    pub fn matches(
        &self,
        inst: &readstore::ProcessInstanceRow,
        state_policy: ProcessInstanceStatePolicy,
        hierarchy: BatchHierarchyPolicy,
    ) -> bool {
        let state_ok = match state_policy {
            ProcessInstanceStatePolicy::HonourFilter => true,
            ProcessInstanceStatePolicy::ActiveOnly => {
                matches!(inst.state, ProcessInstanceState::Active)
            }
            ProcessInstanceStatePolicy::LiveOnly => matches!(
                inst.state,
                ProcessInstanceState::Active | ProcessInstanceState::Suspended
            ),
            ProcessInstanceStatePolicy::SuspendedOnly => {
                matches!(inst.state, ProcessInstanceState::Suspended)
            }
            ProcessInstanceStatePolicy::ActiveHonourFilter => {
                matches!(inst.state, ProcessInstanceState::Active)
            }
            ProcessInstanceStatePolicy::EndedOnly => matches!(
                inst.state,
                ProcessInstanceState::Completed | ProcessInstanceState::Terminated
            ),
            ProcessInstanceStatePolicy::RunningHonourFilter => !matches!(
                inst.state,
                ProcessInstanceState::Completed | ProcessInstanceState::Terminated
            ),
        };
        let root_ok = match hierarchy {
            BatchHierarchyPolicy::HonourFilters => true,
            // Cancellation: only root instances, never active children.
            BatchHierarchyPolicy::RootOnly => inst.parent_process_instance_key.is_none(),
        };
        state_ok
            && root_ok
            && match_process_instance_group(
                inst,
                &self.base,
                &self.indexes,
                state_policy,
                hierarchy,
            )
            && (self.or_clauses.is_empty()
                || self.or_clauses.iter().any(|g| {
                    match_process_instance_group(inst, g, &self.indexes, state_policy, hierarchy)
                }))
    }
}

/// Lifts one `$or` clause into a `ProcessInstanceFilter` (no nested `$or`).
/// Exhaustive destructuring: a field added to the clause schema fails to
/// compile here instead of being silently dropped.
pub fn process_instance_or_clause(
    c: models::ProcessInstanceFilterFields,
) -> models::ProcessInstanceFilter {
    let models::ProcessInstanceFilterFields {
        start_date,
        end_date,
        state,
        has_incident,
        suspended_date,
        tenant_id,
        variables,
        process_instance_key,
        parent_process_instance_key,
        parent_element_instance_key,
        batch_operation_id,
        batch_operation_key,
        error_message,
        has_retries_left,
        element_instance_state,
        element_id,
        has_element_instance_incident,
        incident_error_hash_code,
        tags,
        business_id,
        process_definition_id,
        process_definition_name,
        process_definition_version,
        process_definition_version_tag,
        process_definition_key,
    } = c;
    models::ProcessInstanceFilter {
        start_date,
        end_date,
        state,
        has_incident,
        suspended_date,
        tenant_id,
        variables,
        process_instance_key,
        parent_process_instance_key,
        parent_element_instance_key,
        batch_operation_id,
        batch_operation_key,
        error_message,
        has_retries_left,
        element_instance_state,
        element_id,
        has_element_instance_incident,
        incident_error_hash_code,
        tags,
        business_id,
        process_definition_id,
        process_definition_name,
        process_definition_version,
        process_definition_version_tag,
        process_definition_key,
        dollar_or: None,
    }
}

/// Indexes process-scoped (root) variables by instance, restricted to the
/// `requested` variable names; empty (no scan) when none are requested.
pub fn root_variables_index<S: ReadSource + ?Sized>(
    requested: &std::collections::HashSet<String>,
    store: &S,
) -> std::collections::HashMap<u64, std::collections::HashMap<String, String>> {
    let mut idx: std::collections::HashMap<u64, std::collections::HashMap<String, String>> =
        std::collections::HashMap::new();
    if requested.is_empty() {
        return idx;
    }
    // Only the requested names are read, via the `name` index (#1886).
    let pushdown = readstore::VariablePushdown {
        names: Some(requested.iter().cloned().collect()),
        ..Default::default()
    };
    for v in store.variables_matching(&pushdown) {
        // Root-scope only: a nested-scope variable has `scope_key != instance_key`.
        if v.scope_key == v.instance_key && requested.contains(&v.name) {
            idx.entry(v.instance_key)
                .or_default()
                .insert(v.name, v.value);
        }
    }
    idx
}

/// Evaluates one AND-group of process-instance filter fields.
pub fn match_process_instance_group(
    inst: &readstore::ProcessInstanceRow,
    g: &ProcessInstanceFilterGroup,
    idx: &ProcessInstanceIndexes,
    state_policy: ProcessInstanceStatePolicy,
    hierarchy: BatchHierarchyPolicy,
) -> bool {
    let f = &g.filter;
    let state_ok = match state_policy {
        ProcessInstanceStatePolicy::HonourFilter
        | ProcessInstanceStatePolicy::EndedOnly
        | ProcessInstanceStatePolicy::SuspendedOnly
        | ProcessInstanceStatePolicy::RunningHonourFilter
        | ProcessInstanceStatePolicy::ActiveHonourFilter => query::match_process_instance_state(
            &f.state,
            &process_instance_state_enum(inst.state).to_string(),
        ),
        // Overridden to ACTIVE by the caller; the supplied `state` is ignored.
        ProcessInstanceStatePolicy::ActiveOnly | ProcessInstanceStatePolicy::LiveOnly => true,
    };
    // Call-activity hierarchy filters (C8 parity, #977): a bare parent key
    // enumerates direct children; `$exists:false` selects top-level instances.
    // Cancellation (`RootOnly`) ignores them (the caller enforces root-only).
    let hierarchy_ok = match hierarchy {
        BatchHierarchyPolicy::HonourFilters => {
            query::match_process_instance_key_opt(
                &f.parent_process_instance_key,
                inst.parent_process_instance_key
                    .map(|k| k.to_string())
                    .as_deref(),
            ) && query::match_element_instance_key_opt(
                &f.parent_element_instance_key,
                inst.parent_element_instance_key
                    .map(|k| k.to_string())
                    .as_deref(),
            )
        }
        BatchHierarchyPolicy::RootOnly => true,
    };
    state_ok
        && hierarchy_ok
        && query::match_process_instance_key(&f.process_instance_key, &inst.key.to_string())
        && match_process_instance_definition(f, inst)
        && f.has_incident.is_none_or(|want| want == inst.has_incident)
        && query::match_date_time_ms(&f.start_date, Some(inst.start_date_ms as i64))
        // Set once the instance completes or is terminated (#3708).
        && query::match_date_time_ms(&f.end_date, inst.end_date_ms.map(|ms| ms as i64))
        && query::match_string_opt(&f.business_id, inst.business_id.as_deref())
        // `suspended_date_ms` is the single source of truth for suspension.
        && query::match_date_time_ms(
            &f.suspended_date,
            inst.suspended_date_ms.map(|ms| ms as i64),
        )
        // Single-tenant: every instance's `tenantId` is `<default>`.
        && query::match_string(&f.tenant_id, "<default>")
        // Never projected (always null in `process_instance_result`): matched
        // against an absent value.
        && query::match_string_opt(&f.process_definition_name, None)
        && query::match_string_opt(&f.process_definition_version_tag, None)
        && match_instance_variables(&f.variables, idx.variables.get(&inst.key))
        && match_instance_tags(&f.tags, &inst.tags)
        // Inherited element / job / incident / batch-operation filters.
        && match_instance_cross_entity_filters(f, inst.key, &idx.cross)
}

/// Matches the filter's process-definition fields (`processDefinitionKey`,
/// `processDefinitionId`, `processDefinitionVersion`) against an instance row.
/// The one definition matcher: [`match_process_instance_group`] uses it, and the
/// console's archived-history list (`include=archive`) applies it to cold rows,
/// so the hot and cold sides of a definition-filtered list cannot drift.
pub fn match_process_instance_definition(
    f: &models::ProcessInstanceFilter,
    inst: &readstore::ProcessInstanceRow,
) -> bool {
    query::match_process_definition_key(&f.process_definition_key, &inst.process_definition_key)
        && query::match_string(&f.process_definition_id, &inst.process_definition_id)
        && query::match_integer(&f.process_definition_version, Some(i64::from(inst.version)))
}

/// Matches the `tags` filter against an instance's carried tags. Every
/// requested tag must be present on the instance (AND semantics — a tag set
/// constrains to instances carrying the whole set, Camunda-style). An empty
/// filter set matches everything; an instance with no tags matches only an
/// absent/empty filter, never a non-empty one (so the field is honoured, not
/// silently ignored — the class that let a `tags: ["canary"]` migration select
/// untagged instances, #1551 review).
pub fn match_instance_tags(filter: &Option<Vec<models::Tag>>, instance_tags: &[String]) -> bool {
    match filter {
        None => true,
        Some(tags) => tags
            .iter()
            .all(|want| instance_tags.iter().any(|have| have == &want.0)),
    }
}

/// Projects a [`ProcessInstanceRow`] into the generated `ProcessInstanceResult`.
///
/// Surfaces the call-activity hierarchy (C8 parity): `parentProcessInstanceKey`
/// / `parentElementInstanceKey` carry the engine-tracked linkage for a child
/// spawned by a call activity (both null for a top-level instance), and
/// `rootProcessInstanceKey` is resolved by walking the parent chain to the
/// top-level ancestor (`roots`, memoised per request) — a top-level instance
/// reports its own key.
pub fn process_instance_result(
    instance: &readstore::ProcessInstanceRow,
    roots: &readstore::RootResolver,
) -> models::ProcessInstanceResult {
    let process_definition_id = instance.process_definition_id.clone();
    let version = instance.version;
    let process_definition_key = instance.process_definition_key.clone();

    let state_enum = process_instance_state_enum(instance.state);

    let start_date =
        chrono::DateTime::<chrono::Utc>::from_timestamp_millis(instance.start_date_ms as i64)
            .unwrap_or_else(epoch);

    let parent_process_instance_key = match instance.parent_process_instance_key {
        Some(k) => types::Nullable::Present(models::ProcessInstanceKey(k.to_string())),
        None => types::Nullable::Null,
    };
    let parent_element_instance_key = match instance.parent_element_instance_key {
        Some(k) => types::Nullable::Present(models::ElementInstanceKey(k.to_string())),
        None => types::Nullable::Null,
    };
    let root_process_instance_key = types::Nullable::Present(models::ProcessInstanceKey(
        roots.root_of_row(instance).to_string(),
    ));

    // Single source of truth: the read-model's `suspended_date_ms` column (also
    // what derives the `Suspended` state). Always present — a datetime while
    // suspended, null otherwise.
    let suspended_date = match instance.suspended_date_ms {
        Some(ms) => types::Nullable::Present(
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms as i64).unwrap_or_else(epoch),
        ),
        None => types::Nullable::Null,
    };

    let end_date = match instance.end_date_ms {
        Some(ms) => types::Nullable::Present(
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms as i64).unwrap_or_else(epoch),
        ),
        None => types::Nullable::Null,
    };

    models::ProcessInstanceResult {
        process_definition_id,
        process_definition_name: types::Nullable::Null,
        process_definition_version: version,
        process_definition_version_tag: types::Nullable::Null,
        start_date,
        end_date,
        state: state_enum,
        suspended_date,
        has_incident: instance.has_incident,
        tenant_id: "<default>".to_string(),
        process_instance_key: models::ProcessInstanceKey(instance.key.to_string()),
        process_definition_key: models::ProcessDefinitionKey(process_definition_key),
        parent_process_instance_key,
        parent_element_instance_key,
        root_process_instance_key,
        tags: instance.tags.clone().into_iter().map(models::Tag).collect(),
        business_id: instance
            .business_id
            .clone()
            .map(types::Nullable::Present)
            .unwrap_or(types::Nullable::Null),
        // Nano has no storage ordinals (8.11); `null` per the spec.
        storage_ordinal: types::Nullable::Null,
    }
}

/// Maps an engine [`ProcessInstanceState`] to the REST state enum.
pub fn process_instance_state_enum(
    state: ProcessInstanceState,
) -> models::ProcessInstanceStateEnum {
    match state {
        ProcessInstanceState::Active => models::ProcessInstanceStateEnum::Active,
        ProcessInstanceState::Completed => models::ProcessInstanceStateEnum::Completed,
        // The REST enum has no transient "terminating" state; an instance draining
        // its `canceling` task-listener chain (ADR 0037 §6) has already had its
        // tokens discarded and is on its way to `Terminated`, so it projects as
        // TERMINATED externally.
        ProcessInstanceState::Terminated | ProcessInstanceState::Terminating => {
            models::ProcessInstanceStateEnum::Terminated
        }
        ProcessInstanceState::Suspended => models::ProcessInstanceStateEnum::Suspended,
    }
}

/// A read-model business id (`None` when unset) as the REST `Nullable`.
pub fn nullable_business_id(id: Option<String>) -> types::Nullable<String> {
    id.map_or(types::Nullable::Null, types::Nullable::Present)
}

/// Maps a read-model [`readstore::ElementInstanceState`] to the REST element
/// instance state enum.
pub fn element_instance_state_enum(
    state: readstore::ElementInstanceState,
) -> models::ElementInstanceStateEnum {
    match state {
        readstore::ElementInstanceState::Active => models::ElementInstanceStateEnum::Active,
        readstore::ElementInstanceState::Completed => models::ElementInstanceStateEnum::Completed,
        readstore::ElementInstanceState::Terminated => models::ElementInstanceStateEnum::Terminated,
    }
}

/// The console's paged instance list over the shared matcher (#2169): bounded
/// newest-first pages, a pager total that tracks the filtered set, and the
/// state / has-incident dimensions combined with AND.
#[cfg(test)]
mod rows_page_tests {
    #![allow(clippy::unwrap_used, reason = "test")]
    use nanobpmn_engine_core::{Event, IncidentKind, Key};

    use super::{models, process_instance_rows_page, readstore::ReadStore};

    fn created(instance_key: Key) -> Event {
        created_of(instance_key, "p", 0, 0)
    }

    fn created_of(instance_key: Key, process_id: &str, definition_key: Key, version: i32) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: process_id.to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: definition_key,
            version,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    fn store_with(keys: std::ops::RangeInclusive<Key>) -> ReadStore {
        let store = ReadStore::open(None).unwrap();
        for k in keys {
            store.export(&[&created(k)]).unwrap();
        }
        store
    }

    fn filter(
        state: Option<models::ProcessInstanceStateEnum>,
        has_incident: Option<bool>,
    ) -> models::ProcessInstanceFilter {
        models::ProcessInstanceFilter {
            state: state.map(models::ProcessInstanceStateFilterProperty::ProcessInstanceStateEnum),
            has_incident,
            ..models::ProcessInstanceFilter::new()
        }
    }

    fn page(
        store: &ReadStore,
        f: Option<&models::ProcessInstanceFilter>,
        offset: usize,
        limit: usize,
    ) -> (Vec<Key>, usize) {
        let (rows, total) = process_instance_rows_page(store, f, offset, limit).unwrap();
        (rows.iter().map(|r| r.key).collect(), total)
    }

    /// The unfiltered fast path (pushed into SQL) and the matcher scan with an
    /// empty filter (which matches everything) must agree on every page.
    #[test]
    fn unfiltered_fast_path_matches_the_matcher_scan() {
        let store = store_with(1..=7);
        let empty = models::ProcessInstanceFilter::new();
        for offset in 0..9 {
            for limit in 0..9 {
                assert_eq!(
                    page(&store, None, offset, limit),
                    page(&store, Some(&empty), offset, limit),
                    "offset {offset} limit {limit}"
                );
            }
        }
    }

    #[test]
    fn returns_newest_first_bounded_pages() {
        let store = store_with(1..=5);
        assert_eq!(page(&store, None, 0, 2), (vec![5, 4], 5));
        assert_eq!(page(&store, None, 2, 2), (vec![3, 2], 5));
        assert_eq!(page(&store, None, 4, 2), (vec![1], 5));
        assert_eq!(page(&store, None, 6, 2), (vec![], 5));
    }

    #[test]
    fn applies_state_and_incident_filter_with_a_matching_total() {
        use models::ProcessInstanceStateEnum as S;
        let store = store_with(1..=5);
        for event in [
            Event::ProcessInstanceCompleted { instance_key: 2 },
            Event::ProcessInstanceCompleted { instance_key: 4 },
            Event::ProcessInstanceTerminated {
                instance_key: 1,
                terminated_at: 0,
            },
            Event::IncidentRaised {
                incident_key: 900,
                instance_key: 5,
                element_instance_key: 5001,
                element_id: "t".to_string(),
                kind: IncidentKind::JobNoRetries,
                reason: "boom".to_string(),
                job_key: Some(42),
                created_at: 5,
                redrive: None,
            },
        ] {
            store.export(&[&event]).unwrap();
        }
        // 1=Terminated, 2=Completed, 3=Active, 4=Completed, 5=Active(+incident).
        let at = |state, inc| page(&store, Some(&filter(state, inc)), 0, 50);
        assert_eq!(at(Some(S::Active), None), (vec![5, 3], 2));
        assert_eq!(at(Some(S::Completed), None), (vec![4, 2], 2));
        assert_eq!(at(Some(S::Terminated), None), (vec![1], 1));
        assert_eq!(at(None, Some(true)), (vec![5], 1));
        assert_eq!(at(Some(S::Active), Some(true)), (vec![5], 1));
        assert_eq!(at(Some(S::Completed), Some(true)), (vec![], 0));
        assert_eq!(at(None, None), (vec![5, 4, 3, 2, 1], 5));
        // Filtered paging stays offset-correct.
        assert_eq!(
            page(&store, Some(&filter(Some(S::Completed), None)), 1, 1),
            (vec![2], 2)
        );
    }

    #[test]
    fn state_filter_separates_active_from_suspended() {
        use models::ProcessInstanceStateEnum as S;
        let store = store_with(1..=3);
        store
            .export(&[&Event::ProcessInstanceSuspended {
                instance_key: 2,
                at: 1_700_000_000_000,
            }])
            .unwrap();
        let at = |state| page(&store, Some(&filter(Some(state), None)), 0, 50);
        assert_eq!(at(S::Active), (vec![3, 1], 2));
        assert_eq!(at(S::Suspended), (vec![2], 1));
        store
            .export(&[&Event::ProcessInstanceResumed { instance_key: 2 }])
            .unwrap();
        assert_eq!(at(S::Active), (vec![3, 2, 1], 3));
        assert_eq!(at(S::Suspended), (vec![], 0));
    }

    /// #3206: the suspension/resumption batch policies enforce eligibility
    /// AND honour the caller's `state` predicate, so `$neq` (top level or in
    /// an `$or` branch) narrows the batch instead of being discarded.
    #[test]
    fn batch_transition_policies_honour_the_state_predicate() {
        use models::ProcessInstanceStateEnum as S;

        use crate::process_instance::{
            BatchHierarchyPolicy, ProcessInstanceMatcher, ProcessInstanceStatePolicy,
        };
        let store = store_with(1..=3);
        store
            .export(&[&Event::ProcessInstanceSuspended {
                instance_key: 2,
                at: 1_700_000_000_000,
            }])
            .unwrap();
        let neq = |s: S| models::ProcessInstanceFilter {
            state: Some(
                models::ProcessInstanceStateFilterProperty::AdvancedProcessInstanceStateFilter(
                    models::AdvancedProcessInstanceStateFilter {
                        dollar_neq: Some(s),
                        ..models::AdvancedProcessInstanceStateFilter::new()
                    },
                ),
            ),
            ..models::ProcessInstanceFilter::new()
        };
        let hits = |f: &models::ProcessInstanceFilter, p| {
            let m = ProcessInstanceMatcher::new(f, &store);
            let mut keys: Vec<Key> = store
                .process_instances()
                .into_iter()
                .filter(|i| m.matches(i, p, BatchHierarchyPolicy::HonourFilters))
                .map(|i| i.key)
                .collect();
            keys.sort_unstable();
            keys
        };
        let empty = models::ProcessInstanceFilter::new();
        assert_eq!(
            hits(&empty, ProcessInstanceStatePolicy::SuspendedOnly),
            vec![2]
        );
        assert_eq!(
            hits(
                &neq(S::Suspended),
                ProcessInstanceStatePolicy::SuspendedOnly
            ),
            Vec::<Key>::new()
        );
        assert_eq!(
            hits(&empty, ProcessInstanceStatePolicy::ActiveHonourFilter),
            vec![1, 3]
        );
        assert_eq!(
            hits(
                &neq(S::Active),
                ProcessInstanceStatePolicy::ActiveHonourFilter
            ),
            Vec::<Key>::new()
        );
    }

    /// #4308: every state a policy's gate admits is in its pushed-down
    /// candidate set, so narrowing the candidates never drops a match.
    #[test]
    fn candidate_states_cover_the_gate() {
        use nanobpmn_engine_core::ProcessInstanceState as S;

        use crate::process_instance::{
            BatchHierarchyPolicy, ProcessInstanceMatcher, ProcessInstanceStatePolicy as P,
        };
        let store = store_with(1..=1);
        let row = store.process_instances().remove(0);
        let empty = models::ProcessInstanceFilter::new();
        let m = ProcessInstanceMatcher::new(&empty, &store);
        let policies = [
            P::HonourFilter,
            P::ActiveOnly,
            P::LiveOnly,
            P::SuspendedOnly,
            P::ActiveHonourFilter,
            P::EndedOnly,
            P::RunningHonourFilter,
        ];
        let states = [
            S::Active,
            S::Completed,
            S::Terminated,
            S::Terminating,
            S::Suspended,
        ];
        for p in policies {
            for state in states {
                let mut r = row.clone();
                r.state = state;
                let admitted = m.matches(&r, p, BatchHierarchyPolicy::HonourFilters);
                let candidate = p.candidate_states().is_none_or(|c| c.contains(&state));
                assert_eq!(admitted, candidate, "{p:?} / {state:?}");
            }
        }
    }

    /// #3206 review: definition statistics count only running instances —
    /// a COMPLETED or TERMINATED instance never contributes, with or without
    /// a `state` predicate — while the predicate still narrows.
    #[test]
    fn running_policy_excludes_ended_instances_and_honours_the_predicate() {
        use models::ProcessInstanceStateEnum as S;

        use crate::process_instance::{
            BatchHierarchyPolicy, ProcessInstanceMatcher, ProcessInstanceStatePolicy,
        };
        let store = store_with(1..=4);
        store
            .export(&[
                &Event::ProcessInstanceCompleted { instance_key: 2 },
                &Event::ProcessInstanceTerminated {
                    instance_key: 3,
                    terminated_at: 0,
                },
                &Event::ProcessInstanceSuspended {
                    instance_key: 4,
                    at: 1_700_000_000_000,
                },
            ])
            .unwrap();
        let hits = |f: &models::ProcessInstanceFilter| {
            let m = ProcessInstanceMatcher::new(f, &store);
            let mut keys: Vec<Key> = store
                .process_instances()
                .into_iter()
                .filter(|i| {
                    m.matches(
                        i,
                        ProcessInstanceStatePolicy::RunningHonourFilter,
                        BatchHierarchyPolicy::HonourFilters,
                    )
                })
                .map(|i| i.key)
                .collect();
            keys.sort_unstable();
            keys
        };
        assert_eq!(hits(&models::ProcessInstanceFilter::new()), vec![1, 4]);
        assert_eq!(hits(&filter(Some(S::Completed), None)), Vec::<Key>::new());
        assert_eq!(hits(&filter(Some(S::Suspended), None)), vec![4]);
    }

    /// The definition dimensions (#2874): key, id and version, alone and
    /// combined with state / incident, with a pager total over the filtered set.
    #[test]
    fn applies_definition_filters_combined_with_state_and_incident() {
        use models::ProcessInstanceStateEnum as S;
        let store = ReadStore::open(None).unwrap();
        // (key, process id, definition key, version)
        for (k, pid, dk, v) in [
            (1, "order", 10, 1),
            (2, "order", 11, 2),
            (3, "invoice", 20, 1),
            (4, "order", 11, 2),
            (5, "order", 10, 1),
        ] {
            store.export(&[&created_of(k, pid, dk, v)]).unwrap();
        }
        store
            .export(&[&Event::ProcessInstanceCompleted { instance_key: 4 }])
            .unwrap();
        let def = |id: Option<&str>, version: Option<i32>, key: Option<&str>| {
            models::ProcessInstanceFilter {
                process_definition_id: id
                    .map(|s| models::StringFilterProperty::String(s.to_string())),
                process_definition_version: version.map(models::IntegerFilterProperty::I32),
                process_definition_key: key.map(|k| {
                    models::ProcessDefinitionKeyFilterProperty::ProcessDefinitionKey(
                        models::ProcessDefinitionKey(k.to_string()),
                    )
                }),
                ..models::ProcessInstanceFilter::new()
            }
        };
        assert_eq!(
            page(&store, Some(&def(Some("order"), None, None)), 0, 50),
            (vec![5, 4, 2, 1], 4)
        );
        assert_eq!(
            page(&store, Some(&def(Some("order"), Some(2), None)), 0, 50),
            (vec![4, 2], 2)
        );
        assert_eq!(
            page(&store, Some(&def(None, None, Some("10"))), 0, 50),
            (vec![5, 1], 2)
        );
        assert_eq!(
            page(&store, Some(&def(Some("invoice"), Some(2), None)), 0, 50),
            (vec![], 0)
        );
        // Combined with state: order v2 and Active leaves only 2.
        let mut active = def(Some("order"), Some(2), None);
        active.state =
            Some(models::ProcessInstanceStateFilterProperty::ProcessInstanceStateEnum(S::Active));
        assert_eq!(page(&store, Some(&active), 0, 50), (vec![2], 1));
        // Combined with incident: no order instance carries one.
        let mut incident = def(Some("order"), None, None);
        incident.has_incident = Some(true);
        assert_eq!(page(&store, Some(&incident), 0, 50), (vec![], 0));
        // Paging stays offset-correct over the filtered set.
        assert_eq!(
            page(&store, Some(&def(Some("order"), None, None)), 1, 2),
            (vec![4, 2], 4)
        );
    }
}

/// #3103: `searchProcessInstances` must not scan (materialise) every instance
/// for a key lookup, a `state` filter or the default page. A counting
/// [`ReadSource`] records how many rows the pipeline pulled out of the store,
/// so a full scan fails the test deterministically (no timing).
#[cfg(test)]
mod scan_guard_tests {
    #![allow(clippy::unwrap_used, reason = "test")]
    use std::cell::Cell;

    use nanobpmn_engine_core::{Event, Key};

    use super::{
        ReadScope, models, process_instance_rows_page, readstore::ReadStore,
        search_process_instances, search_process_instances_visible,
    };
    use crate::source::ReadSource;

    const N: Key = 5_000;

    struct Counting<'a> {
        inner: &'a ReadStore,
        rows: Cell<usize>,
        /// The pools the requests pinned.
        pins: std::cell::RefCell<Vec<&'static str>>,
    }

    impl Counting<'_> {
        fn n<T>(&self, v: Vec<T>) -> Vec<T> {
            self.rows.set(self.rows.get() + v.len());
            v
        }
    }

    impl ReadSource for Counting<'_> {
        fn process_instance(&self, key: Key) -> Option<nanobpmn_read_model::ProcessInstanceRow> {
            self.inner.process_instance(key)
        }
        fn instance_total(&self) -> (usize, bool) {
            self.inner.instance_total()
        }
        fn is_split(&self) -> bool {
            self.inner.is_split()
        }
        fn pin(&self) -> nanobpmn_read_model::query::conn::Pins {
            self.pins.borrow_mut().push("read");
            self.inner.pin()
        }
        fn pin_scan(&self) -> nanobpmn_read_model::query::conn::Pins {
            self.pins.borrow_mut().push("scan");
            self.inner.pin_scan()
        }
        fn newest_process_instances(
            &self,
            offset: usize,
            limit: usize,
        ) -> Vec<nanobpmn_read_model::ProcessInstanceRow> {
            self.n(self.inner.newest_process_instances(offset, limit))
        }
        fn oldest_process_instances(
            &self,
            offset: usize,
            limit: usize,
        ) -> Vec<nanobpmn_read_model::ProcessInstanceRow> {
            self.n(self.inner.oldest_process_instances(offset, limit))
        }
        fn suspended_among(&self, keys: &[Key]) -> Vec<Key> {
            self.inner.suspended_among(keys)
        }
        fn variables_matching(
            &self,
            p: &nanobpmn_read_model::VariablePushdown,
        ) -> Vec<nanobpmn_read_model::VariableRow> {
            self.n(self.inner.variables_matching(p))
        }
        fn process_instances_matching(
            &self,
            p: &nanobpmn_read_model::RowPushdown,
        ) -> Vec<nanobpmn_read_model::ProcessInstanceRow> {
            self.n(self.inner.process_instances_matching(p))
        }
        fn element_instances_matching(
            &self,
            p: &nanobpmn_read_model::RowPushdown,
        ) -> Vec<nanobpmn_read_model::ElementInstanceRow> {
            self.n(self.inner.element_instances_matching(p))
        }
        fn jobs_matching(
            &self,
            p: &nanobpmn_read_model::RowPushdown,
        ) -> Vec<nanobpmn_read_model::JobRow> {
            self.n(self.inner.jobs_matching(p))
        }
        fn incidents_matching(
            &self,
            p: &nanobpmn_read_model::RowPushdown,
        ) -> Vec<nanobpmn_read_model::IncidentRow> {
            self.n(self.inner.incidents_matching(p))
        }
        fn user_tasks_matching(
            &self,
            p: &nanobpmn_read_model::RowPushdown,
        ) -> Vec<nanobpmn_read_model::UserTaskRow> {
            self.n(self.inner.user_tasks_matching(p))
        }
        fn select_keys(
            &self,
            resource: &nanobpmn_read_model::query::ResourceDecl,
            spec: &nanobpmn_read_model::query::QuerySpec,
            opts: nanobpmn_read_model::query::ReadOptions,
            residual: &mut nanobpmn_read_model::query::conn::ResidualFn<'_>,
        ) -> Result<
            (
                nanobpmn_read_model::query::Page<i64>,
                nanobpmn_read_model::query::QueryStats,
            ),
            nanobpmn_read_model::query::ReadModelError,
        > {
            self.inner.select_keys(resource, spec, opts, residual)
        }
        fn audit_logs_by_keys(&self, keys: &[Key]) -> Vec<nanobpmn_read_model::AuditLogRow> {
            self.inner.audit_logs_by_keys(keys)
        }
        fn resources_meta_by_keys(
            &self,
            keys: &[Key],
        ) -> Vec<nanobpmn_read_model::ResourceMetaRow> {
            self.inner.resources_meta_by_keys(keys)
        }
        fn form_by_key(&self, key: Key) -> Option<nanobpmn_read_model::FormRow> {
            self.inner.form_by_key(key)
        }
        fn resource_by_key_meta(&self, key: Key) -> Option<nanobpmn_read_model::ResourceMetaRow> {
            self.inner.resource_by_key_meta(key)
        }
    }

    fn created(instance_key: Key) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    /// `N` instances; every one not divisible by 50 is completed, so 100 stay
    /// active (the issue's ~87 active / ~5,000 total shape).
    fn store() -> ReadStore {
        let store = ReadStore::open(None).unwrap();
        let created: Vec<Event> = (1..=N).map(created).collect();
        let completed: Vec<Event> = (1..=N)
            .filter(|k| k % 50 != 0)
            .map(|instance_key| Event::ProcessInstanceCompleted { instance_key })
            .collect();
        store.export(&created.iter().collect::<Vec<_>>()).unwrap();
        store.export(&completed.iter().collect::<Vec<_>>()).unwrap();
        store
    }

    fn query(v: serde_json::Value) -> models::ProcessInstanceSearchQuery {
        serde_json::from_value(v).unwrap()
    }

    /// The rows pulled from the store and the result for `body`.
    fn run(
        store: &ReadStore,
        body: serde_json::Value,
    ) -> (usize, models::ProcessInstanceSearchQueryResult) {
        let counting = Counting {
            inner: store,
            rows: Cell::new(0),
            pins: std::cell::RefCell::default(),
        };
        let q = query(body);
        let result = search_process_instances(&counting, Some(&q)).unwrap();
        (counting.rows.get(), result)
    }

    fn keys(r: &models::ProcessInstanceSearchQueryResult) -> Vec<String> {
        r.items
            .iter()
            .map(|i| i.process_instance_key.0.clone())
            .collect()
    }

    /// #4392: a request that may read every instance leaves the readers of the
    /// indexed ones alone; one that an index bounds does not queue for a scan.
    #[test]
    fn a_request_pins_the_pool_of_what_it_reads() {
        let store = store();
        let some = ReadScope::Only(["p".to_string()].into());
        let pools = |body: serde_json::Value, visible: &ReadScope| {
            let counting = Counting {
                inner: &store,
                rows: Cell::new(0),
                pins: std::cell::RefCell::default(),
            };
            let q = query(body);
            search_process_instances_visible(&counting, Some(&q), visible).unwrap();
            let search = counting.pins.take();
            process_instance_rows_page(&counting, q.filter.as_ref(), 0, 5).unwrap();
            (search, counting.pins.take())
        };
        let all = &ReadScope::All;
        let key = serde_json::json!({"filter": {"processInstanceKey": "1234"}});
        let state = serde_json::json!({"filter": {"state": "COMPLETED"}});
        let joined = serde_json::json!({"filter": {
            "processInstanceKey": "1234", "variables": [{"name": "x", "value": "1"}]
        }});
        let none = serde_json::json!({});
        for (body, visible, search, page) in [
            (&none, all, "read", "read"),
            (&none, &some, "scan", "read"),
            (&key, all, "read", "read"),
            (&key, &some, "read", "read"),
            (&state, all, "scan", "scan"),
            (&joined, all, "scan", "scan"),
        ] {
            let got = pools(body.clone(), visible);
            assert_eq!(got, (vec![search], vec![page]), "{body} {visible:?}");
        }
    }

    #[test]
    fn key_lookup_reads_only_the_keyed_rows() {
        let store = store();
        for body in [
            serde_json::json!({"filter": {"processInstanceKey": "1234"}}),
            serde_json::json!({"filter": {"processInstanceKey": {"$in": ["1234"]}}, "page": {"limit": 1}}),
            serde_json::json!({"filter": {"processInstanceKey": {"$eq": "1234"}, "state": "COMPLETED"}}),
        ] {
            let (rows, r) = run(&store, body.clone());
            assert_eq!(keys(&r), vec!["1234".to_string()], "{body}");
            assert_eq!(rows, 1, "{body} must not scan; read {rows} rows");
        }
    }

    #[test]
    fn state_filter_reads_only_rows_in_that_state() {
        let store = store();
        let (rows, r) = run(&store, serde_json::json!({"filter": {"state": "ACTIVE"}}));
        assert_eq!(r.page.total_items, (N / 50) as i64);
        assert_eq!(rows, (N / 50) as usize, "state:ACTIVE read {rows} rows");
    }

    #[test]
    fn default_page_reads_only_the_page() {
        let store = store();
        for body in [
            serde_json::json!({}),
            serde_json::json!({"filter": {}}),
            serde_json::json!({"page": {"from": 4990, "limit": 20}}),
            serde_json::json!({"sort": [{"field": "processInstanceKey", "order": "DESC"}]}),
        ] {
            let (rows, r) = run(&store, body.clone());
            assert_eq!(r.page.total_items, N as i64, "{body}");
            assert!(rows <= 100, "{body} read {rows} rows");
        }
    }

    /// The store-paged fast path answers exactly like the general pipeline (a
    /// match-everything filter forces the latter) for every page shape.
    #[test]
    fn store_page_matches_the_general_pipeline() {
        let store = ReadStore::open(None).unwrap();
        for k in 1..=9 {
            store.export(&[&created(k)]).unwrap();
        }
        let all = serde_json::json!({"tenantId": "<default>"});
        let sorts = [
            None,
            Some(serde_json::json!([{"field": "processInstanceKey"}])),
            Some(serde_json::json!([{"field": "processInstanceKey", "order": "DESC"}])),
        ];
        let pages = [
            None,
            Some(serde_json::json!({"limit": 0})),
            Some(serde_json::json!({"limit": 4})),
            Some(serde_json::json!({"from": 3, "limit": 4})),
            Some(serde_json::json!({"from": 8, "limit": 4})),
            Some(serde_json::json!({"from": 20})),
        ];
        for sort in &sorts {
            for page in &pages {
                let mut fast = serde_json::json!({});
                if let Some(s) = sort {
                    fast["sort"] = s.clone();
                }
                if let Some(p) = page {
                    fast["page"] = p.clone();
                }
                let mut general = fast.clone();
                general["filter"] = all.clone();
                let (_, a) = run(&store, fast.clone());
                let (_, b) = run(&store, general);
                assert_eq!(a, b, "{fast}");
            }
        }
    }
}

#[cfg(test)]
mod end_date_tests {
    use super::*;

    fn row(key: u64, end_date_ms: Option<u64>) -> readstore::ProcessInstanceRow {
        readstore::ProcessInstanceRow {
            key,
            process_id: "p".into(),
            process_definition_id: "p".into(),
            process_definition_key: "1".into(),
            version: 1,
            state: if end_date_ms.is_some() {
                ProcessInstanceState::Completed
            } else {
                ProcessInstanceState::Active
            },
            start_date_ms: 1_000,
            has_incident: false,
            tags: Vec::new(),
            business_id: None,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
            suspended_date_ms: None,
            end_date_ms,
        }
    }

    /// #3708: `endDate` is projected, sortable and filterable.
    #[test]
    fn end_date_is_projected_sorted_and_filtered() {
        let roots = readstore::RootResolver::new(|_| None);
        let done = row(1, Some(5_000));
        let running = row(2, None);
        let projected = process_instance_result(&done, &roots).end_date;
        assert_eq!(
            projected,
            types::Nullable::Present(
                chrono::DateTime::<chrono::Utc>::from_timestamp_millis(5_000).unwrap()
            )
        );
        assert_eq!(
            process_instance_result(&running, &roots).end_date,
            types::Nullable::Null
        );
        assert!(matches!(
            process_instance_sort_val(&done, "endDate"),
            query::SortVal::Num(5_000)
        ));
        let filter = Some(models::DateTimeFilterProperty::DateTimeUtc(
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(5_000).unwrap(),
        ));
        assert!(query::match_date_time_ms(
            &filter,
            done.end_date_ms.map(|v| v as i64)
        ));
        assert!(!query::match_date_time_ms(
            &filter,
            running.end_date_ms.map(|v| v as i64)
        ));
    }

    /// #3708: the process-instance matcher itself honours `endDate`, so a
    /// regression that stops wiring the field (e.g. matching against `None`)
    /// is caught, not just the generic date helper.
    #[test]
    fn matcher_honours_end_date_filter() {
        let store = readstore::ReadStore::open(None).unwrap();
        let f = models::ProcessInstanceFilter {
            end_date: Some(models::DateTimeFilterProperty::DateTimeUtc(
                chrono::DateTime::<chrono::Utc>::from_timestamp_millis(5_000).unwrap(),
            )),
            ..models::ProcessInstanceFilter::new()
        };
        let m = ProcessInstanceMatcher::new(&f, &store);
        let hit = |r: &readstore::ProcessInstanceRow| {
            m.matches(
                r,
                ProcessInstanceStatePolicy::HonourFilter,
                BatchHierarchyPolicy::HonourFilters,
            )
        };
        assert!(hit(&row(1, Some(5_000))), "matching terminal instance");
        assert!(!hit(&row(2, Some(6_000))), "non-matching terminal instance");
        assert!(!hit(&row(3, None)), "running instance has no endDate");
    }
}

#[cfg(test)]
mod total_tests {
    use super::total_with_page;

    /// Only a count that stopped early is corrected by its page.
    #[test]
    fn a_page_corrects_a_total_that_is_a_lower_bound() {
        let of = |counted, offset, rows| total_with_page(counted, offset, 10, rows);
        assert_eq!(of((7, false), 20, 10), (7, false));
        assert_eq!(of((100, true), 20, 10), (100, true));
        assert_eq!(of((100, true), 200, 10), (210, true));
        assert_eq!(of((100, true), 200, 3), (203, false));
        assert_eq!(of((100, true), 200, 0), (100, true));
        assert_eq!(total_with_page((100, true), 200, 0, 0), (100, true));
    }
}
