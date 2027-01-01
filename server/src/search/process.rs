//! `process` search family handlers (ADR 0073, epic #3641).
//!
//! `main.rs` (and the generated API trait impl in `stub_impls.rs`) only
//! dispatch here. Both searches run on the read-model query layer: a request
//! whose filter and sort the layer declares (`read_model::query::resources::
//! process`) is compiled to one indexed keyset read of the page's keys
//! (`LIMIT n + 1`), and only the returned page's rows are fetched. Anything
//! the layer does not declare (`$or`, variables, cross-entity element / job /
//! incident predicates, range operators, multi-field sorts, offsets) falls
//! back to the in-memory matcher, which stays the reference.

use nanobpmn_engine_core::identity::read_scope::ReadScope;
use nanobpmn_search::process_instance::PageError;
use nanobpmn_search::readstore::query::resources::process::{
    PROCESS_DEFINITIONS, PROCESS_INSTANCES,
};
use nanobpmn_search::readstore::query::{
    self as qx, Cursor, PageDirection, Predicate, QuerySpec, ReadOptions, RowBudget, Sort, Value,
};

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

/// `u64` key <-> the layer's `i64` key column (bit-identical).
fn key_value(k: u64) -> i64 {
    i64::from_ne_bytes(k.to_ne_bytes())
}
/// Phase 2 of a layer search: the selected page's rows, or `None` to send
/// the request to the reference pipeline.
///
/// Selection (phase 1) and these point lookups do not share one read
/// snapshot, so a selected row can change state or be deleted in between.
/// A row that is now missing or no longer `matches` the filter would either
/// silently shorten the page or return an item outside its filter; either way
/// the page is not the answer, so the request falls back to the reference
/// (which reads every row in one pass). Shared by both process searches so no
/// layer path fetches without re-checking.
fn fetch_selected<R>(
    keys: &[u64],
    selected: &[Value],
    fetch: impl Fn(u64) -> Option<R>,
    matches: impl Fn(&R) -> bool,
    sort_value: impl Fn(&R) -> Option<Value>,
) -> Option<Vec<R>> {
    if keys.len() != selected.len() {
        return None;
    }
    let mut rows = Vec::with_capacity(keys.len());
    for (k, want) in keys.iter().zip(selected) {
        let row = fetch(*k)?;
        // A row whose sort value changed since selection would leave the
        // page out of order (and move the end cursor), so it fails closed
        // to the reference exactly like a row that no longer matches.
        if !matches(&row) || sort_value(&row).as_ref() != Some(want) {
            return None;
        }
        rows.push(row);
    }
    Some(rows)
}

/// The page, or the 400 of a request that no retry can serve. A failed read
/// is a 500.
macro_rules! instance_page {
    ($page:expr) => {
        match $page {
            Ok(page) => page,
            Err(e) if e.is_client_error() => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    e.detail(),
                )));
            }
            Err(e) => {
                tracing::error!(
                    route = "searchProcessInstances",
                    "search failed: {}",
                    e.detail()
                );
                return Err(());
            }
        }
    };
}

fn key_of(k: i64) -> u64 {
    u64::from_ne_bytes(k.to_ne_bytes())
}

/// Whether `key` is the canonical decimal form of a `u64`, so a numeric
/// comparison agrees with the reference's string comparison.
fn canonical_key(key: &str) -> Option<u64> {
    key.parse::<u64>().ok().filter(|n| n.to_string() == key)
}

/// The values of an equality / `$in` filter property (a bare value, or an
/// advanced filter using only `$eq` or only `$in`); `None` when it uses any
/// other operator, which the layer leaves to the reference matcher.
fn eq_in_values<T: serde::Serialize>(prop: &T) -> Option<Vec<serde_json::Value>> {
    match serde_json::to_value(prop).ok()? {
        serde_json::Value::Object(map) => {
            let mut set: Vec<(String, serde_json::Value)> =
                map.into_iter().filter(|(_, v)| !v.is_null()).collect();
            if set.len() != 1 {
                return None;
            }
            let (op, v) = set.pop()?;
            let values = match (op.as_str(), v) {
                ("$eq", v) => vec![v],
                ("$in", serde_json::Value::Array(vs)) => vs,
                _ => return None,
            };
            (!values.is_empty()).then_some(values)
        }
        serde_json::Value::Array(_) | serde_json::Value::Null => None,
        v => Some(vec![v]),
    }
}

fn texts(values: Vec<serde_json::Value>) -> Option<Vec<Value>> {
    values
        .into_iter()
        .map(|v| v.as_str().map(|s| Value::Text(s.to_string())))
        .collect()
}

fn keys(values: Vec<serde_json::Value>) -> Option<Vec<Value>> {
    values
        .into_iter()
        .map(|v| {
            v.as_str()
                .and_then(canonical_key)
                .map(|k| Value::Int(key_value(k)))
        })
        .collect()
}

fn ints(values: Vec<serde_json::Value>) -> Option<Vec<Value>> {
    values
        .into_iter()
        .map(|v| v.as_i64().map(Value::Int))
        .collect()
}

fn eq_or_in(field: &str, values: Vec<Value>) -> Predicate {
    if values.len() == 1 {
        Predicate::new(field, qx::Op::Eq, values)
    } else {
        Predicate::new(field, qx::Op::In, values)
    }
}

/// The layer predicates of a REST process-instance `state` filter. A
/// suspended instance keeps state code 0 with `suspended_date_ms` set, so
/// ACTIVE and SUSPENDED add the `suspended` discriminator.
fn instance_state_predicates(values: Vec<serde_json::Value>) -> Option<Vec<Predicate>> {
    let mut codes: Vec<Value> = Vec::new();
    let mut live: Option<bool> = None;
    for v in &values {
        match v.as_str()? {
            "COMPLETED" => codes.push(Value::Int(1)),
            "TERMINATED" => codes.extend([Value::Int(2), Value::Int(3)]),
            "ACTIVE" if live.is_none() => live = Some(false),
            "SUSPENDED" if live.is_none() => live = Some(true),
            _ => return None,
        }
    }
    match live {
        None => Some(vec![eq_or_in("state", codes)]),
        Some(suspended) if values.len() == 1 => Some(vec![
            Predicate::new("state", qx::Op::Eq, vec![Value::Int(0)]),
            Predicate::new(
                "suspended",
                qx::Op::Eq,
                vec![Value::Int(i64::from(suspended))],
            ),
        ]),
        // ACTIVE/SUSPENDED mixed with ended states is a disjunction.
        Some(_) => None,
    }
}

/// The layer predicates of a process-instance filter, or `None` when any
/// field needs the reference matcher.
fn instance_predicates(f: &models::ProcessInstanceFilter) -> Option<Vec<Predicate>> {
    let models::ProcessInstanceFilter {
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
        dollar_or,
    } = f;
    let unsupported = start_date.is_some()
        || end_date.is_some()
        || suspended_date.is_some()
        || tenant_id.is_some()
        || variables.is_some()
        || parent_process_instance_key.is_some()
        || parent_element_instance_key.is_some()
        || batch_operation_id.is_some()
        || batch_operation_key.is_some()
        || error_message.is_some()
        || has_retries_left.is_some()
        || element_instance_state.is_some()
        || element_id.is_some()
        || has_element_instance_incident.is_some()
        || incident_error_hash_code.is_some()
        || tags.is_some()
        || business_id.is_some()
        || process_definition_name.is_some()
        || process_definition_version_tag.is_some()
        || dollar_or.is_some();
    if unsupported {
        return None;
    }
    let mut out = Vec::new();
    if let Some(p) = process_instance_key {
        out.push(eq_or_in("processInstanceKey", keys(eq_in_values(p)?)?));
    }
    if let Some(p) = process_definition_id {
        out.push(eq_or_in("processDefinitionId", texts(eq_in_values(p)?)?));
    }
    if let Some(p) = process_definition_key {
        out.push(eq_or_in("processDefinitionKey", texts(eq_in_values(p)?)?));
    }
    if let Some(p) = process_definition_version {
        out.push(eq_or_in(
            "processDefinitionVersion",
            ints(eq_in_values(p)?)?,
        ));
    }
    if let Some(p) = state {
        out.extend(instance_state_predicates(eq_in_values(p)?)?);
    }
    if let Some(b) = has_incident {
        out.push(Predicate::new(
            "hasIncident",
            qx::Op::Eq,
            vec![Value::Int(i64::from(*b))],
        ));
    }
    Some(out)
}

/// The layer's value of an instance's sort field (as the layer stores it).
fn instance_sort_value(r: &readstore::ProcessInstanceRow, field: &str) -> Option<Value> {
    Some(match field {
        "processInstanceKey" => Value::Int(key_value(r.key)),
        "processDefinitionId" => Value::Text(r.process_definition_id.clone()),
        "startDate" => Value::Int(i64::try_from(r.start_date_ms).ok()?),
        "hasIncident" => Value::Int(i64::from(r.has_incident)),
        "processDefinitionVersion" => Value::Int(i64::from(r.version)),
        _ => return None,
    })
}

fn definition_sort_value(r: &readstore::ProcessDefinitionRow, field: &str) -> Option<Value> {
    Some(match field {
        "processDefinitionKey" => Value::Int(key_value(r.key)),
        "processDefinitionId" => Value::Text(r.process_id.clone()),
        "version" => Value::Int(i64::from(r.version)),
        _ => return None,
    })
}

/// The single declared sort of a request (`None`: the key order), or
/// `Err(())` when the request sorts on more than one field or on a field the
/// layer does not declare sortable.
fn single_sort(keys: &[query::SortKey], resource: &qx::ResourceDecl) -> Result<Option<Sort>, ()> {
    match keys {
        [] => Ok(None),
        [k] if resource
            .fields
            .iter()
            .any(|f| f.sortable && f.name == k.field) =>
        {
            Ok(Some(Sort {
                field: k.field.clone(),
                descending: k.descending,
            }))
        }
        _ => Err(()),
    }
}

/// A keyset page request: the cursor key and direction, and the page size;
/// `Ok(None)` for an offset page (served by the reference pipeline).
#[allow(
    clippy::type_complexity,
    reason = "a local triple, named by its single caller"
)]
fn keyset_request(
    page: Option<&models::SearchQueryPageRequest>,
) -> Result<Option<(Option<u64>, PageDirection, usize)>, query::InvalidCursor> {
    if let Some(models::SearchQueryPageRequest::CursorBackwardPagination(p)) = page {
        let limit =
            query::positional_window(Some(&models::SearchQueryPageRequest::LimitPagination(
                models::LimitPagination { limit: p.limit },
            )))
            .map_or(0, |(_, l)| l);
        let before = match p.before.as_deref() {
            None => None,
            Some(c) => {
                Some(query::decode_cursor(c).ok_or(query::InvalidCursor { field: "before" })?)
            }
        };
        // No backward cursor: the first page, as `query::paginate` serves it.
        let direction = if before.is_some() {
            PageDirection::Before
        } else {
            PageDirection::After
        };
        return Ok(Some((before, direction, limit)));
    }
    Ok(query::keyset_window::<u64>(page)?
        .map(|(after, limit)| (after, PageDirection::After, limit)))
}

/// One layer-paged result: the page's keys, whether rows follow it, and the
/// `(totalItems, hasMoreTotalItems)` the keyset read can state.
pub(super) struct KeyPage {
    pub(super) keys: Vec<u64>,
    /// Each key's sort value as selected (the key itself in key order).
    sort_values: Vec<Value>,
    total: i64,
    has_more_total: bool,
}

/// Runs one compiled keyset read. `Ok(None)` when the layer refused the spec
/// (or its budget), so the caller answers from the reference. Over the budget
/// of a split store is an error: the reference would read the whole history.
pub(super) fn process_key_page(
    source: &impl nanobpmn_search::source::ReadSource,
    route: &str,
    resource: &qx::ResourceDecl,
    mut spec: QuerySpec,
    cursor: Option<Cursor>,
) -> Result<Option<KeyPage>, PageError> {
    let after_cursor = cursor.is_some();
    spec.cursor = cursor;
    let opts = ReadOptions {
        budget: RowBudget(spec.limit.saturating_add(1)),
        explain: false,
        split: Some(qx::Allowance::for_files(spec.limit.saturating_add(1))),
    };
    let started = std::time::Instant::now();
    let (page, stats) = match source.select_keys(resource, &spec, opts, &mut |_, _, _| Ok(true)) {
        Ok(read) => read,
        Err(e @ qx::ReadModelError::RowBudgetExceeded { .. }) if source.is_split() => {
            return Err(PageError::Read(e));
        }
        Err(_) => return Ok(None),
    };
    super::observe_query(route, &stats, started.elapsed());
    let seen = i64::try_from(page.items.len()).unwrap_or(i64::MAX);
    // Exact only when the page holds every match; otherwise the matches
    // seen are a lower bound, flagged by `hasMoreTotalItems`.
    let inexact = page.has_more || after_cursor;
    Ok(Some(KeyPage {
        keys: page.items.into_iter().map(key_of).collect(),
        sort_values: page
            .rows
            .into_iter()
            .map(|c| c.sort_values.into_iter().next().unwrap_or(Value::Null))
            .collect(),
        total: seen.saturating_add(i64::from(page.has_more)),
        has_more_total: inexact,
    }))
}

impl ServerImpl {
    pub(crate) async fn search_process_instances_impl(
        &self,
        body: &Option<models::ProcessInstanceSearchQuery>,
    ) -> Result<apis::process_instance::SearchProcessInstancesResponse, ()> {
        use apis::process_instance::SearchProcessInstancesResponse as Resp;
        let query_body = body.as_ref();
        // #2704: a caller restricted to some processes is answered by the
        // reference pipeline with the restriction inside the match.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        if !visible.is_all() {
            // A restricted search may walk the whole table: scan admission on
            // a blocking worker, never a Tokio worker (#4392), unless an index
            // narrows it to a few rows.
            let selective = process_instance_fallback_is_selective(query_body);
            let server = self.clone();
            let body = body.clone();
            return super::read_blocking(selective, move || {
                Ok(Resp::Status200_TheProcessInstanceSearchResult(
                    instance_page!(
                        nanobpmn_search::process_instance::search_process_instances_visible(
                            &server.read_source(),
                            body.as_ref(),
                            &visible,
                        )
                    ),
                ))
            })
            .await?;
        }
        let filter = query_body.and_then(|q| q.filter.as_ref());
        let unfiltered = filter.is_none_or(|f| *f == models::ProcessInstanceFilter::new());
        let page_request = query_body.and_then(|q| q.page.as_ref());
        let sort_keys = query::sort_keys(
            query_body.and_then(|q| q.sort.as_ref()),
            |r: &models::ProcessInstanceSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        let window = page_or_400!(keyset_request(page_request), Resp);
        // The unfiltered default page keeps the reference's O(1) exact total.
        // Only a positional page: a cursor walk (even its first, `after:
        // null` page) stays page-bounded on the layer.
        let positional_unfiltered = unfiltered
            && sort_keys.is_empty()
            && !matches!(
                page_request,
                Some(
                    models::SearchQueryPageRequest::CursorForwardPagination(_)
                        | models::SearchQueryPageRequest::CursorBackwardPagination(_)
                )
            )
            && matches!(window, Some((None, PageDirection::After, _)));
        let plan = match (
            window,
            filter.map_or(Some(Vec::new()), instance_predicates),
            single_sort(&sort_keys, &PROCESS_INSTANCES),
        ) {
            (Some(w), Some(p), Ok(s)) if !positional_unfiltered => Some((w, p, s)),
            _ => None,
        };
        // The in-memory reference predicate: a cursor row and every fetched
        // row must satisfy it.
        let instance_matches = |r: &readstore::ProcessInstanceRow| {
            filter.is_none_or(|f| {
                nanobpmn_search::process_instance::ProcessInstanceMatcher::new(
                    f,
                    &self.read_source(),
                )
                .matches(
                    r,
                    nanobpmn_search::process_instance::ProcessInstanceStatePolicy::HonourFilter,
                    nanobpmn_search::process_instance::BatchHierarchyPolicy::HonourFilters,
                )
            })
        };
        if let Some(((cursor_key, direction, limit), predicates, sort)) = plan {
            // One snapshot over the selection and the rows (ADR 0075, Q5).
            let _snapshot = self.store.pin();
            let cursor = match cursor_key {
                None => None,
                Some(k) => {
                    let field = if direction == PageDirection::Before {
                        "before"
                    } else {
                        "after"
                    };
                    // Seek from the sort value the previous page read
                    // (#4235), not the row's current one: a boundary row
                    // whose sort value changed since would move the seek
                    // and skip or repeat the rows in between.
                    let pinned = query::pinned_values(
                        page_request,
                        &sort_keys,
                        nanobpmn_search::process_instance::process_instance_sort_field,
                    )
                    .map(|sort_values| Cursor {
                        sort_values,
                        key: key_value(k),
                    })
                    .and_then(|c| query::seekable(&PROCESS_INSTANCES, sort.as_slice(), c));
                    if pinned.is_some() {
                        pinned
                    } else {
                        // As in the reference, a key-only cursor must name a
                        // row this search matches.
                        let row = self.store.process_instance(k).filter(instance_matches);
                        let Some(row) = row else {
                            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                                ProblemKind::InvalidArgument,
                                query::InvalidCursor { field }.detail(),
                            )));
                        };
                        let sort_value = match &sort {
                            Some(s) => instance_sort_value(&row, &s.field),
                            None => Some(Value::Int(key_value(row.key))),
                        };
                        sort_value.map(|sort_value| Cursor {
                            sort_values: vec![sort_value],
                            key: key_value(row.key),
                        })
                    }
                }
            };
            let sort_field = sort.as_ref().map(|s| s.field.clone());
            let spec = QuerySpec {
                predicates,
                sort: sort.into_iter().collect(),
                cursor: None,
                direction,
                limit,
            };
            if (cursor_key.is_none() || cursor.is_some())
                && let Some(page) = instance_page!(process_key_page(
                    &self.read_source(),
                    "searchProcessInstances",
                    &PROCESS_INSTANCES,
                    spec,
                    cursor,
                ))
                && let Some(rows) = fetch_selected(
                    &page.keys,
                    &page.sort_values,
                    |k| self.store.process_instance(k),
                    instance_matches,
                    |r| match &sort_field {
                        Some(f) => instance_sort_value(r, f),
                        None => Some(Value::Int(key_value(r.key))),
                    },
                )
            {
                let roots = readstore::RootResolver::new(|k| self.store.process_instance(k));
                // Pins the sort value in the cursors (#4235); `fetch_selected`
                // kept only rows still holding the value they were selected by.
                let mut response = query::pinned_page_response(
                    page.total,
                    &sort_keys,
                    "processInstanceKey",
                    &rows,
                    |r| r.key,
                    nanobpmn_search::process_instance::process_instance_sort_val,
                );
                response.has_more_total_items = page.has_more_total;
                let items = rows
                    .iter()
                    .map(|r| nanobpmn_search::process_instance::process_instance_result(r, &roots))
                    .collect();
                return Ok(Resp::Status200_TheProcessInstanceSearchResult(
                    models::ProcessInstanceSearchQueryResult::new(response, items),
                ));
            }
        }
        // The whole-table fallback: scan admission on a blocking worker
        // (#4392). Every page the unfiltered key-ordered fast path serves
        // (an indexed page plus the O(1) count, at any offset) and a
        // key-narrowed filter never walk the table, so they skip it.
        let selective = unrestricted_instance_fallback_is_selective(query_body);
        let server = self.clone();
        let body = body.clone();
        super::read_blocking(selective, move || {
            Ok(Resp::Status200_TheProcessInstanceSearchResult(
                instance_page!(
                    nanobpmn_search::process_instance::search_process_instances_visible(
                        &server.read_source(),
                        body.as_ref(),
                        &visible,
                    )
                ),
            ))
        })
        .await?
    }

    /// Searches deployed process definitions. Every deployed version of each
    /// process id is retained and searchable (Camunda/Zeebe parity); the
    /// `isLatestVersion` filter narrows to the highest version per id via the
    /// `is_latest` discriminator computed by the read store.
    pub(crate) async fn search_process_definitions_impl(
        &self,
        body: &Option<models::ProcessDefinitionSearchQuery>,
    ) -> Result<apis::process_definition::SearchProcessDefinitionsResponse, ()> {
        self.search_process_definitions_windowed(body, DEFINITION_WINDOW)
            .await
    }

    /// [`Self::search_process_definitions_impl`] with the unrestricted
    /// fallback's definition window as a parameter (tests shrink it).
    async fn search_process_definitions_windowed(
        &self,
        body: &Option<models::ProcessDefinitionSearchQuery>,
        window: usize,
    ) -> Result<apis::process_definition::SearchProcessDefinitionsResponse, ()> {
        use apis::process_definition::SearchProcessDefinitionsResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        if let Some(state) = filter.and_then(|f| f.state.as_deref())
            && !PROCESS_DEFINITION_STATES.contains(&state)
        {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!(
                    "unknown process definition state '{state}'; expected one of {}",
                    PROCESS_DEFINITION_STATES.join(", ")
                ),
            )));
        }
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::ProcessDefinitionSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        let page_request = body.as_ref().and_then(|q| q.page.as_ref());
        // #2704: a caller restricted to some processes is answered by the
        // in-memory pipeline with the restriction inside the match.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessDefinition)
            .await;
        if let Some(result) = visible
            .is_all()
            .then(|| self.process_definitions_on_layer(filter, &sort, page_request))
            .flatten()
        {
            return Ok(match result {
                Ok(r) => Resp::Status200_TheProcessDefinitionSearchResult(r),
                Err(e) => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    e.detail(),
                )),
            });
        }
        // A restricted caller sees only its granted process ids: read just
        // those, keyed by process id (#4309). An unrestricted request the
        // layer cannot express reads a bounded window of definitions (#4325):
        // never more than the window's rows, and a deployment past it is
        // asked to narrow the request rather than loading the whole table.
        let definitions = match &visible {
            ReadScope::Only(ids) => {
                let ids: Vec<String> = ids.iter().cloned().collect();
                match self.store.process_definitions_by_process_ids(&ids) {
                    Ok(rows) => rows,
                    Err(e) => {
                        tracing::error!(error = %e, "searchProcessDefinitions: keyed read failed");
                        return Err(());
                    }
                }
            }
            ReadScope::All => match self.store.process_definitions_within(window) {
                Ok(Some(rows)) => rows,
                Ok(None) => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        definition_window_exceeded(window),
                    )));
                }
                Err(e) => {
                    tracing::error!(error = %e, "searchProcessDefinitions: windowed read failed");
                    return Err(());
                }
            },
        };
        let mut matched: Vec<&readstore::ProcessDefinitionRow> = definitions
            .iter()
            .filter(|d| visible.admits(&d.process_id))
            .filter(|d| filter.is_none_or(|f| definition_matches(f, d)))
            .collect();
        query::sort_items(&mut matched, &sort, definition_sort_val, |d| d.key);

        let sorted: Vec<(u64, &readstore::ProcessDefinitionRow)> =
            matched.into_iter().map(|d| (d.key, d)).collect();
        let page = page_or_400!(query::paginate(sorted, page_request), Resp);
        let items: Vec<models::ProcessDefinitionResult> = page
            .items
            .into_iter()
            .map(process_definition_result)
            .collect();

        Ok(Resp::Status200_TheProcessDefinitionSearchResult(
            models::ProcessDefinitionSearchQueryResult::new(page.response, items),
        ))
    }

    /// The definition search on the query layer, or `None` when the request
    /// needs the reference pipeline: a filter or sort the layer does not
    /// declare, an offset page, `isLatestVersion` (the latest version is a
    /// cross-shard fact, recomputed over the union by the read model), or a
    /// node holding no shard (definitions come from its mirror).
    fn process_definitions_on_layer(
        &self,
        filter: Option<&models::ProcessDefinitionFilter>,
        sort_keys: &[query::SortKey],
        page_request: Option<&models::SearchQueryPageRequest>,
    ) -> Option<Result<models::ProcessDefinitionSearchQueryResult, query::InvalidCursor>> {
        if self.store.shard_count() == 0 {
            return None;
        }
        let _snapshot = self.store.pin();
        let (cursor_key, direction, limit) = match keyset_request(page_request) {
            Err(e) => return Some(Err(e)),
            Ok(w) => w?,
        };
        let predicates = match filter {
            None => Vec::new(),
            Some(f) => definition_predicates(f)?,
        };
        let sort = single_sort(sort_keys, &PROCESS_DEFINITIONS).ok()?;
        let cursor = match cursor_key {
            None => None,
            Some(k) => {
                let field = if direction == PageDirection::Before {
                    "before"
                } else {
                    "after"
                };
                let row = self
                    .store
                    .process_definition_by_key(k)
                    .filter(|d| filter.is_none_or(|f| definition_matches(f, d)));
                let Some(row) = row else {
                    return Some(Err(query::InvalidCursor { field }));
                };
                let sort_value = match &sort {
                    Some(s) => definition_sort_value(&row, &s.field)?,
                    None => Value::Int(key_value(row.key)),
                };
                Some(Cursor {
                    sort_values: vec![sort_value],
                    key: key_value(row.key),
                })
            }
        };
        let sort_field = sort.as_ref().map(|s| s.field.clone());
        let spec = QuerySpec {
            predicates,
            sort: sort.into_iter().collect(),
            cursor: None,
            direction,
            limit,
        };
        // Definitions are never in the files of a split store, so no page of
        // them runs out of its allowance.
        let page = process_key_page(
            &self.read_source(),
            "searchProcessDefinitions",
            &PROCESS_DEFINITIONS,
            spec,
            cursor,
        )
        .ok()??;
        // The layer selects from every shard's projection but the fetch reads
        // the canonical (deduplicated) copy; under projection lag the two can
        // disagree. The reference dedups before filtering, so any fetched row
        // that is missing or fails the filter sends the request to it.
        let rows = fetch_selected(
            &page.keys,
            &page.sort_values,
            |k| self.store.process_definition_by_key(k),
            |row| filter.is_none_or(|f| definition_matches(f, row)),
            |row| match &sort_field {
                Some(f) => definition_sort_value(row, f),
                None => Some(Value::Int(key_value(row.key))),
            },
        )?;
        let mut response = query::page_response(
            page.total,
            rows.first().map(|r| r.key),
            rows.last().map(|r| r.key),
        );
        response.has_more_total_items = page.has_more_total;
        let items = rows.iter().map(process_definition_result).collect();
        Some(Ok(models::ProcessDefinitionSearchQueryResult::new(
            response, items,
        )))
    }
}

/// Most definitions the in-memory definition search reads for a request the
/// query layer cannot express (#4325): the shared capped-total window.
const DEFINITION_WINDOW: usize = crate::search::remaining::layer::TOTAL_CAP;

/// The rejection detail when the deployed definitions exceed
/// the fallback window for a request the query layer cannot serve.
fn definition_window_exceeded(window: usize) -> String {
    format!(
        "more than {window} process definitions are deployed; this search \
         (offset paging, isLatestVersion, or a filter or sort the query layer does not \
         support) cannot be served over them. Send the request to a node that owns \
         partitions, using cursor paging and only the filters and sorts the query \
         layer supports (processDefinitionId, processDefinitionKey, version or state); \
         a shard-less observer always serves this search from the bounded window"
    )
}

/// The reference definition sort projection (every spec sort field).
fn definition_sort_val(d: &&readstore::ProcessDefinitionRow, field: &str) -> query::SortVal {
    match field {
        "processDefinitionId" => query::SortVal::Str(d.process_id.clone()),
        "name" => query::SortVal::Str(d.name.clone().unwrap_or_else(|| d.process_id.clone())),
        "version" => query::SortVal::Num(d.version as i128),
        // Derived exactly as `process_definition_result` projects it.
        "resourceName" => query::SortVal::Str(resource_name(&d.process_id)),
        // Constant in Nano: `versionTag` is always projected null, so every
        // row ties and the definition-key tiebreak orders them.
        "versionTag" => query::SortVal::Num(0),
        "processDefinitionKey" => query::SortVal::Num(d.key as i128),
        "tenantId" => query::SortVal::Str("<default>".to_string()),
        _ => query::SortVal::Num(d.key as i128),
    }
}

/// The reference definition predicate (the in-memory matcher).
fn definition_matches(
    f: &models::ProcessDefinitionFilter,
    d: &readstore::ProcessDefinitionRow,
) -> bool {
    let id = &d.process_id;
    // `name` matches against the BPMN process display name (which may be
    // absent, i.e. no match for a value/`$like` filter), distinct from the
    // id. `resourceName` and `versionTag` are not projected by the engine,
    // so those filters match their best proxy or exclude when we hold no
    // value.
    query::match_string_opt(&f.name, d.name.as_deref())
        && query::match_string(&f.process_definition_id, id)
        && f.process_definition_key
            .as_ref()
            .is_none_or(|k| k.0 == d.key.to_string())
        && f.version.is_none_or(|v| v == d.version)
        && f.resource_name
            .as_ref()
            .is_none_or(|r| *r == resource_name(id))
        && f.version_tag.is_none()
        && f.has_start_form.is_none_or(|want| !want)
        // Every deployed version is searchable; `isLatestVersion` filters to
        // the highest version per id (computed by the read store).
        && f.is_latest_version.is_none_or(|want| want == d.is_latest)
        && f.state
            .as_deref()
            .is_none_or(|want| want == process_definition_state(d))
}

/// The layer predicates of a definition filter, or `None` when a field needs
/// the reference matcher.
fn definition_predicates(f: &models::ProcessDefinitionFilter) -> Option<Vec<Predicate>> {
    let models::ProcessDefinitionFilter {
        name,
        is_latest_version,
        resource_name,
        version,
        version_tag,
        process_definition_id,
        tenant_id,
        process_definition_key,
        has_start_form,
        state,
    } = f;
    if name.is_some()
        || is_latest_version.is_some()
        || resource_name.is_some()
        || version_tag.is_some()
        || tenant_id.is_some()
        || has_start_form.is_some()
    {
        return None;
    }
    let mut out = Vec::new();
    if let Some(p) = process_definition_id {
        out.push(eq_or_in("processDefinitionId", texts(eq_in_values(p)?)?));
    }
    if let Some(k) = process_definition_key {
        out.push(Predicate::new(
            "processDefinitionKey",
            qx::Op::Eq,
            vec![Value::Int(key_value(canonical_key(&k.0)?))],
        ));
    }
    if let Some(v) = version {
        out.push(Predicate::new(
            "version",
            qx::Op::Eq,
            vec![Value::Int(i64::from(*v))],
        ));
    }
    match state.as_deref() {
        None => {}
        Some("ACTIVE") => out.push(Predicate::new("suspended", qx::Op::Eq, vec![Value::Int(0)])),
        Some("SUSPENDED") => out.push(Predicate::new("suspended", qx::Op::Eq, vec![Value::Int(1)])),
        Some(_) => return None,
    }
    Some(out)
}

#[cfg(test)]
#[path = "process/tests.rs"]
mod tests;

/// [`process_instance_fallback_is_selective`] for an unrestricted caller:
/// also every request the unfiltered key-ordered fast path serves, by that
/// path's own eligibility check (#4392), unless its offset is deep enough
/// that walking the skipped rows is itself a scan.
fn unrestricted_instance_fallback_is_selective(
    body: Option<&models::ProcessInstanceSearchQuery>,
) -> bool {
    nanobpmn_search::process_instance::is_bounded_unfiltered_store_page(body)
        || process_instance_fallback_is_selective(body)
}

/// Whether the process-instance fallback reads a few rows, by the decision the
/// search picks its connection with (#4392).
fn process_instance_fallback_is_selective(
    body: Option<&models::ProcessInstanceSearchQuery>,
) -> bool {
    nanobpmn_search::process_instance::filter_is_selective(body.and_then(|q| q.filter.as_ref()))
}
