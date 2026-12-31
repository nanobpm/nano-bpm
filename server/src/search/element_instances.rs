//! `element_instances` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

use nanobpmn_engine_core::identity::read_scope::ReadScope;
use nanobpmn_read_model::hold;

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

impl ServerImpl {
    /// Searches incidents scoped to a single "root" element instance (path
    /// parameter): the element instance itself plus every element instance
    /// contained transitively within its variable/token scope subtree (embedded
    /// sub-processes, multi-instance bodies). Nano expands call activities inline
    /// at deploy time, so this subtree — not a separate child process instance —
    /// is where a call activity's incidents live. Reuses the incident read model
    /// and the same `IncidentSearchQuery` filter algebra as `searchIncidents`,
    /// intersecting matches with the scope subtree. Returns 404 when the path
    /// element instance is unknown to this node's read model.
    pub(crate) async fn search_element_instance_incidents_impl(
        &self,
        path_params: &models::SearchElementInstanceIncidentsPathParams,
        body: &models::IncidentSearchQuery,
    ) -> Result<apis::element_instance::SearchElementInstanceIncidentsResponse, ()> {
        use apis::element_instance::SearchElementInstanceIncidentsResponse as Resp;

        let root_key: u64 = match path_params.element_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheElementInstanceWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!(
                            "Element instance key '{}' is not a valid key.",
                            path_params.element_instance_key
                        ),
                    )),
                );
            }
        };

        // Point read of the root, then only its process instance's rows
        // (an instance-scoped indexed read), never the whole table.
        let Some(root) = self.store.element_instance(root_key) else {
            return Ok(
                Resp::Status404_TheElementInstanceWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No element instance with key {root_key}."),
                )),
            );
        };

        // #2704: incidents of a process the caller cannot read are `403`,
        // as the top-level incident search hides them.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        if !visible.admits(&root.process_definition_id) {
            return Ok(Resp::Status403_Forbidden(
                crate::read_authz::ReadFamily::ProcessInstance.forbidden(),
            ));
        }

        // Transitive scope-subtree closure rooted at `root_key`: an element
        // instance is contained if it *is* the root or its enclosing scope is
        // already contained. All descendants share the root's process instance,
        // so only that instance's rows are read. Build a scope→children
        // adjacency once and walk it with a single BFS (O(n)).
        let mut children: std::collections::HashMap<u64, Vec<u64>> =
            std::collections::HashMap::new();
        for ei in self.store.element_instances_of_instance(root.instance_key) {
            children
                .entry(ei.scope_key)
                .or_default()
                .push(ei.element_instance_key);
        }
        let mut contained: std::collections::HashSet<u64> = std::collections::HashSet::new();
        let mut frontier = vec![root_key];
        contained.insert(root_key);
        while let Some(scope) = frontier.pop() {
            if let Some(kids) = children.get(&scope) {
                for &child in kids {
                    if contained.insert(child) {
                        frontier.push(child);
                    }
                }
            }
        }

        Ok(Resp::Status200_TheElementInstanceIncidentSearchResult(
            page_or_400!(
                nanobpmn_search::incident::search_incident_rows(
                    &self.store.incidents_matching(&readstore::RowPushdown {
                        instance_keys: Some(vec![root.instance_key]),
                        ..readstore::RowPushdown::default()
                    }),
                    Some(body),
                    // A migrated subtree can hold incidents of another
                    // process: hide those as the top-level search does.
                    |inc| {
                        contained.contains(&inc.element_instance_key)
                            && visible.admits(&inc.process_definition_id)
                    },
                ),
                Resp
            ),
        ))
    }

    /// `POST /v2/element-instances/search` on the ADR 0073 query layer: the
    /// filter compiles to indexed SQL predicates, whatever SQL cannot express
    /// runs as the shared in-memory matcher over the pushed-down candidates,
    /// the page is a keyset walk (`LIMIT n+1`) and only the page's rows are
    /// read in full (narrow-then-fetch). A request the layer cannot serve
    /// (multi-field or non-indexed sort, an offset window, a blown row budget)
    /// takes [`Self::search_element_instances_fallback`].
    pub(crate) async fn search_element_instances_impl(
        &self,
        body: &Option<models::ElementInstanceSearchQuery>,
    ) -> Result<apis::element_instance::SearchElementInstancesResponse, ()> {
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        let server = self.clone();
        let body = body.clone();
        // The search reads SQLite synchronously and may wait for a pooled
        // connection: never on a Tokio worker, which other routes need (#4392).
        let indexed = {
            let server = server.clone();
            let body = body.clone();
            tokio::task::spawn_blocking(hold::propagate(move || {
                server.search_element_instances_blocking(&body, visible)
            }))
            .await
            .map_err(|_| ())?
        };
        match indexed {
            Ok(done) => done,
            // A whole-table fallback is admitted to the scan workers before a
            // blocking worker is spawned, so queued scans never pile up on
            // the shared blocking executor (#4392).
            Err(scope) => {
                let selective =
                    fallback_pushdown(body.as_ref().and_then(|q| q.filter.as_ref())).is_selective();
                super::read_blocking(selective, move || {
                    server.search_element_instances_fallback(&body, &scope)
                })
                .await?
            }
        }
    }

    /// The synchronous body of [`Self::search_element_instances_impl`]; call
    /// it only from a blocking worker.
    /// `Err(scope)` asks for the whole-table fallback under `scope`, which the
    /// caller runs under scan admission.
    fn search_element_instances_blocking(
        &self,
        body: &Option<models::ElementInstanceSearchQuery>,
        visible: ReadScope,
    ) -> Result<Result<apis::element_instance::SearchElementInstancesResponse, ()>, ReadScope> {
        use apis::element_instance::SearchElementInstancesResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::ElementInstanceSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        let page_req = body.as_ref().and_then(|q| q.page.as_ref());
        // #2704: a caller restricted to some processes is answered by the
        // reference pipeline with the restriction inside the match.
        if !visible.is_all() {
            return Err(visible);
        }
        let Some(plan) = layer_plan(filter, &sort, page_req) else {
            return Err(ReadScope::All);
        };
        let plan = match plan {
            Ok(plan) => plan,
            Err(e) => {
                return Ok(Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    invalid_cursor_problem(&e),
                )));
            }
        };
        let _snapshot = self.store.pin();
        let page = match self.layer_page(filter, plan) {
            Ok(Ok(page)) => page,
            Ok(Err(e)) => {
                return Ok(Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    invalid_cursor_problem(&e),
                )));
            }
            // The in-memory search would read what the allowance refused.
            Err(rq::ReadModelError::RowBudgetExceeded { budget }) if self.store.is_split() => {
                return Ok(Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    format!(
                        "this page reads too much of the history: a request may read at most \
                         {budget} element instances. Use a smaller limit or a narrower filter"
                    ),
                ))));
            }
            Err(e) => {
                tracing::debug!(error = %e, "element-instance search: query layer fallback");
                return Err(ReadScope::All);
            }
        };
        let roots = readstore::RootResolver::new(|k| self.store.process_instance(k));
        let items: Vec<models::ElementInstanceResult> = page
            .items
            .iter()
            .map(|row| element_instance_result(row, &roots))
            .collect();
        Ok(Ok(Resp::Status200_TheElementInstanceSearchResult(
            models::ElementInstanceSearchQueryResult::new(page.response, items),
        )))
    }

    /// One page of the layer plan: phase 1 selects keys over every shard,
    /// phase 2 reads the page's rows by key. The outer error is a layer
    /// failure (fall back); the inner one a cursor the request cannot resume.
    fn layer_page(
        &self,
        filter: Option<&models::ElementInstanceFilter>,
        plan: LayerPlan,
    ) -> Result<
        Result<query::Page<readstore::ElementInstanceRow>, query::InvalidCursor>,
        rq::ReadModelError,
    > {
        let mut spec = plan.spec;
        if let Some((key, field, direction)) = plan.cursor {
            // Resume where the previous page ended, wherever the cursor row is
            // now.
            let pinned = plan.pinned.and_then(|sort_values| {
                let cursor = rq::Cursor {
                    sort_values,
                    key: key as i64,
                };
                query::seekable(&ei_q::ELEMENT_INSTANCES, &spec.sort, cursor)
            });
            let cursor = match pinned {
                Some(cursor) => cursor,
                // The row of a cursor with no usable position must still
                // exist and match the filter, exactly as the in-memory
                // paginator requires.
                None => {
                    let row = self
                        .store
                        .element_instance(key)
                        .filter(|row| filter.is_none_or(|f| match_element_instance_filter(row, f)));
                    let Some(row) = row else {
                        return Ok(Err(query::InvalidCursor { field }));
                    };
                    let sort_field = spec
                        .sort
                        .first()
                        .map_or("elementInstanceKey", |s| s.field.as_str());
                    rq::Cursor {
                        sort_values: vec![ei_q::field_value(&row, sort_field)],
                        key: key as i64,
                    }
                }
            };
            spec.cursor = Some(cursor);
            spec.direction = direction;
        }
        let started = std::time::Instant::now();
        let (mut total, mut complete, mut cost) = self.layer_total(filter, &spec, plan.residual)?;
        let mut rows = Vec::new();
        if spec.limit > 0 {
            let opts = rq::ReadOptions {
                budget: rq::RowBudget(SEARCH_ROW_BUDGET),
                explain: false,
                split: None,
            };
            let mut residual = residual_fn(filter);
            // Keys and rows come from one per-shard snapshot: a row fetched
            // after its shard's transaction closed could have changed state
            // (no longer matching the filter) or vanished (a short page).
            let read = self.store.select_rows(
                &ei_q::ELEMENT_INSTANCES,
                &spec,
                opts,
                &mut residual,
                &ei_q::fetch,
                |r: &readstore::ElementInstanceRow| r.element_instance_key as i64,
            );
            let (page, stats) = match read {
                Ok(read) => read,
                Err(e) => {
                    // The fallback reports its own read; the count already
                    // paid for is reported here, to the metrics and the slow
                    // line alike. The abandoned page walk returns no
                    // statistics, so it is not included.
                    super::observe_query("searchElementInstances", &cost, started.elapsed());
                    return Err(e);
                }
            };
            cost.add(&stats);
            // An unpositioned walk that ran out of candidates saw every match:
            // its size is the exact total, even when the capped count was not.
            if spec.cursor.is_none() && !page.has_more {
                total = i64::try_from(page.items.len()).unwrap_or(i64::MAX);
                complete = true;
            }
            // The count of a split store can stop before the page's matches.
            if !complete && self.store.is_split() {
                let seen = page.items.len().saturating_add(usize::from(page.has_more));
                total = total.max(i64::try_from(seen).unwrap_or(i64::MAX));
            }
            rows = page.items;
        }
        super::observe_query("searchElementInstances", &cost, started.elapsed());
        let mut response = query::pinned_page_response(
            total,
            &plan.sort,
            "elementInstanceKey",
            &rows,
            |r| r.element_instance_key,
            element_instance_sort_val,
        );
        response.has_more_total_items = !complete;
        Ok(Ok(query::Page {
            items: rows,
            response,
        }))
    }

    /// `totalItems` of a layer search: an index-only `COUNT(*)` capped at
    /// [`COUNT_SCAN_CAP`] per shard when every predicate is pushed down;
    /// otherwise the matcher runs over at most
    /// [`COUNT_SCAN_CAP`] candidates per shard, and a capped count is reported
    /// as a lower bound (`hasMoreTotalItems`). Split shards share one
    /// allowance. Also returns what it cost.
    fn layer_total(
        &self,
        filter: Option<&models::ElementInstanceFilter>,
        spec: &rq::QuerySpec,
        residual: bool,
    ) -> Result<(i64, bool, rq::QueryStats), rq::ReadModelError> {
        let pushed = rq::QuerySpec {
            predicates: spec
                .predicates
                .iter()
                .filter(|p| p.field != ei_q::MATCHER_FIELD)
                .cloned()
                .collect(),
            cursor: None,
            sort: Vec::new(),
            direction: rq::PageDirection::After,
            limit: COUNT_SCAN_CAP + 1,
        };
        let mut total: i64 = 0;
        let mut complete = true;
        let mut cost = rq::QueryStats::default();
        let mut split = rq::Allowance::for_rows(COUNT_SCAN_CAP);
        for (_, shard) in self.store.shards() {
            let n = shard.with_read_conn(|conn| {
                if !residual {
                    return ei_q::count_capped(conn, &pushed, COUNT_SCAN_CAP, &mut split);
                }
                ei_q::count_matched_capped(conn, &pushed, COUNT_SCAN_CAP, &mut split, &mut |row| {
                    filter.is_none_or(|f| match_element_instance_filter(row, f))
                })
            })?;
            total = total.saturating_add(i64::try_from(n.0).unwrap_or(i64::MAX));
            complete &= n.1;
            cost.add(&n.2);
        }
        Ok((total, complete, cost))
    }

    /// Per-element statistics of one locally owned process instance,
    /// aggregated in SQL (`GROUP BY` over a covering index) on every shard.
    fn local_instance_statistics(
        &self,
        key: u64,
    ) -> Result<Vec<models::ProcessElementStatisticsResult>, rq::ReadModelError> {
        let mut counts = Vec::new();
        for (_, shard) in self.store.shards() {
            counts
                .extend(shard.with_read_conn(|conn| ei_q::instance_statistics(conn, key as i64))?);
        }
        Ok(sum_element_counts(counts))
    }

    /// Definition element statistics of this node's shards, each aggregated
    /// by [`ei_q::definition_statistics`] and summed per element (#3863).
    fn local_definition_statistics(
        &self,
        process_definition_key: &str,
    ) -> Result<Vec<models::ProcessElementStatisticsResult>, rq::ReadModelError> {
        let mut counts = Vec::new();
        for (_, shard) in self.store.shards() {
            counts.extend(shard.with_read_conn(|conn| {
                ei_q::definition_statistics(conn, process_definition_key)
            })?);
        }
        Ok(sum_element_counts(counts))
    }

    /// The in-memory path for requests the layer does not serve: the shared
    /// matcher and sorter over the rows the indexed key/instance/definition
    /// equalities narrow to.
    fn search_element_instances_fallback(
        &self,
        body: &Option<models::ElementInstanceSearchQuery>,
        visible: &ReadScope,
    ) -> Result<apis::element_instance::SearchElementInstancesResponse, ()> {
        use apis::element_instance::SearchElementInstancesResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let started = std::time::Instant::now();
        let (rows, mut stats) = self
            .store
            .element_instances_matching_stats(&fallback_pushdown(filter));

        let mut matched: Vec<&readstore::ElementInstanceRow> = rows
            .iter()
            .filter(|ei| visible.admits(&ei.process_definition_id))
            .filter(|ei| match filter {
                None => true,
                Some(f) => match_element_instance_filter(ei, f),
            })
            .collect();

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::ElementInstanceSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        query::sort_items(
            &mut matched,
            &sort,
            |ei, field| element_instance_sort_val(ei, field),
            |ei| ei.element_instance_key,
        );

        let sorted: Vec<(u64, &readstore::ElementInstanceRow)> = matched
            .into_iter()
            .map(|ei| (ei.element_instance_key, ei))
            .collect();
        let page = query::paginate_pinned(
            sorted,
            body.as_ref().and_then(|q| q.page.as_ref()),
            &sort,
            "elementInstanceKey",
            element_instance_sort_field,
        );
        stats.rows_returned = page.as_ref().map_or(0, |p| p.items.len() as u64);
        super::observe_query("searchElementInstances", &stats, started.elapsed());
        let page = page_or_400!(page, Resp);
        let roots = readstore::RootResolver::new(|k| self.store.process_instance(k));
        let items: Vec<models::ElementInstanceResult> = page
            .items
            .into_iter()
            .map(|row| element_instance_result(row, &roots))
            .collect();

        Ok(Resp::Status200_TheElementInstanceSearchResult(
            models::ElementInstanceSearchQueryResult::new(page.response, items),
        ))
    }

    /// `POST /v2/process-definitions/{key}/statistics/element-instances`
    /// (#3206): per-element counts over the element instances of every process
    /// instance of the definition that the filter matches. The filter is the
    /// process-instance filter subset, evaluated by the same
    /// [`ProcessInstanceMatcher`] `searchProcessInstances` uses, restricted to
    /// instances still running (`spec/process-definitions.yaml`: a completed
    /// or terminated instance's elements never stay in the totals).
    pub(crate) async fn get_process_definition_statistics_impl(
        &self,
        path_params: &models::GetProcessDefinitionStatisticsPathParams,
        body: &Option<models::ProcessDefinitionElementStatisticsQuery>,
    ) -> Result<apis::process_definition::GetProcessDefinitionStatisticsResponse, ()> {
        use apis::process_definition::GetProcessDefinitionStatisticsResponse as Resp;
        let raw = &path_params.process_definition_key;
        let Ok(def_key) = raw.parse::<u64>() else {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!("Process definition key '{raw}' is not a valid key."),
            )));
        };
        // #2704: element statistics count a definition's instances, so they
        // need `READ_PROCESS_INSTANCE` on its process (fail closed for a key
        // that does not resolve).
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        if !visible.is_all()
            && !self
                .store
                .process_definition_by_key(def_key)
                .is_some_and(|d| visible.admits(&d.process_id))
        {
            return Ok(Resp::Status403_Forbidden(
                crate::read_authz::ReadFamily::ProcessInstance.forbidden(),
            ));
        }
        let filter =
            match statistics_instance_filter(body.as_ref().and_then(|q| q.filter.as_ref()), raw) {
                Ok(f) => f,
                Err(detail) => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        detail,
                    )));
                }
            };
        // #3863: a single-node cluster with no facet beyond the definition
        // aggregates in SQL over the definition's running instances, so no
        // element-instance row is materialised. Any other request collects
        // every owner's element instances (#3282), never the receiving
        // gateway's shards only.
        if self.engine.topology().is_single_node()
            && body
                .as_ref()
                .and_then(|q| q.filter.as_ref())
                .is_none_or(statistics_filter_is_empty)
        {
            return Ok(match self.local_definition_statistics(raw) {
                Ok(stats) => Resp::Status200_TheProcessDefinitionStatisticsResult(
                    models::ProcessDefinitionElementStatisticsQueryResult::new(stats),
                ),
                Err(e) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    statistics_unavailable(e.to_string()),
                ),
            });
        }
        let facts = match serde_json::to_value(&filter)
            .map_err(|e| (500, format!("process instance filter: {e}")))
        {
            Ok(filter) => {
                self.statistics_instance_facts::<instance_collection::ElementFact>(
                    instance_collection::InstanceFactQuery::DefinitionElements {
                        process_definition_key: raw.clone(),
                        filter,
                    },
                )
                .await
            }
            Err(e) => Err(e),
        };
        Ok(match facts {
            Ok(facts) => Resp::Status200_TheProcessDefinitionStatisticsResult(
                models::ProcessDefinitionElementStatisticsQueryResult::new(
                    instance_collection::element_statistics_from_facts(&facts),
                ),
            ),
            Err((_, detail)) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                statistics_unavailable(detail),
            ),
        })
    }

    /// `GET /v2/process-instances/{key}/statistics/element-instances` (#3206):
    /// per-element counts over one process instance's element instances.
    pub(crate) async fn get_process_instance_statistics_impl(
        &self,
        path_params: &models::GetProcessInstanceStatisticsPathParams,
    ) -> Result<apis::process_instance::GetProcessInstanceStatisticsResponse, ()> {
        use apis::process_instance::GetProcessInstanceStatisticsResponse as Resp;
        let raw = &path_params.process_instance_key;
        let Ok(key) = raw.parse::<u64>() else {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!("Process instance key '{raw}' is not a valid key."),
            )));
        };
        // #2704: an instance the caller cannot read is `403`.
        match self.instance_read_denied(key).await {
            Some(crate::read_authz::InstanceReadRefusal::Forbidden(p)) => {
                return Ok(Resp::Status403_Forbidden(p));
            }
            Some(crate::read_authz::InstanceReadRefusal::Unavailable(p)) => {
                return Ok(Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p));
            }
            None => {}
        }
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        let Some(owner) = self.read_route(key) else {
            // #2704: a restricted caller is answered from the element rows
            // themselves, each counted only when its own process is
            // readable (a migrated instance keeps its source rows).
            if !visible.is_all() {
                let rows = self.store.element_instances_of_instance(key);
                return Ok(Resp::Status200_TheProcessInstanceStatisticsResult(
                    models::ProcessInstanceElementStatisticsQueryResult::new(
                        crate::scoped_element_statistics(&rows, &visible),
                    ),
                ));
            }
            return Ok(match self.local_instance_statistics(key) {
                Ok(stats) => Resp::Status200_TheProcessInstanceStatisticsResult(
                    models::ProcessInstanceElementStatisticsQueryResult::new(stats),
                ),
                Err(e) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Process instance statistics unavailable",
                        500,
                        e.to_string(),
                    ))
                }
            });
        };
        // A remote partition's element instances live only in its owner's
        // read model (#3206 review): ask the owner, and surface its failure
        // instead of presenting it as an instance with no elements.
        let fail = |detail: String| {
            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                "Process instance statistics unavailable",
                500,
                detail,
            ))
        };
        let link = match self.peer_link(owner).await {
            Ok(link) => link,
            Err((_, m)) => return Ok(fail(format!("owner node {owner} unreachable: {m}"))),
        };
        if !link.supports(nano_falcon_protocol::cluster_join::FEATURE_REST_PARITY_READS) {
            return Ok(fail(format!(
                "owner node {owner} cannot answer process instance statistics yet \
                 (rolling upgrade in progress)"
            )));
        }
        let (status, body) = match link
            .get_by_key(
                crate::falcon::ReadKind::ProcessInstanceElementStatistics,
                key,
            )
            .await
        {
            Ok(r) => (r.status, r.body),
            Err(e) => return Ok(fail(format!("owner node {owner} read failed: {e}"))),
        };
        Ok(
            match instance_statistics_from_owner(owner, status, body, &visible) {
                Ok(result) => Resp::Status200_TheProcessInstanceStatisticsResult(result),
                Err(detail) => fail(detail),
            },
        )
    }
}

use nanobpmn_read_model::query::{self as rq, resources::element_instances as ei_q};

/// Row budget of one search page per shard (phase-1 rows the walk may scan).
const SEARCH_ROW_BUDGET: usize = 50_000;
/// Candidates the matcher may examine per shard to count a residual search.
const COUNT_SCAN_CAP: usize = ei_q::COUNT_SCAN_CAP;

/// Sort fields the layer serves; the rest sort in memory (the fallback).
const LAYER_SORT_FIELDS: &[&str] = &[
    "elementInstanceKey",
    "processInstanceKey",
    "processDefinitionId",
    "elementId",
    "type",
    "tenantId",
    "startDate",
];

/// What a layer search runs: the spec (no cursor yet), whether the matcher
/// must run as a residual, and the cursor key with its page field and
/// direction.
struct LayerPlan {
    spec: rq::QuerySpec,
    residual: bool,
    cursor: Option<(u64, &'static str, rq::PageDirection)>,
    /// The sort values the cursor pins (#4718), if any.
    pinned: Option<Vec<rq::Value>>,
    /// The request's sort list.
    sort: Vec<query::SortKey>,
}

/// The [`query::SortVal`] of `ei` on a REST sort field: the in-memory order,
/// and the values both read paths pin in their cursors.
fn element_instance_sort_field(field: &str) -> query::SortField<readstore::ElementInstanceRow> {
    match field {
        "processInstanceKey" => query::SortField::Num(|ei| ei.instance_key as i128),
        "processDefinitionKey" => query::SortField::Key(|ei| &ei.process_definition_key),
        "processDefinitionId" => query::SortField::Text(|ei| ei.process_definition_id.clone()),
        "elementId" => query::SortField::Text(|ei| ei.element_id.clone()),
        "elementName" => query::SortField::Text(|ei| {
            ei.element_name
                .clone()
                .unwrap_or_else(|| ei.element_id.clone())
        }),
        "type" => query::SortField::Text(|ei| ei.element_type.clone()),
        "state" => query::SortField::Text(|ei| element_instance_state_enum(ei.state).to_string()),
        "startDate" => query::SortField::Num(|ei| ei.start_date_ms as i128),
        "endDate" => query::SortField::OptNum(|ei| ei.end_date_ms.map(|v| v as i128)),
        "incidentKey" => query::SortField::OptNum(|ei| ei.incident_key.map(|k| k as i128)),
        "elementInstanceKey" => query::SortField::Num(|ei| ei.element_instance_key as i128),
        "tenantId" => query::SortField::Text(|ei| ei.tenant_id.clone()),
        _ => query::SortField::Num(|ei| ei.element_instance_key as i128),
    }
}

/// The value of `ei` on `field` (see [`element_instance_sort_field`]).
fn element_instance_sort_val(ei: &readstore::ElementInstanceRow, field: &str) -> query::SortVal {
    element_instance_sort_field(field).value(ei)
}

/// The layer plan of a request, `None` when the layer cannot serve it, or an
/// undecodable cursor.
fn layer_plan(
    filter: Option<&models::ElementInstanceFilter>,
    sort: &[query::SortKey],
    page: Option<&models::SearchQueryPageRequest>,
) -> Option<Result<LayerPlan, query::InvalidCursor>> {
    let keys = sort;
    let sort = match sort {
        [] => None,
        [one] if LAYER_SORT_FIELDS.contains(&one.field.as_str()) => Some(rq::Sort {
            field: one.field.clone(),
            descending: one.descending,
        }),
        _ => return None,
    };
    let limit_of = |limit: Option<u16>| {
        let window = query::positional_window(Some(
            &models::SearchQueryPageRequest::LimitPagination(models::LimitPagination { limit }),
        ));
        window.map_or(0, |(_, l)| l)
    };
    let (limit, cursor) = match page {
        Some(models::SearchQueryPageRequest::CursorForwardPagination(p)) => {
            let key = match query::decode_page_cursor(
                "after",
                p.after.as_deref(),
                query::decode_cursor,
            ) {
                Ok(k) => k,
                Err(e) => return Some(Err(e)),
            };
            (
                limit_of(p.limit),
                key.map(|k| (k, "after", rq::PageDirection::After)),
            )
        }
        Some(models::SearchQueryPageRequest::CursorBackwardPagination(p)) => {
            let key = match query::decode_page_cursor(
                "before",
                p.before.as_deref(),
                query::decode_cursor,
            ) {
                Ok(k) => k,
                Err(e) => return Some(Err(e)),
            };
            (
                limit_of(p.limit),
                key.map(|k| (k, "before", rq::PageDirection::Before)),
            )
        }
        _ => match query::positional_window(page) {
            Some((0, limit)) => (limit, None),
            _ => return None,
        },
    };
    let (predicates, residual) = filter_predicates(filter, sort.as_ref());
    Some(Ok(LayerPlan {
        spec: rq::QuerySpec {
            predicates,
            sort: sort.into_iter().collect(),
            cursor: None,
            direction: rq::PageDirection::After,
            limit,
        },
        residual,
        cursor,
        pinned: query::pinned_values(page, keys, element_instance_sort_field),
        sort: keys.to_vec(),
    }))
}

/// A predicate matching exactly the rows whose key renders as `raw` (the
/// matcher compares decimal strings, so a non-canonical spelling matches
/// nothing).
fn key_predicate(field: &str, raw: &str) -> rq::Predicate {
    match raw.parse::<u64>() {
        Ok(k) if k.to_string() == raw => {
            rq::Predicate::new(field, rq::Op::Eq, vec![rq::Value::Int(k as i64)])
        }
        _ => rq::Predicate::new(field, rq::Op::In, vec![]),
    }
}

const ELEMENT_STATES: [nanobpmn_read_model::ElementInstanceState; 3] = [
    nanobpmn_read_model::ElementInstanceState::Active,
    nanobpmn_read_model::ElementInstanceState::Completed,
    nanobpmn_read_model::ElementInstanceState::Terminated,
];

/// The states the filter's top-level `state` admits, decided by the matcher
/// itself so SQL and memory cannot disagree; `None` when it sets none.
fn admitted_states(
    f: &models::ElementInstanceFilter,
) -> Option<Vec<nanobpmn_read_model::ElementInstanceState>> {
    f.state.as_ref()?;
    Some(
        ELEMENT_STATES
            .into_iter()
            .filter(|s| {
                let wire = element_instance_state_enum(*s).to_string();
                query::match_element_instance_state(&f.state, &wire)
            })
            .collect(),
    )
}

/// Whether the filter pins one element instance or incident: the few rows its
/// own index reads beat any other seek.
fn pins_a_row(f: &models::ElementInstanceFilter) -> bool {
    f.element_instance_key.is_some() || f.incident_key.is_some()
}

/// The element ids to seek within one process instance (#4182), and whether
/// they are the whole `elementId` filter (else the matcher decides the rest).
/// `None` leaves `elementId` to the matcher: without a pinned instance, and
/// beside `ACTIVE`, which seeks that instance's running elements instead (an
/// element in a loop can have a long history, running elements never do).
fn pushed_element_ids(f: &models::ElementInstanceFilter) -> Option<(Vec<String>, bool)> {
    let active = [nanobpmn_read_model::ElementInstanceState::Active];
    if f.process_instance_key.is_none() || admitted_states(f).is_some_and(|s| s == active) {
        return None;
    }
    let mut rest = match f.element_id.as_ref()? {
        models::ElementIdFilterProperty::String(id) => return Some((vec![id.clone()], true)),
        models::ElementIdFilterProperty::AdvancedElementIdFilter(a) => a.clone(),
    };
    let ids: Vec<String> = match rest.dollar_eq.take() {
        Some(id) => vec![id],
        None => rest.dollar_in.take()?.into_iter().map(|id| id.0).collect(),
    };
    // A longer list would exceed the bound-parameter limit.
    (ids.len() <= readstore::PUSHDOWN_MAX_IN)
        .then(|| (ids, rest == models::AdvancedElementIdFilter::new()))
}

/// The one state to seek through an index (#4485), or `None` to leave `state`
/// to the matcher. SQLite prefers a state index to the other filters' and to
/// one that yields the sort order, which pays off only when the state is rare:
///
/// * `ACTIVE` is: the running elements, never the history.
/// * Another state can be most of the table, so it is pushed only alone, in
///   an order its index yields ([`ei_q::ADMITTED_SHAPES`]).
/// * Within one process instance (#4182) every state has an index in key
///   order; `elementId` ([`pushed_element_ids`]) goes first.
fn pushed_state(
    f: &models::ElementInstanceFilter,
    alone: bool,
    sort: Option<&rq::Sort>,
) -> Option<nanobpmn_read_model::ElementInstanceState> {
    if pins_a_row(f) {
        return None;
    }
    let [state] = admitted_states(f)?[..] else {
        return None;
    };
    let in_instance = f.process_instance_key.is_some()
        && pushed_element_ids(f).is_none()
        && sort.is_none_or(|o| o.field == "elementInstanceKey");
    let ordered = ei_q::ADMITTED_SHAPES.iter().any(|s| {
        s.filter == Some("state")
            && s.sort == sort.map(|o| o.field.as_str())
            && s.descending == sort.is_some_and(|o| o.descending)
    });
    (state == nanobpmn_read_model::ElementInstanceState::Active
        || in_instance
        || (alone && ordered))
        .then_some(state)
}

/// The SQL predicates equivalent to the filter's top-level equalities, plus
/// the matcher pseudo-predicate whenever a part of the filter (name patterns,
/// flow scope, `$or`, an `elementId` or `state` that [`pushed_element_ids`] or
/// [`pushed_state`] leaves out) is not pushed. Pushed predicates only ever narrow
/// to a superset of the matcher's result, and without the matcher they are
/// exactly it.
fn filter_predicates(
    filter: Option<&models::ElementInstanceFilter>,
    sort: Option<&rq::Sort>,
) -> (Vec<rq::Predicate>, bool) {
    let mut preds = Vec::new();
    let Some(f) = filter else {
        return (preds, false);
    };
    let text = |field: &str, v: &str| {
        rq::Predicate::new(field, rq::Op::Eq, vec![rq::Value::Text(v.to_string())])
    };
    if let Some(k) = &f.element_instance_key {
        preds.push(key_predicate("elementInstanceKey", &k.0));
    }
    if let Some(k) = &f.process_instance_key {
        preds.push(key_predicate("processInstanceKey", &k.0));
    }
    if let Some(k) = &f.incident_key {
        preds.push(key_predicate("incidentKey", &k.0));
    }
    if let Some(k) = &f.process_definition_key {
        preds.push(text("processDefinitionKey", &k.0));
    }
    if let Some(v) = &f.process_definition_id {
        preds.push(text("processDefinitionId", v));
    }
    if let Some(v) = &f.r_type {
        preds.push(text("type", v));
    }
    if let Some(t) = &f.tenant_id {
        // The default tenant is stored as "" and rendered as `<default>`.
        let stored = match t.as_str() {
            "<default>" => vec![rq::Value::Text(String::new()), rq::Value::Text(t.clone())],
            "" => vec![],
            _ => vec![rq::Value::Text(t.clone())],
        };
        preds.push(rq::Predicate::new("tenantId", rq::Op::In, stored));
    }
    let state = pushed_state(f, preds.is_empty() && f.has_incident.is_none(), sort);
    if let Some(state) = state {
        preds.push(rq::Predicate::new(
            "state",
            rq::Op::Eq,
            vec![rq::Value::Int(ei_q::state_code(state))],
        ));
    }
    let element_ids = pushed_element_ids(f).filter(|_| !pins_a_row(f));
    let element_id_exact = element_ids.as_ref().is_some_and(|(_, exact)| *exact);
    if let Some((ids, _)) = element_ids {
        let op = if ids.len() == 1 {
            rq::Op::Eq
        } else {
            rq::Op::In
        };
        let ids = ids.into_iter().map(rq::Value::Text).collect();
        preds.push(rq::Predicate::new("elementId", op, ids));
    }
    // SQLite cannot tell a state seek from a `has_incident = 0` one, which
    // reads nearly the whole table: beside a pushed state the matcher decides.
    let incident_in_memory = state.is_some() && f.has_incident == Some(false);
    if let Some(want) = f.has_incident.filter(|_| !incident_in_memory) {
        preds.push(rq::Predicate::new(
            "hasIncident",
            rq::Op::Eq,
            vec![rq::Value::Int(i64::from(want))],
        ));
    }
    let residual = (f.element_id.is_some() && !element_id_exact)
        || f.element_name.is_some()
        || (f.state.is_some() && state.is_none())
        || incident_in_memory
        || f.element_instance_scope_key.is_some()
        || f.dollar_or.as_ref().is_some_and(|c| !c.is_empty());
    if residual {
        preds.push(rq::Predicate::new(
            ei_q::MATCHER_FIELD,
            rq::Op::Eq,
            vec![rq::Value::Int(1)],
        ));
    }
    (preds, residual)
}

/// The residual predicate of a layer search: the full matcher, plus any
/// declared predicate SQL did not take, evaluated on the candidate row.
fn residual_fn(
    filter: Option<&models::ElementInstanceFilter>,
) -> impl FnMut(&rq::rusqlite::Connection, i64, &[rq::Predicate]) -> Result<bool, rq::ReadModelError> + '_
{
    move |conn, key, preds| {
        let Some(row) = ei_q::load(conn, key)? else {
            return Ok(false);
        };
        for p in preds {
            if p.field == ei_q::MATCHER_FIELD {
                if !filter.is_none_or(|f| match_element_instance_filter(&row, f)) {
                    return Ok(false);
                }
                continue;
            }
            let ty = ei_q::ELEMENT_INSTANCES
                .field(&p.field)
                .map_or(rq::ColumnType::Text, |d| d.ty);
            if !rq::eval_predicate(ty, &ei_q::field_value(&row, &p.field), p) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The indexed equalities the in-memory fallback narrows its rows to.
fn fallback_pushdown(filter: Option<&models::ElementInstanceFilter>) -> readstore::RowPushdown {
    let key = |k: &str| k.parse::<u64>().ok().filter(|v| v.to_string() == k);
    let Some(f) = filter else {
        return readstore::RowPushdown::default();
    };
    readstore::RowPushdown {
        keys: f
            .element_instance_key
            .as_ref()
            .map(|k| key(&k.0).into_iter().collect()),
        instance_keys: f
            .process_instance_key
            .as_ref()
            .map(|k| key(&k.0).into_iter().collect()),
        definition_keys: f.process_definition_key.as_ref().map(|k| vec![k.0.clone()]),
        states: None,
        element_ids: pushed_element_ids(f).map(|(ids, _)| ids),
        // Within one instance (#4182), or without `COMPLETED`, which can be
        // most of the table: a scan in key order then beats an index walk
        // with a lookup per row (#4485). `incidentKey` is not narrowed here,
        // so it must not suppress the state.
        element_states: admitted_states(f).filter(|states| {
            f.element_instance_key.is_none()
                && pushed_element_ids(f).is_none()
                && (f.process_instance_key.is_some()
                    || !states.contains(&nanobpmn_read_model::ElementInstanceState::Completed))
        }),
    }
}

#[cfg(test)]
#[path = "element_instances/tests.rs"]
mod tests;

/// Sums per-shard element counts per element id, ordered by element id: the
/// one merge behind both SQL element statistics paths.
fn sum_element_counts(
    counts: Vec<ei_q::ElementCounts>,
) -> Vec<models::ProcessElementStatisticsResult> {
    let mut by_element: std::collections::BTreeMap<String, [i64; 4]> =
        std::collections::BTreeMap::new();
    for c in counts {
        let e = by_element.entry(c.element_id).or_default();
        e[0] += c.active;
        e[1] += c.canceled;
        e[2] += c.incidents;
        e[3] += c.completed;
    }
    by_element
        .into_iter()
        .map(|(element_id, [active, canceled, incidents, completed])| {
            models::ProcessElementStatisticsResult {
                element_id,
                active,
                canceled,
                incidents,
                completed,
            }
        })
        .collect()
}

/// Whether a definition statistics filter sets no facet (#3863): every field
/// serializes to null or to an object of only such fields.
fn statistics_filter_is_empty(f: &models::ProcessDefinitionStatisticsFilter) -> bool {
    fn empty(v: &serde_json::Value) -> bool {
        match v {
            serde_json::Value::Null => true,
            serde_json::Value::Object(o) => o.values().all(empty),
            _ => false,
        }
    }
    serde_json::to_value(f).is_ok_and(|v| empty(&v))
}
